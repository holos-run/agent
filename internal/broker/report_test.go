// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

type submitted struct {
	subject, id string
	payload     []byte
}

type fakeSubmitter struct {
	got []submitted
	err error
}

func (f *fakeSubmitter) Submit(subject, id string, payload []byte) error {
	f.got = append(f.got, submitted{subject, id, payload})
	return f.err
}

var reportTime = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

// TestReportPlacement submits a PlacementReport in protobuf JSON on the
// subject the console reads, with an ID made of what it says, so the same
// report again is a duplicate the streams drop.
func TestReportPlacement(t *testing.T) {
	sub := &fakeSubmitter{}
	r := &Reporter{Submitter: sub, Gate: newGate(t, ""), Now: func() time.Time { return reportTime }}
	rep := func() *consolev1.PlacementReport {
		return &consolev1.PlacementReport{
			Placement:           "projects/checkout/placements/dev-east",
			PlacementGeneration: 3,
			State:               consolev1.Placement_STATE_REFUSED,
			Reason:              consolev1.Placement_REASON_NAME_RESERVED,
			Message:             wordsRootReserved,
		}
	}
	if err := r.ReportPlacement(rep()); err != nil {
		t.Fatal(err)
	}
	r.Now = func() time.Time { return reportTime.Add(time.Minute) }
	if err := r.ReportPlacement(rep()); err != nil {
		t.Fatal(err)
	}
	if len(sub.got) != 2 {
		t.Fatalf("submitted %d, want 2", len(sub.got))
	}
	s := sub.got[0]
	if s.subject != "holos.console.broker.placement" {
		t.Errorf("subject %s", s.subject)
	}
	if s.id != sub.got[1].id {
		t.Errorf("the same report at another time has the ID %s, then %s", s.id, sub.got[1].id)
	}
	var got consolev1.PlacementReport
	if err := protojson.Unmarshal(s.payload, &got); err != nil {
		t.Fatalf("not protobuf JSON: %v: %s", err, s.payload)
	}
	if !got.GetReportTime().AsTime().Equal(reportTime) || got.GetPlacementGeneration() != 3 || got.GetReason() != consolev1.Placement_REASON_NAME_RESERVED {
		t.Errorf("submitted %v", &got)
	}

	ready := rep()
	ready.State, ready.Reason = consolev1.Placement_STATE_READY, consolev1.Placement_REASON_UNSPECIFIED
	if err := r.ReportPlacement(ready); err != nil {
		t.Fatal(err)
	}
	if sub.got[2].id == s.id {
		t.Error("a report of another state has the same ID")
	}

	for _, bad := range []*consolev1.PlacementReport{
		{PlacementGeneration: 1, State: consolev1.Placement_STATE_READY},
		{Placement: "projects/p/placements/c", State: consolev1.Placement_STATE_READY},
		{Placement: "projects/p/placements/c", PlacementGeneration: 1},
	} {
		if err := r.ReportPlacement(bad); err == nil {
			t.Errorf("submitted %v", bad)
		}
	}
	sub.err = errors.New("spool full")
	if err := r.ReportPlacement(rep()); !errors.Is(err, sub.err) {
		t.Errorf("a failed submission returned %v", err)
	}
}

// TestAnswer submits an Answer on the subject the console reads.
func TestAnswer(t *testing.T) {
	sub := &fakeSubmitter{}
	r := &Reporter{Submitter: sub, Gate: newGate(t, ""), Now: func() time.Time { return reportTime }}
	a := &delegationv1.Answer{
		RequestId: "6f1c2a3b-4d5e-4f60-8a71-92b3c4d5e6f7",
		State:     delegationv1.Answer_STATE_REFUSED,
		Reason:    delegationv1.Answer_REASON_BAD_SIGNATURE,
	}
	if err := r.Answer(a); err != nil {
		t.Fatal(err)
	}
	s := sub.got[0]
	if s.subject != delegation.AnswerSubject {
		t.Errorf("subject %s", s.subject)
	}
	var got delegationv1.Answer
	if err := protojson.Unmarshal(s.payload, &got); err != nil {
		t.Fatal(err)
	}
	if !got.GetAnswerTime().AsTime().Equal(reportTime) || got.GetRequestId() != a.GetRequestId() {
		t.Errorf("submitted %v", &got)
	}
	if err := r.Answer(&delegationv1.Answer{State: delegationv1.Answer_STATE_APPLIED}); err == nil {
		t.Error("submitted an answer to no request")
	}
	if err := r.Answer(&delegationv1.Answer{RequestId: a.GetRequestId()}); err == nil {
		t.Error("submitted an answer with no state")
	}
}

func TestRootStateStaleReady(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "p", "generation": int64(4)},
		"status": map[string]any{"state": "ACTIVE", "conditions": []any{
			map[string]any{"type": "Ready", "status": "True", "observedGeneration": int64(3)},
		}},
	}}
	if s, r, _, _ := rootState(u); s != consolev1.Placement_STATE_PENDING_BROKER || r != consolev1.Placement_REASON_ROOT_NOT_READY {
		t.Fatalf("a Ready of generation 3 of a root at 4 is %v %v, want PENDING_BROKER ROOT_NOT_READY", s, r)
	}
	u.Object["status"].(map[string]any)["conditions"].([]any)[0].(map[string]any)["observedGeneration"] = int64(4)
	if s, _, _, _ := rootState(u); s != consolev1.Placement_STATE_READY {
		t.Fatalf("a Ready of the root's generation is %v, want READY", s)
	}
}
