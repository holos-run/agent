// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/status"
)

// The submissions of a report wait in Machine Room's spool at most
// SubmissionTTL, at the priority submissionPriority. A report that waited
// a week tells the console of a state long passed, and the broker sends a
// newer one as it acts again.
const (
	SubmissionTTL      = 7 * 24 * time.Hour
	submissionPriority = 2
)

// Submitter hands a message to Machine Room's submission spool.
// submit.Spool is one.
type Submitter interface {
	Submit(subject, id string, payload []byte) error
}

// Reporter sends the broker's reports and answers to the console, as
// Machine Room submissions in protobuf JSON. The console takes the cluster
// from the subject the hub delivers them on, never from the payload.
//
// Each submission's ID, the Nats-Msg-Id the streams remove duplicates by,
// is made from what the report says, not when: a handler that acts on a
// replayed record and reports the same outcome again sends a duplicate
// the streams drop.
//
// Everything passes the outbound allowlist first. A message it denies is
// not an error of the Reporter's methods: the broker has done what the
// message tells of, trying again would change nothing, and a rule of the
// platform's that keeps a report in the cluster must not stop the broker's
// work, such as the end of a hold. The condition Publishing says so.
type Reporter struct {
	Submitter Submitter
	// Gate submits the messages the outbound allowlist allows. Nil denies
	// every message.
	Gate *allowlist.Gate
	// Conditions is where the Reporter sets Publishing when a message is
	// denied. With none, it sets nothing.
	Conditions Conditions
	// Now returns the time. time.Now if nil.
	Now func() time.Time
}

// ReportPlacement sends a PlacementReport on
// delegation.PlacementReportSubject. It sets report_time to now when the
// report has none.
func (r *Reporter) ReportPlacement(rep *consolev1.PlacementReport) error {
	if rep.GetPlacement() == "" || rep.GetPlacementGeneration() <= 0 {
		return errors.New("a placement report names a placement and a placement_generation above 0")
	}
	if rep.GetState() == consolev1.Placement_STATE_UNSPECIFIED {
		return errors.New("a placement report names the placement's state")
	}
	if rep.ReportTime == nil {
		rep.ReportTime = timestamppb.New(r.now())
	}
	// The message is part of what the report says: it can change while the
	// state and reason stay.
	msg := sha256.Sum256([]byte(rep.GetMessage()))
	id := "placement/" + rep.GetPlacement() + "/" + strconv.FormatInt(rep.GetPlacementGeneration(), 10) +
		"/" + rep.GetState().String() + "/" + rep.GetReason().String() + "/" + hex.EncodeToString(msg[:8])
	return r.submit(delegation.PlacementReportSubject, id, rep)
}

// Answer sends an Answer to a delegation record on
// delegation.AnswerSubject. It sets answer_time to now when the answer has
// none.
func (r *Reporter) Answer(a *delegationv1.Answer) error {
	if a.GetRequestId() == "" {
		return errors.New("an answer names the request it answers")
	}
	if a.GetState() == delegationv1.Answer_STATE_UNSPECIFIED {
		return errors.New("an answer names its state")
	}
	if a.AnswerTime == nil {
		a.AnswerTime = timestamppb.New(r.now())
	}
	id := "answer/" + a.GetRequestId() + "/" + a.GetState().String() + "/" + a.GetReason().String()
	return r.submit(delegation.AnswerSubject, id, a)
}

// ReportClaimPolicy sends the cluster's claim policy on
// delegation.ClaimPolicySubject, as the broker reads it at its start and
// after each change. It sets report_time to now when the policy has none.
// The ID is made from the policy alone, so the same policy reported again
// is a duplicate the streams drop.
func (r *Reporter) ReportClaimPolicy(p *consolev1.ClaimPolicy) error {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(p)
	if err != nil {
		return fmt.Errorf("encode the claim policy: %w", err)
	}
	sum := sha256.Sum256(b)
	if p.ReportTime == nil {
		p.ReportTime = timestamppb.New(r.now())
	}
	return r.submit(delegation.ClaimPolicySubject, "claimpolicy/"+hex.EncodeToString(sum[:]), p)
}

func (r *Reporter) submit(subject, id string, m proto.Message) error {
	err := r.Gate.Publish(r.Submitter, subject, id, m)
	if !errors.Is(err, allowlist.ErrDenied) && !errors.Is(err, allowlist.ErrRuleInvalid) {
		return err
	}
	if r.Conditions != nil {
		r.Conditions.Set(deniedCondition(err))
	}
	return nil
}

// deniedCondition is Publishing after err, an error of the outbound
// allowlist.
func deniedCondition(err error) status.Condition {
	if errors.Is(err, allowlist.ErrRuleInvalid) {
		return status.Condition{Type: Publishing, Status: status.False, Reason: status.PublishRuleInvalid, Message: err.Error()}
	}
	return status.Condition{Type: Publishing, Status: status.False, Reason: status.PublishDenied,
		Message: "the broker did not send a message to the console: " + err.Error()}
}

// PublishingCondition is Publishing as the broker starts with the gate.
func PublishingCondition(g *allowlist.Gate) status.Condition {
	if err := g.Invalid(); err != nil {
		return deniedCondition(err)
	}
	return status.Condition{Type: Publishing, Status: status.True, Reason: Allowed, Message: "the outbound allowlist denied no message since the broker started"}
}

func (r *Reporter) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}
