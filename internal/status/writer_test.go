// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package status

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const namespace = "tax-team"

var start = time.Date(2026, 12, 18, 6, 0, 0, 30, time.UTC)

// writerFixture is a Writer of a namespace on a fake API server, with a
// fake clock.
type writerFixture struct {
	t      *testing.T
	client *fake.Clientset
	w      *Writer
	hook   *test.Hook
	now    time.Time
	failed error
	writes int
}

func newWriterFixture(t *testing.T, objects ...runtime.Object) *writerFixture {
	t.Helper()
	f := &writerFixture{t: t, client: fake.NewClientset(objects...), now: start}
	f.client.PrependReactor("patch", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		f.writes++
		if f.failed != nil {
			return true, nil, f.failed
		}
		return false, nil, nil
	})
	log, hook := test.NewNullLogger()
	f.hook = hook
	f.w = NewWriter(f.client, namespace, logrus.NewEntry(log))
	f.w.Now = func() time.Time { return f.now }
	return f
}

func statusConfigMap() *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName, Namespace: namespace, UID: "uid-1"}}
}

// written returns the status in the ConfigMap, and its field manager.
func (f *writerFixture) written() (Status, string) {
	f.t.Helper()
	cm, err := f.client.CoreV1().ConfigMaps(namespace).Get(context.Background(), ConfigMapName, metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	var s Status
	if raw, ok := cm.Data[Key]; ok {
		if err := json.Unmarshal([]byte(raw), &s); err != nil {
			f.t.Fatalf("%s is not JSON: %v", Key, err)
		}
	}
	managers := []string{}
	for _, m := range cm.ManagedFields {
		managers = append(managers, m.Manager)
	}
	return s, strings.Join(managers, ",")
}

func TestWriterWrites(t *testing.T) {
	f := newWriterFixture(t, statusConfigMap())
	f.w.File = filepath.Join(t.TempDir(), "status.json")
	f.w.Set(Condition{Type: Enrolled, Status: False, Reason: ProvisioningTokenMissing, Message: "waiting for the Secret"})
	if err := f.w.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	s, managers := f.written()
	if managers != FieldManager {
		t.Errorf("the field managers are %q, want %q", managers, FieldManager)
	}
	got := []string{}
	for _, c := range s.Conditions {
		got = append(got, string(c.Type)+"="+string(c.Status)+"/"+string(c.Reason))
	}
	want := "Enrolled=False/ProvisioningTokenMissing UplinkConnected=Unknown/Starting Reporting=Unknown/Starting IdentityValid=Unknown/Starting"
	if strings.Join(got, " ") != want {
		t.Errorf("wrote %s, want %s", strings.Join(got, " "), want)
	}
	if msg := s.Conditions[0].Message; msg != "waiting for the Secret. Remedy: "+ProvisioningTokenMissing.Remedy() {
		t.Errorf("the message is %q", msg)
	}
	if !s.LastProbeTime.Equal(start.Truncate(time.Second)) {
		t.Errorf("lastProbeTime is %s, want %s", s.LastProbeTime, start.Truncate(time.Second))
	}
	if s.UplinkReconnects != nil {
		t.Errorf("wrote uplinkReconnects %d before Machine Room ran", *s.UplinkReconnects)
	}
	local, err := ReadFile(f.w.File)
	if err != nil || len(local.Conditions) != 4 {
		t.Fatalf("the file holds %+v, %v", local, err)
	}

	// The log has the same words.
	e := f.hook.LastEntry()
	if e == nil || e.Level != logrus.WarnLevel || e.Data["reason"] != ProvisioningTokenMissing ||
		e.Message != "ProvisioningTokenMissing: "+s.Conditions[0].Message {
		t.Fatalf("logged %+v", e)
	}
}

func TestWriterWritesOnChangeAndEachInterval(t *testing.T) {
	f := newWriterFixture(t, statusConfigMap())
	c := Condition{Type: Enrolled, Status: True, Reason: Provisioned, Message: "enrolled"}
	f.w.Set(c)
	flush := func() {
		t.Helper()
		if err := f.w.Flush(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	flush()
	if f.writes != 1 {
		t.Fatalf("wrote %d times, want once", f.writes)
	}

	// The same condition, looked at again, is not written again soon.
	f.now = f.now.Add(10 * time.Second)
	f.w.Set(c)
	flush()
	if f.writes != 1 {
		t.Fatalf("wrote %d times, want once", f.writes)
	}

	// A change is.
	f.w.Set(Condition{Type: UplinkConnected, Status: True, Reason: Connected})
	flush()
	if f.writes != 2 {
		t.Fatalf("wrote %d times, want twice", f.writes)
	}

	// So is the time the agent last looked, each Interval.
	f.now = f.now.Add(DefaultInterval)
	f.w.Touch()
	flush()
	if f.writes != 3 {
		t.Fatalf("wrote %d times, want three times", f.writes)
	}
	s, _ := f.written()
	if !s.LastProbeTime.Equal(f.now.Truncate(time.Second)) {
		t.Fatalf("lastProbeTime is %s, want %s", s.LastProbeTime, f.now)
	}
}

func TestWriterBacksOff(t *testing.T) {
	f := newWriterFixture(t, statusConfigMap())
	f.failed = apierrors.NewServiceUnavailable("down")
	f.w.Set(Condition{Type: Enrolled, Status: True, Reason: Provisioned})
	if err := f.w.Flush(t.Context()); err == nil {
		t.Fatal("a failed write returned no error")
	}
	if err := f.w.Flush(t.Context()); err != nil || f.writes != 1 {
		t.Fatalf("wrote %d times (%v) while backing off", f.writes, err)
	}
	// The backoff is jittered by up to a fifth.
	f.now = f.now.Add(minBackoff * 6 / 5)
	if err := f.w.Flush(t.Context()); err == nil || f.writes != 2 {
		t.Fatalf("wrote %d times (%v), want a retry after the backoff", f.writes, err)
	}
	if f.w.backoff != 2*minBackoff {
		t.Fatalf("the backoff is %s, want it doubled", f.w.backoff)
	}
	f.failed = nil
	f.now = f.now.Add(2 * minBackoff * 6 / 5)
	if err := f.w.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.w.backoff != 0 {
		t.Fatal("the backoff is not reset")
	}
}

// TestWriterDoesNotMakeTheConfigMap: the agent writes into the ConfigMap the
// install made, and makes none of its own.
func TestWriterDoesNotMakeTheConfigMap(t *testing.T) {
	f := newWriterFixture(t)
	f.w.Set(Condition{Type: Enrolled, Status: True, Reason: Provisioned})
	err := f.w.Flush(t.Context())
	if err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("got %v, want an error saying the ConfigMap does not exist", err)
	}
	if _, err := f.client.CoreV1().ConfigMaps(namespace).Get(t.Context(), ConfigMapName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("made the ConfigMap: %v", err)
	}
}

// TestWriterTakesTheKeyBack: the agent forces its apply, so a key someone
// else edited is the agent's again.
func TestWriterTakesTheKeyBack(t *testing.T) {
	cm := statusConfigMap()
	f := newWriterFixture(t, cm)
	if _, err := f.client.CoreV1().ConfigMaps(namespace).Update(t.Context(),
		&corev1.ConfigMap{ObjectMeta: cm.ObjectMeta, Data: map[string]string{Key: `{"conditions":[]}`}},
		metav1.UpdateOptions{FieldManager: "kubectl-edit"}); err != nil {
		t.Fatal(err)
	}
	f.w.Set(Condition{Type: Enrolled, Status: True, Reason: Provisioned})
	if err := f.w.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	s, _ := f.written()
	if c, _ := s.Get(Enrolled); c.Reason != Provisioned {
		t.Fatalf("the ConfigMap holds %+v", s)
	}
}

func TestWriterLogs(t *testing.T) {
	f := newWriterFixture(t)
	f.w.LogInterval = time.Minute
	c := Condition{Type: UplinkConnected, Status: False, Reason: UplinkUnreachable, Message: "no route"}
	f.w.Set(c)
	f.w.Set(c)
	if n := len(f.hook.AllEntries()); n != 1 {
		t.Fatalf("logged %d times, want once", n)
	}
	f.now = f.now.Add(time.Minute)
	f.w.Set(c)
	if n := len(f.hook.AllEntries()); n != 2 {
		t.Fatalf("logged %d times, want again after LogInterval", n)
	}
	f.w.Set(Condition{Type: UplinkConnected, Status: True, Reason: Connected, Message: "connected"})
	e := f.hook.LastEntry()
	if n := len(f.hook.AllEntries()); n != 3 || e.Level != logrus.InfoLevel || e.Message != "Connected: connected" {
		t.Fatalf("logged %d times, last %+v", n, e)
	}
}

// TestWriterRun writes a change soon, not at the next tick, and stops with
// its context.
func TestWriterRun(t *testing.T) {
	f := newWriterFixture(t, statusConfigMap())
	f.w.Now = nil
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		f.w.Run(ctx)
		close(done)
	}()
	f.w.Set(Condition{Type: Enrolled, Status: True, Reason: Provisioned})
	deadline := time.Now().Add(time.Second)
	for {
		cm, err := f.client.CoreV1().ConfigMaps(namespace).Get(t.Context(), ConfigMapName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(cm.Data[Key], `"reason":"Provisioned"`) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Run did not write the change within a second: %v", cm.Data)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal(errors.New("Run did not stop"))
	}
}

func TestCountReconnects(t *testing.T) {
	f := newWriterFixture(t)
	n := int64(0)
	f.w.CountReconnects(func() int64 { return n })
	n = 2
	if s := f.w.Status(); s.UplinkReconnects == nil || *s.UplinkReconnects != 2 {
		t.Fatalf("got %v", s.UplinkReconnects)
	}
}

func TestCountDenied(t *testing.T) {
	f := newWriterFixture(t)
	if s := f.w.Status(); s.DeniedMessages != nil {
		t.Fatalf("got %d with no allowlist, want none", *s.DeniedMessages)
	}
	n := int64(0)
	f.w.CountDenied(func() int64 { return n })
	before, err := changeKey(f.w.Status())
	if err != nil {
		t.Fatal(err)
	}
	n = 1
	s := f.w.Status()
	if s.DeniedMessages == nil || *s.DeniedMessages != 1 {
		t.Fatalf("got %v", s.DeniedMessages)
	}
	if after, _ := changeKey(s); string(after) == string(before) {
		t.Error("a denied message makes no write")
	}
}

// TestSetIf sets a condition only while it has the reason given, so a
// later value another goroutine set is kept.
func TestSetIf(t *testing.T) {
	f := newWriterFixture(t)
	f.w.Set(Condition{Type: Reporting, Status: Unknown, Reason: NotEnrolled})
	if !f.w.SetIf(NotEnrolled, Condition{Type: Reporting, Status: Unknown, Reason: Starting}) {
		t.Fatal("SetIf did not set a Reporting that was NotEnrolled")
	}
	f.w.Set(Condition{Type: Reporting, Status: True, Reason: Reported})
	if f.w.SetIf(NotEnrolled, Condition{Type: Reporting, Status: Unknown, Reason: Starting}) {
		t.Error("SetIf set a Reporting that was Reported")
	}
	if c := f.w.Get(Reporting); c.Reason != Reported {
		t.Errorf("Reporting = %s/%s, want True/Reported", c.Status, c.Reason)
	}
}

// TestWriterFileIndependent: the file is written while the ConfigMap's
// writes back off, and a failed write of the file is tried again.
func TestWriterFileIndependent(t *testing.T) {
	f := newWriterFixture(t, statusConfigMap())
	dir := filepath.Join(t.TempDir(), "later")
	f.w.File = filepath.Join(dir, "status.json")
	f.failed = apierrors.NewServiceUnavailable("down")
	f.w.Set(Condition{Type: Enrolled, Status: False, Reason: ProvisioningTokenMissing})
	_ = f.w.Flush(t.Context())
	if _, err := ReadFile(f.w.File); err == nil {
		t.Fatal("wrote into a directory that does not exist")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	f.w.Set(Condition{Type: Enrolled, Status: True, Reason: Provisioned})
	_ = f.w.Flush(t.Context()) // backing off: no write to the API
	if f.writes != 1 {
		t.Fatalf("wrote the ConfigMap %d times while backing off", f.writes)
	}
	s, err := ReadFile(f.w.File)
	if err != nil {
		t.Fatal(err)
	}
	if c, _ := s.Get(Enrolled); c.Reason != Provisioned {
		t.Fatalf("the file holds %+v", s)
	}
}

// TestWriterMessageAloneWaits: a message that changes with the same status
// and reason is written at the next Interval, not at once.
func TestWriterMessageAloneWaits(t *testing.T) {
	f := newWriterFixture(t, statusConfigMap())
	f.w.Set(Condition{Type: UplinkConnected, Status: False, Reason: UplinkUnreachable, Message: "dial tcp 192.0.2.1:443"})
	_ = f.w.Flush(t.Context())
	f.w.Set(Condition{Type: UplinkConnected, Status: False, Reason: UplinkUnreachable, Message: "dial tcp 192.0.2.2:443"})
	_ = f.w.Flush(t.Context())
	if f.writes != 1 {
		t.Fatalf("wrote %d times, want once", f.writes)
	}
	f.now = f.now.Add(DefaultInterval)
	_ = f.w.Flush(t.Context())
	s, _ := f.written()
	if c, _ := s.Get(UplinkConnected); !strings.Contains(c.Message, "192.0.2.2") {
		t.Fatalf("wrote %q at the Interval", c.Message)
	}
}
