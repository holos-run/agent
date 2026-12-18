// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package enroll

import (
	"errors"
	"io/fs"
	"testing"
	"time"

	"github.com/holos-run/agent/internal/siteid"
)

// ensureID keeps a site identity in the fixture's configuration directory,
// as the agent does once Prepare returns, and returns it.
func (f *fixture) ensureID() string {
	f.t.Helper()
	id, _, err := siteid.Ensure(f.dir)
	if err != nil {
		f.t.Fatal(err)
	}
	return id
}

// wantNoID fails the test if the configuration directory keeps an identity.
func (f *fixture) wantNoID() {
	f.t.Helper()
	if id, err := siteid.Read(f.dir); !errors.Is(err, fs.ErrNotExist) {
		f.t.Fatalf("kept the identity %q: %v", id, err)
	}
}

// TestSiteIDKeptWhileEnrolling: a pod restart before Machine Room enrolled
// keeps the identity, with the key, that the token is being enrolled with.
func TestSiteIDKeptWhileEnrolling(t *testing.T) {
	f := newFixture(t)
	f.apply("tok-1", token(t, "tok-1", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	id := f.ensureID()

	restarted, _ := f.enroller()
	if !f.prepare(restarted) {
		t.Fatal("did not enroll again")
	}
	if got := f.ensureID(); got != id {
		t.Fatalf("the identity is %q after a restart, want %q", got, id)
	}
}

// TestSiteIDDiscardedWithEnrollment: a new token over a site still
// enrolling discards its identity with its key.
func TestSiteIDDiscardedWithEnrollment(t *testing.T) {
	f := newFixture(t)
	f.apply("tok-1", token(t, "tok-1", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	old := f.ensureID()

	f.apply("tok-2", token(t, "tok-2", time.Hour))
	restarted, _ := f.enroller()
	if !f.prepare(restarted) {
		t.Fatal("did not enroll with the new token")
	}
	f.wantNoID()
	if got := f.ensureID(); got == old {
		t.Fatalf("enrolls with the new token as %q, the old identity", got)
	}
}

// TestSiteIDResetWithSite: enrolling an enrolled site again moves its
// identity aside with the rest, so the site enrolls under a new one, which
// the uplink's answer keeps.
func TestSiteIDResetWithSite(t *testing.T) {
	f := newFixture(t)
	old := f.ensureID()
	f.enrolled("key-1")
	f.setState(State{Used: []string{"tok-1"}})
	f.apply("tok-2", token(t, "tok-2", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	f.wantNoID()
	id := f.ensureID()
	if id == old {
		t.Fatalf("enrolls again as %q, the old identity", id)
	}

	f.enrolled("key-2")
	f.mustSupervise(e)
	if got := f.state(); !got.IsUsed("tok-2") {
		t.Fatalf("state is %+v", got)
	}
	if got := f.ensureID(); got != id {
		t.Fatalf("the identity is %q once enrolled, want %q", got, id)
	}
}

// TestSiteIDRestoredWithSite: an enrollment over an identity that did not
// finish in time puts the old identity back.
func TestSiteIDRestoredWithSite(t *testing.T) {
	f := newFixture(t)
	old := f.ensureID()
	f.enrolled("key-1")
	f.setState(State{Used: []string{"tok-1"}})
	f.apply("tok-2", token(t, "tok-2", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	if f.ensureID() == old {
		t.Fatal("kept the old identity")
	}

	f.now = start.Add(time.Hour)
	if err := f.supervise(e); !errors.Is(err, ErrRestart) {
		t.Fatalf("got %v, want a restart to put the identity back", err)
	}
	restarted, _ := f.enroller()
	if !f.prepare(restarted) {
		t.Fatal("did not start with the identity put back")
	}
	f.wantRestored()
	if got := f.ensureID(); got != old {
		t.Fatalf("the identity is %q once put back, want %q", got, old)
	}
}
