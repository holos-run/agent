// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package enroll

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/choria-io/tokens"
	"github.com/golang-jwt/jwt/v5"
	natsjwt "github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"

	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/status"
	"github.com/holos-run/agent/internal/uplink"
)

// identity writes a site's server JWT that expires at exp, and a NATS user
// JWT that expires at natsExp, unless either is zero.
func (f *fixture) identity(exp, natsExp time.Time) {
	f.t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		f.t.Fatal(err)
	}
	c, err := tokens.NewServerClaims("tax-team", []string{"choria"}, "choria", nil, nil, pub, "test", time.Hour)
	if err != nil {
		f.t.Fatal(err)
	}
	c.ExpiresAt = nil
	if !exp.IsZero() {
		c.ExpiresAt = jwt.NewNumericDate(exp)
	}
	s, err := tokens.SignToken(c, key)
	if err != nil {
		f.t.Fatal(err)
	}
	f.write(layout.JWTFile, s)

	account, err := nkeys.CreateAccount()
	if err != nil {
		f.t.Fatal(err)
	}
	user, err := nkeys.CreateUser()
	if err != nil {
		f.t.Fatal(err)
	}
	upub, err := user.PublicKey()
	if err != nil {
		f.t.Fatal(err)
	}
	uc := natsjwt.NewUserClaims(upub)
	if !natsExp.IsZero() {
		uc.Expires = natsExp.Unix()
	}
	ujwt, err := uc.Encode(account)
	if err != nil {
		f.t.Fatal(err)
	}
	f.write(layout.ConfigFile, "machine_room.source.host=wss://uplink.example:443\n"+uplink.NatsJWTKey+"="+ujwt+"\n")
}

// enrolledSite returns an Enroller of a site that enrolled with tok-1 and
// whose identity expires at exp.
func enrolledSite(t *testing.T, exp time.Time) (*fixture, *Enroller) {
	t.Helper()
	f := newFixture(t)
	f.enrolled("key-1")
	f.identity(exp, time.Time{})
	f.setState(State{Used: []string{"tok-1"}})
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not start")
	}
	wantReason(t, e, status.True, status.Provisioned)
	return f, e
}

func wantCondition(t *testing.T, e *Enroller, typ status.ConditionType, s status.ConditionStatus, r status.Reason) {
	t.Helper()
	if c := e.status().Get(typ); c.Status != s || c.Reason != r {
		t.Fatalf("%s is %s %s (%s), want %s %s", typ, c.Status, c.Reason, c.Message, s, r)
	}
}

// TestNotEnrolledConditions: before the site enrolls, the uplink and the
// identity are not looked at, and the agent does not report.
func TestNotEnrolledConditions(t *testing.T) {
	f := newFixture(t)
	e, _ := f.enroller()
	if f.prepare(e) {
		t.Fatal("started with no Secret")
	}
	wantReason(t, e, status.False, status.ProvisioningTokenMissing)
	wantCondition(t, e, status.UplinkConnected, status.Unknown, status.NotEnrolled)
	wantCondition(t, e, status.IdentityValid, status.Unknown, status.NotEnrolled)
	wantCondition(t, e, status.Reporting, status.Unknown, status.NotEnrolled)
	if f.hub.checks != 0 {
		t.Fatal("probed the uplink with no identity")
	}
}

// TestEnrollingConditions: while Machine Room enrolls, Enrolled says so;
// the check that finishes the enrollment sets UplinkConnected, and a
// refusal of credentials the uplink never accepted is UplinkUnauthorized.
func TestEnrollingConditions(t *testing.T) {
	f := newFixture(t)
	f.apply("tok-1", token(t, "tok-1", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	wantReason(t, e, status.False, status.Enrolling)

	f.enrolled("key-1")
	f.identity(start.Add(365*24*time.Hour), time.Time{})
	f.hub.checkErr = &uplink.Error{Reason: status.UplinkUnauthorized, Err: errors.New("nats: Authorization Violation")}
	f.mustSupervise(e)
	wantReason(t, e, status.False, status.UplinkUnauthorized)
	// One failed check does not make UplinkConnected False; two in a row do.
	wantCondition(t, e, status.UplinkConnected, status.Unknown, status.Starting)
	f.mustSupervise(e)
	wantCondition(t, e, status.UplinkConnected, status.False, status.UplinkUnauthorized)
	wantCondition(t, e, status.IdentityValid, status.True, status.Valid)

	f.hub.checkErr = nil
	f.mustSupervise(e)
	wantReason(t, e, status.True, status.Provisioned)
	wantCondition(t, e, status.UplinkConnected, status.True, status.Connected)
}

// probes runs Supervise n times, a ProbeInterval apart, so each probes.
func (f *fixture) probes(e *Enroller, n int) {
	f.t.Helper()
	for range n {
		f.mustSupervise(e)
		f.now = f.now.Add(DefaultProbeInterval)
	}
}

// TestProbe: once the site enrolled, the probes set UplinkConnected from
// the error of their connections, classified from the real error, once
// enough fail in a row.
func TestProbe(t *testing.T) {
	tests := []struct {
		name string
		err  error
		n    int // the probes that make it so
		want status.Reason
	}{
		{name: "connected", n: 1, want: status.Connected},
		{name: "no route", err: &uplink.Error{Reason: status.UplinkUnreachable, Err: errors.New("dial tcp: no route to host")}, n: 2, want: status.UplinkUnreachable},
		{name: "untrusted CA", err: &uplink.Error{Reason: status.CAUntrusted, Err: errors.New("x509: certificate signed by unknown authority")}, n: 2, want: status.CAUntrusted},
		{name: "connection limit", err: &uplink.Error{Reason: status.ConnectionLimit, Err: errors.New("maximum account active connections exceeded")}, n: 2, want: status.ConnectionLimit},
		// Credentials the uplink accepted before, refused three times in a
		// row now, were revoked.
		{name: "revoked", err: &uplink.Error{Reason: status.UplinkUnauthorized, Err: errors.New("nats: Authorization Violation")}, n: 3, want: status.Revoked},
		{name: "revoked, said", err: &uplink.Error{Reason: status.Revoked, Err: errors.New("nats: authentication revoked")}, n: 2, want: status.Revoked},
		// An account whose own authentication expired is not a revocation.
		{name: "account expired", err: &uplink.Error{Reason: status.UplinkUnauthorized, Err: errors.New("nats: account authentication expired")}, n: 2, want: status.UplinkUnauthorized},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, e := enrolledSite(t, start.Add(365*24*time.Hour))
			f.probes(e, 1)
			wantCondition(t, e, status.UplinkConnected, status.True, status.Connected)
			f.hub.checkErr = tt.err
			s := status.False
			if tt.err == nil {
				s = status.True
			} else {
				// Until enough probes fail in a row, the last state holds.
				f.probes(e, tt.n-1)
				c := e.status().Get(status.UplinkConnected)
				if c.Status != status.True || c.Reason != status.Connected || !strings.Contains(c.Message, "failed in a row") {
					t.Fatalf("after %d failed probes UplinkConnected is %+v", tt.n-1, c)
				}
			}
			f.probes(e, 1)
			wantCondition(t, e, status.UplinkConnected, s, tt.want)
			wantReason(t, e, status.True, status.Provisioned)

			// One success clears the count.
			f.hub.checkErr = nil
			f.probes(e, 1)
			wantCondition(t, e, status.UplinkConnected, status.True, status.Connected)
			if e.failures != 0 || e.violations != 0 {
				t.Fatalf("the counts are %d and %d after a success", e.failures, e.violations)
			}
		})
	}
}

// TestProbeUnreadable: a site whose files the agent cannot read is not
// taken for an uplink that does not answer.
func TestProbeUnreadable(t *testing.T) {
	f, e := enrolledSite(t, start.Add(365*24*time.Hour))
	f.hub.checkErr = &uplink.Error{Reason: status.IdentityUnreadable, Err: errors.New("read the site's NATS key: no such file")}
	f.probes(e, 2)
	wantCondition(t, e, status.UplinkConnected, status.Unknown, status.IdentityUnreadable)
}

// TestProbeExpiredIdentity: the uplink refuses an identity that expired as
// it refuses a revoked one; the agent knows the expiry.
func TestProbeExpiredIdentity(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	f.identity(start.Add(365*24*time.Hour), start.Add(time.Minute))
	f.setState(State{Used: []string{"tok-1"}})
	e, _ := f.enroller()
	f.prepare(e)
	f.now = start.Add(time.Hour)
	f.hub.checkErr = &uplink.Error{Reason: status.UplinkUnauthorized, Err: errors.New("nats: Authorization Violation")}
	f.probes(e, 2)
	wantCondition(t, e, status.UplinkConnected, status.False, status.IdentityExpired)
	wantCondition(t, e, status.IdentityValid, status.False, status.IdentityExpired)

	// A server JWT that expired is not what the uplink checks: refused
	// credentials of a site whose NATS user JWT is current were revoked.
	f, e = enrolledSite(t, start.Add(time.Minute))
	f.now = start.Add(time.Hour)
	f.hub.checkErr = &uplink.Error{Reason: status.UplinkUnauthorized, Err: errors.New("nats: Authorization Violation")}
	f.probes(e, 3)
	wantCondition(t, e, status.UplinkConnected, status.False, status.Revoked)
}

// TestStartingConditions: a site with an identity says Starting, not
// NotEnrolled, before its first probe, and reads its identity at once.
func TestStartingConditions(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	f.identity(start.Add(365*24*time.Hour), time.Time{})
	f.setState(State{Used: []string{"tok-1"}})
	e, _ := f.enroller()
	f.prepare(e)
	wantCondition(t, e, status.UplinkConnected, status.Unknown, status.Starting)
	wantCondition(t, e, status.IdentityValid, status.True, status.Valid)
}

// TestNATSUserExpiryFromCredentials: a site whose uplink URL names a
// credentials file has its NATS user JWT there.
func TestNATSUserExpiryFromCredentials(t *testing.T) {
	f := newFixture(t)
	exp := start.Add(48 * time.Hour)
	account, err := nkeys.CreateAccount()
	if err != nil {
		t.Fatal(err)
	}
	user, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	upub, err := user.PublicKey()
	if err != nil {
		t.Fatal(err)
	}
	uc := natsjwt.NewUserClaims(upub)
	uc.Expires = exp.Unix()
	ujwt, err := uc.Encode(account)
	if err != nil {
		t.Fatal(err)
	}
	seed, err := user.Seed()
	if err != nil {
		t.Fatal(err)
	}
	creds, err := natsjwt.FormatUserConfig(ujwt, seed)
	if err != nil {
		t.Fatal(err)
	}
	f.write("nats.creds", string(creds))
	f.write(layout.ConfigFile, "machine_room.source.host=wss://uplink.example:443?credentials="+filepath.Join(f.dir, "nats.creds")+"\n")
	got, err := NATSUserExpiry(f.dir)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(exp) {
		t.Fatalf("got %s, want %s", got, exp)
	}
}

func TestIdentityValid(t *testing.T) {
	day := 24 * time.Hour
	tests := []struct {
		name         string
		exp, natsExp time.Time
		status       status.ConditionStatus
		want         status.Reason
	}{
		{name: "valid", exp: start.Add(365 * day), status: status.True, want: status.Valid},
		{name: "no expiry", status: status.True, want: status.Valid},
		{name: "expiring", exp: start.Add(29 * day), status: status.True, want: status.IdentityExpiring},
		{name: "NATS user expiring", exp: start.Add(365 * day), natsExp: start.Add(day), status: status.True, want: status.IdentityExpiring},
		{name: "expired", exp: start.Add(-time.Second), status: status.False, want: status.IdentityExpired},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.enrolled("key-1")
			f.identity(tt.exp, tt.natsExp)
			f.setState(State{Used: []string{"tok-1"}})
			e, _ := f.enroller()
			f.prepare(e)
			f.mustSupervise(e)
			wantCondition(t, e, status.IdentityValid, tt.status, tt.want)
		})
	}

	f := newFixture(t)
	f.enrolled("key-1") // a server.jwt that does not parse
	f.setState(State{Used: []string{"tok-1"}})
	e, _ := f.enroller()
	f.prepare(e)
	f.mustSupervise(e)
	wantCondition(t, e, status.IdentityValid, status.Unknown, status.IdentityUnreadable)
}

func TestIdentityExpiry(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	exp := start.Add(48 * time.Hour)
	f.identity(exp.Add(time.Hour), exp)
	got, err := IdentityExpiry(f.dir)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(exp) {
		t.Fatalf("got %s, want the NATS user's %s", got, exp)
	}
	if _, err := IdentityExpiry(filepath.Join(f.dir, "missing")); err == nil {
		t.Fatal("read an identity that is not there")
	}
}
