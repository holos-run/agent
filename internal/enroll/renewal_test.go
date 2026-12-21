// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package enroll

import (
	"crypto/ed25519"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/choria-io/tokens"
	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/protobuf/types/known/timestamppb"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/status"
)

// renewalToken returns a renewal JWT of the id that expires at exp.
func renewalToken(t *testing.T, id string, exp time.Time) string {
	t.Helper()
	c, err := tokens.NewProvisioningClaims(false, true, "cht", "", "", []string{"wss://enroll.example:443"}, "", "", "", "", "test", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	c.ID = id
	c.ExpiresAt = jwt.NewNumericDate(exp)
	c.Extensions = tokens.MapClaims{"org": "acme", "renewal": "true"}
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := tokens.SignToken(c, key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// renewing is a site with 20 days left on the identity it enrolled with.
func renewing(t *testing.T) (*fixture, time.Time) {
	f := newFixture(t)
	f.enrolled("key-1")
	exp := start.Add(20 * 24 * time.Hour)
	f.identity(exp, time.Time{})
	f.write(layout.SiteIdentityFile, "site-one\n")
	f.setState(State{Used: []string{"tok-1"}})
	return f, exp
}

func (f *fixture) offer(id string, exp time.Time) (string, error) {
	f.t.Helper()
	tokExp := f.now.Add(24 * time.Hour)
	jwt := renewalToken(f.t, id, tokExp)
	_, err := Offer(f.dir, &consolev1.IdentityRenewalDirective{
		ProvisioningJwt: jwt, IdentityExpireTime: timestamppb.New(exp), ExpireTime: timestamppb.New(tokExp),
	}, f.now)
	return jwt, err
}

// startRenewal offers a token and starts the site again with it.
func (f *fixture) startRenewal(id string, exp time.Time) {
	f.t.Helper()
	running, _ := f.enroller()
	f.mustSupervise(running)
	jwt, err := f.offer(id, exp)
	if err != nil {
		f.t.Fatal(err)
	}
	if err := f.supervise(running); !errors.Is(err, ErrRestart) {
		f.t.Fatalf("got %v, want a restart", err)
	}
	e, _ := f.enroller()
	if !f.prepare(e) {
		f.t.Fatalf("did not renew: %+v", e.Condition())
	}
	// Machine Room finds no configuration, the token, and the site's key and
	// name, and enrolls as the same site. Its data stays.
	for _, name := range renewed {
		if f.read(name) != "" {
			f.t.Errorf("%s is left", name)
		}
	}
	if f.read(layout.TokenFile) != jwt || f.read(layout.NKeyFile) != "key-1" || f.read(layout.SiteIdentityFile) != "site-one" ||
		f.readData(filepath.Join("jetstream", "store")) != "key-1" {
		f.t.Fatalf("the site lost its key, its name or its data, or has no token: %q %q %q %q", f.read(layout.TokenFile), f.read(layout.NKeyFile), f.read(layout.SiteIdentityFile), f.readData(filepath.Join("jetstream", "store")))
	}
	if got := f.state(); got.Enrolling != id || !got.Renewing {
		f.t.Fatalf("state is %+v", got)
	}
}

// TestRenewal: a renewal token enrolls the site again with its own key; once
// the uplink accepts the new identity, nothing of the renewal is left, and
// the directive read again does nothing.
func TestRenewal(t *testing.T) {
	f, exp := renewing(t)
	f.startRenewal("ren-1", exp)

	// A pod that restarts before Machine Room enrolled goes on with it.
	again, _ := f.enroller()
	if !f.prepare(again) || f.read(layout.TokenFile) == "" || f.state().Enrolling != "ren-1" {
		t.Fatal("a restart gave up the renewal")
	}

	next := start.Add(90 * 24 * time.Hour)
	f.write(layout.SeedFile, "seed-2")
	f.identity(next, time.Time{})
	after, _ := f.enroller()
	if !f.prepare(after) {
		t.Fatal("did not start with the new identity")
	}
	f.mustSupervise(after)
	f.mustSupervise(after)
	if got := f.state(); got.Enrolling != "" || got.Renewing || !slices.Equal(got.Used, []string{"tok-1", "ren-1"}) {
		t.Fatalf("state is %+v", got)
	}
	for _, name := range []string{layout.RenewalFile, layout.TokenFile, backupName} {
		if _, err := os.Stat(filepath.Join(f.dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s is left: %v", name, err)
		}
	}
	if c := after.status().Get(status.IdentityValid); c.Reason != status.Valid {
		t.Errorf("IdentityValid is %+v", c)
	}
	if _, err := f.offer("ren-1", exp); !errors.Is(err, ErrNotDue) {
		t.Errorf("the directive read again: %v", err)
	}
	if _, err := f.offer("ren-old", exp); !errors.Is(err, ErrNotDue) {
		t.Errorf("another token for the identity it renewed: %v", err)
	}
}

// TestRenewalFails: a renewal whose identity never comes, or that the uplink
// refuses, puts the old identity back in 15 minutes, says so, and does not
// try the token again. The next one works.
func TestRenewalFails(t *testing.T) {
	for name, minted := range map[string]bool{"never enrolled": false, "refused by the uplink": true} {
		t.Run(name, func(t *testing.T) {
			f, exp := renewing(t)
			old := f.read(layout.JWTFile)
			f.startRenewal("ren-1", exp)
			if minted {
				f.write(layout.SeedFile, "seed-2")
				f.identity(start.Add(90*24*time.Hour), time.Time{})
				f.hub.checkErr = errors.New("nats: Authorization Violation")
			}
			e, _ := f.enroller()
			if !f.prepare(e) {
				t.Fatal("did not start")
			}
			f.mustSupervise(e)
			f.now = f.now.Add(MaxEnrollTime)
			if err := f.supervise(e); !errors.Is(err, ErrRestart) {
				t.Fatalf("got %v, want a restart to put the identity back", err)
			}
			f.hub.checkErr = nil
			back, _ := f.enroller()
			if !f.prepare(back) || f.read(layout.JWTFile) != old || f.read(layout.SeedFile) != "seed" || f.read(layout.NKeyFile) != "key-1" {
				t.Fatal("the previous identity is not back")
			}
			f.mustSupervise(back)
			c := back.status().Get(status.IdentityValid)
			if c.Status != status.True || c.Reason != status.RenewalFailed || !strings.Contains(c.Message, "2026-12-18T06:15:00Z failed") {
				t.Errorf("IdentityValid is %+v", c)
			}
			if c := back.Condition(); c.Status != status.True || c.Reason != status.Provisioned {
				t.Errorf("Enrolled is %+v", c)
			}
			if _, err := f.offer("ren-1", exp); !errors.Is(err, ErrNotDue) {
				t.Errorf("the token that failed, again: %v", err)
			}
			f.startRenewal("ren-2", exp)
		})
	}
}

// TestRenewalInterrupted: an agent stopped while it set its identity aside
// starts again with it, whole.
func TestRenewalInterrupted(t *testing.T) {
	f, exp := renewing(t)
	if _, err := f.offer("ren-1", exp); err != nil {
		t.Fatal(err)
	}
	// Committed, and the token not written: the identity is put back.
	if err := (volume{config: f.dir, data: f.data}).setAsideToRenew(); err != nil {
		t.Fatal(err)
	}
	e, _ := f.enroller()
	if !f.prepare(e) || f.read(layout.NKeyFile) != "key-1" {
		t.Fatal("did not go on")
	}
	// It then renews with the same token.
	if got := f.state(); got.Enrolling != "ren-1" {
		t.Fatalf("state is %+v", got)
	}
}

// TestRenewalByHand: an owner's renewal token, applied as the Secret, renews
// a site past its expiry, with no restart by hand; and a site with no
// identity says it cannot be renewed.
func TestRenewalByHand(t *testing.T) {
	f, exp := renewing(t)
	f.now = exp.Add(time.Hour)
	running, _ := f.enroller()
	f.mustSupervise(running)
	if c := running.status().Get(status.IdentityValid); c.Reason != status.IdentityExpired {
		t.Fatalf("IdentityValid is %+v", c)
	}
	f.apply("ren-1", renewalToken(t, "ren-1", f.now.Add(10*time.Minute)))
	if err := f.supervise(running); !errors.Is(err, ErrRestart) {
		t.Fatalf("got %v, want a restart", err)
	}
	e, _ := f.enroller()
	if !f.prepare(e) || f.read(layout.NKeyFile) != "key-1" || !f.state().Renewing {
		t.Fatal("did not renew")
	}
	f.write(layout.SeedFile, "seed-2")
	f.identity(f.now.Add(90*24*time.Hour), time.Time{})
	after, _ := f.enroller()
	if !f.prepare(after) {
		t.Fatal("did not start with the new identity")
	}
	f.mustSupervise(after)
	if f.secretID() != "" {
		t.Errorf("left the Secret; state %+v, Enrolled %+v", f.state(), after.Condition())
	}

	fresh := newFixture(t)
	fresh.apply("ren-2", renewalToken(t, "ren-2", start.Add(10*time.Minute)))
	e, _ = fresh.enroller()
	if fresh.prepare(e) {
		t.Fatal("a site with no identity took a renewal token")
	}
	wantReason(t, e, status.False, status.ProvisioningTokenInvalid)
}

// TestOfferRefuses covers directives that hold no token the site can use.
func TestOfferRefuses(t *testing.T) {
	f, exp := renewing(t)
	good := func() *consolev1.IdentityRenewalDirective {
		return &consolev1.IdentityRenewalDirective{ProvisioningJwt: renewalToken(t, "ren-1", start.Add(time.Hour)), IdentityExpireTime: timestamppb.New(exp)}
	}
	for name, edit := range map[string]func(d *consolev1.IdentityRenewalDirective){
		"no token":             func(d *consolev1.IdentityRenewalDirective) { d.ProvisioningJwt = "" },
		"no renewal":           func(d *consolev1.IdentityRenewalDirective) { d.ProvisioningJwt = token(t, "tok-9", time.Hour) },
		"expired":              func(d *consolev1.IdentityRenewalDirective) { d.ProvisioningJwt = renewalToken(t, "ren-1", start) },
		"no identity's expiry": func(d *consolev1.IdentityRenewalDirective) { d.IdentityExpireTime = nil },
	} {
		d := good()
		edit(d)
		if _, err := Offer(f.dir, d, start); err == nil || errors.Is(err, ErrNotDue) {
			t.Errorf("%s: %v", name, err)
		}
	}
	d := good()
	d.IdentityExpireTime = timestamppb.New(exp.Add(-time.Second))
	if _, err := Offer(f.dir, d, start); !errors.Is(err, ErrNotDue) {
		t.Errorf("a renewal of an identity before this one: %v", err)
	}
	if f.read(layout.RenewalFile) != "" {
		t.Error("kept a token it cannot use")
	}
	if _, err := Offer(f.dir, good(), start); err != nil {
		t.Error(err)
	}
}
