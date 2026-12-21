// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package site

import (
	"crypto/ed25519"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/choria-io/tokens"
	"github.com/golang-jwt/jwt/v5"
	natsjwt "github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"

	"github.com/holos-run/agent/internal/facts"
	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/uplink"
)

// TestFactsIdentityExpireTime: the facts report when the identity on the
// volume expires, each time as the volume holds it then, and nothing before
// the site enrolled or for an identity that does not expire.
func TestFactsIdentityExpireTime(t *testing.T) {
	dir := t.TempDir()
	if err := facts.Write(dir, facts.Site{Namespace: "holos-broker"}); err != nil {
		t.Fatal(err)
	}
	want := func(step string, want any) {
		t.Helper()
		m, err := AdditionalFacts(t.Context(), runtimeOptions{dir: dir}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if m[facts.IdentityExpireTimeKey] != want {
			t.Errorf("%s: %s = %v, want %v", step, facts.IdentityExpireTimeKey, m[facts.IdentityExpireTimeKey], want)
		}
	}
	want("before enrollment", nil)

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
	ujwt, err := natsjwt.NewUserClaims(upub).Encode(account)
	if err != nil {
		t.Fatal(err)
	}
	conf := "machine_room.source.host=wss://uplink.example:443\n" + uplink.NatsJWTKey + "=" + ujwt + "\n"
	if err := os.WriteFile(filepath.Join(dir, layout.ConfigFile), []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	identity := func(exp *jwt.NumericDate) {
		t.Helper()
		c, err := tokens.NewServerClaims("broker", []string{"choria"}, "choria", nil, nil, pub, "test", time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		c.ExpiresAt = exp
		s, err := tokens.SignToken(c, key)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, layout.JWTFile), []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	first := time.Date(2027, 3, 1, 12, 0, 0, 0, time.FixedZone("PST", -8*3600))
	identity(jwt.NewNumericDate(first))
	want("enrolled", "2027-03-01T20:00:00Z")
	identity(jwt.NewNumericDate(first.AddDate(1, 0, 0)))
	want("enrolled again", "2028-03-01T20:00:00Z")
	identity(nil)
	want("an identity that does not expire", nil)
}
