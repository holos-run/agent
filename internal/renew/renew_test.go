// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package renew

import (
	"context"
	"crypto/ed25519"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/choria-io/tokens"
	"github.com/golang-jwt/jwt/v5"
	natsjwt "github.com/nats-io/jwt/v2"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/uplink"
)

func must[T any](t *testing.T) func(v T, err error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

// site writes an identity that expires at exp, and returns its directory.
func site(t *testing.T, exp time.Time) string {
	t.Helper()
	dir := t.TempDir()
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	c := must[*tokens.ServerClaims](t)(tokens.NewServerClaims("site-one", []string{"choria"}, "choria", nil, nil, pub, "test", time.Hour))
	c.ExpiresAt = jwt.NewNumericDate(exp)
	account := must[nkeys.KeyPair](t)(nkeys.CreateAccount())
	user := must[nkeys.KeyPair](t)(nkeys.CreateUser())
	ujwt := must[string](t)(natsjwt.NewUserClaims(must[string](t)(user.PublicKey())).Encode(account))
	for name, v := range map[string]string{
		layout.JWTFile:    must[string](t)(tokens.SignToken(c, key)),
		layout.ConfigFile: "machine_room.source.host=wss://uplink.example:443\n" + uplink.NatsJWTKey + "=" + ujwt + "\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func directive(t *testing.T, id string, exp time.Time) []byte {
	t.Helper()
	c := must[*tokens.ProvisioningClaims](t)(tokens.NewProvisioningClaims(false, true, "cht", "", "", []string{"wss://enroll.example:443"}, "", "", "", "", "test", time.Hour))
	c.ID = id
	c.Extensions = tokens.MapClaims{"renewal": "true"}
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	return must[[]byte](t)(protojson.Marshal(&consolev1.IdentityRenewalDirective{
		ProvisioningJwt: must[string](t)(tokens.SignToken(c, key)), IdentityExpireTime: timestamppb.New(exp), ExpireTime: timestamppb.New(time.Now().Add(time.Hour)),
	}))
}

// TestWatch: the renewal key of the site's bucket reaches the volume, before
// and after the bucket exists, and a directive that is none is logged once.
func TestWatch(t *testing.T) {
	opts := &natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true}
	s := must[*natsserver.Server](t)(natsserver.NewServer(opts))
	go s.Start()
	t.Cleanup(s.Shutdown)
	if !s.ReadyForConnections(10 * time.Second) {
		t.Fatal("the NATS server did not start")
	}
	nc := must[*nats.Conn](t)(nats.Connect(s.ClientURL()))
	t.Cleanup(nc.Close)
	js := must[jetstream.JetStream](t)(jetstream.New(nc))

	exp := time.Now().Add(20 * 24 * time.Hour).Truncate(time.Second)
	dir := site(t, exp)
	log, hook := test.NewNullLogger()
	key := delegation.AgentRenewalKey("0f8b")
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		Watch(ctx, js, key, &Taker{ConfigDir: dir, Log: logrus.NewEntry(log)}, 5*time.Millisecond)
		close(done)
	}()
	defer func() { cancel(); <-done }()
	time.Sleep(30 * time.Millisecond)
	kv := must[jetstream.KeyValue](t)(js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: configBucket}))
	eventually := func(what string, f func() bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); !f(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("waited for %s", what)
			}
		}
	}
	must[uint64](t)(kv.Put(ctx, key, []byte("{")))
	eventually("the refusal", func() bool { return len(hook.AllEntries()) > 0 })
	time.Sleep(50 * time.Millisecond)
	if n := len(hook.AllEntries()); n != 1 {
		t.Errorf("logged %d times", n)
	}
	kept := func() bool { _, err := os.Stat(filepath.Join(dir, layout.RenewalFile)); return err == nil }
	if kept() {
		t.Fatal("kept something")
	}
	must[uint64](t)(kv.Put(ctx, key, directive(t, "ren-1", exp)))
	eventually("the token", kept)
}
