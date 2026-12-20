// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/nats-io/nkeys"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/holos-run/api/brokerauth"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
	"github.com/holos-run/api/gen/holos/console/v1/consolev1connect"
)

// placementServer answers MintSeedToken, after checking the broker's
// signature as the console does.
type placementServer struct {
	consolev1connect.UnimplementedPlacementServiceHandler
	t      *testing.T
	pub    string
	refuse bool
}

func (s *placementServer) MintSeedToken(_ context.Context, req *connect.Request[consolev1.MintSeedTokenRequest]) (*connect.Response[consolev1.MintSeedTokenResponse], error) {
	if s.refuse {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("the placement has an ACTIVE token an owner created"))
	}
	return connect.NewResponse(&consolev1.MintSeedTokenResponse{
		ProvisioningToken: &consolev1.ProvisioningToken{
			Name:       req.Msg.GetName() + "/provisioningTokens/abc",
			ExpireTime: timestamppb.New(time.Now().Add(10 * time.Minute)),
		},
		Token: "jwt",
	}), nil
}

func TestConsoleMinter(t *testing.T) {
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	seed, _ := kp.Seed()
	pub, _ := kp.PublicKey()
	keyFile := filepath.Join(t.TempDir(), "nats.nkey")
	if err := os.WriteFile(keyFile, seed, 0o600); err != nil {
		t.Fatal(err)
	}
	srv := &placementServer{t: t, pub: pub}
	path, h := consolev1connect.NewPlacementServiceHandler(srv)
	mux := http.NewServeMux()
	mux.Handle(path, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := readAll(r)
		got, err := brokerauth.Verify(r.Header, r.Method, r.URL.Path, body, time.Now())
		if err != nil || got != pub {
			t.Errorf("signature: key %s, %v", got, err)
			http.Error(w, "unsigned", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	}))
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	m := &ConsoleMinter{URL: ts.URL, KeyFile: keyFile, HTTP: ts.Client()}
	tok, err := m.MintSeedToken(t.Context(), "checkout", "dev-east")
	if err != nil {
		t.Fatal(err)
	}
	if tok.ID != "abc" || tok.JWT != "jwt" || time.Until(tok.Expires) < 9*time.Minute {
		t.Fatalf("token %+v", tok)
	}

	srv.refuse = true
	if _, err := m.MintSeedToken(t.Context(), "checkout", "dev-east"); !errors.Is(err, ErrSeedRefused) {
		t.Fatalf("a refusal = %v, want ErrSeedRefused", err)
	}
}

// readAll reads a request's body and puts it back.
func readAll(r *http.Request) ([]byte, error) {
	b, err := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(b))
	return b, err
}
