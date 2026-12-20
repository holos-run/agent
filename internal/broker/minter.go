// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/nats-io/nkeys"

	"github.com/holos-run/api/brokerauth"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
	"github.com/holos-run/api/gen/holos/console/v1/consolev1connect"
)

// ConsoleMinter mints seed tokens with the console's
// PlacementService.MintSeedToken, over HTTPS, signing each request with
// the broker's site key, the NATS user key it enrolled with, as
// holos-run/api's brokerauth package says.
type ConsoleMinter struct {
	// URL is the console's base URL, such as https://console.holos.build.
	URL string
	// KeyFile holds the seed of the broker's NATS user key, which Machine
	// Room keeps in its configuration directory. It is read at each call,
	// since the broker enrolls again with a new key.
	KeyFile string
	// HTTP is the client the requests go through. http.DefaultClient if
	// nil.
	HTTP *http.Client
	// Now returns the time. time.Now if nil.
	Now func() time.Time
}

// MintSeedToken implements Minter. A refusal of the console with
// FAILED_PRECONDITION wraps ErrSeedRefused.
func (m *ConsoleMinter) MintSeedToken(ctx context.Context, project, placement string) (SeedToken, error) {
	seed, err := os.ReadFile(m.KeyFile)
	if err != nil {
		return SeedToken{}, fmt.Errorf("read the broker's site key: %w", err)
	}
	kp, err := nkeys.FromSeed(bytes.TrimSpace(seed))
	if err != nil {
		return SeedToken{}, fmt.Errorf("the broker's site key in %s: %w", m.KeyFile, err)
	}
	defer kp.Wipe()
	hc := m.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	signed := &http.Client{
		Transport:     &signer{next: hc.Transport, kp: kp, now: m.now},
		Timeout:       hc.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	client := consolev1connect.NewPlacementServiceClient(signed, strings.TrimRight(m.URL, "/"))
	name := "projects/" + project + "/placements/" + placement
	resp, err := client.MintSeedToken(ctx, connect.NewRequest(&consolev1.MintSeedTokenRequest{Name: name}))
	if err != nil {
		if connect.CodeOf(err) == connect.CodeFailedPrecondition {
			var ce *connect.Error
			msg := err.Error()
			if errors.As(err, &ce) {
				msg = ce.Message()
			}
			return SeedToken{}, fmt.Errorf("%w: %s", ErrSeedRefused, msg)
		}
		return SeedToken{}, fmt.Errorf("mint a seed token for %s: %w", name, err)
	}
	t := resp.Msg.GetProvisioningToken()
	id := t.GetName()
	if i := strings.LastIndex(id, "/"); i >= 0 {
		id = id[i+1:]
	}
	if resp.Msg.GetToken() == "" || id == "" {
		return SeedToken{}, fmt.Errorf("mint a seed token for %s: the console's answer holds no token", name)
	}
	expires := t.GetExpireTime().AsTime()
	if !t.GetExpireTime().IsValid() || !expires.After(m.now()) {
		// A token lives 10 minutes; one with no expiry is held for that.
		expires = m.now().Add(10 * time.Minute)
	}
	return SeedToken{ID: id, JWT: resp.Msg.GetToken(), Expires: expires}, nil
}

func (m *ConsoleMinter) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

// signer signs each request with the broker's key.
type signer struct {
	next http.RoundTripper
	kp   nkeys.KeyPair
	now  func() time.Time
}

func (s *signer) RoundTrip(r *http.Request) (*http.Response, error) {
	var body []byte
	if r.Body != nil {
		b, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			return nil, err
		}
		body = b
	}
	h, err := brokerauth.Sign(s.kp, r.Method, r.URL.Path, body, s.now())
	if err != nil {
		return nil, err
	}
	r = r.Clone(r.Context())
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	for k, v := range h {
		r.Header[k] = v
	}
	next := s.next
	if next == nil {
		next = http.DefaultTransport
	}
	return next.RoundTrip(r)
}
