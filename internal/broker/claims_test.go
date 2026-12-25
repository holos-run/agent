// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/sirupsen/logrus"
	"go.holos.run/authenticator/delegated"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

const (
	testIssuer    = "https://console.example.com"
	testAudience  = "organizations/acme/clusters/dev-east"
	testPlacement = "dev-east"
	brokerNS      = "holos-broker"
	brokerUser    = "system:serviceaccount:holos-broker:holos-broker"
)

// backendRequest is what the fake Backend records of each request: the
// verb, the path and the record presented as the bearer token.
type backendRequest struct {
	Method, Path, Record string
}

// fakeBackend stands in for the authenticator's Backend: it records each
// request, then sends it to the API server impersonating the person the
// record names, in the record's groups, as the Backend does once it
// verified the record.
type fakeBackend struct {
	t     *testing.T
	admin *rest.Config

	mu  sync.Mutex
	got []backendRequest
}

func (b *fakeBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	record := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	b.mu.Lock()
	b.got = append(b.got, backendRequest{Method: r.Method, Path: r.URL.Path, Record: record})
	b.mu.Unlock()

	c := unverifiedClaims(b.t, record)
	cfg := rest.CopyConfig(b.admin)
	cfg.Impersonate = rest.ImpersonationConfig{UserName: c.Email, Groups: c.Groups}
	hc, err := rest.HTTPClientFor(cfg)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, strings.TrimRight(cfg.Host, "/")+r.URL.RequestURI(), r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	req.Header.Set("Accept", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (b *fakeBackend) requests() []backendRequest {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.got)
}

// lockedSubmitter records submissions from the loop and the watch.
type lockedSubmitter struct {
	mu  sync.Mutex
	got []submitted
}

func (s *lockedSubmitter) Submit(subject, id string, payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.got = append(s.got, submitted{subject, id, payload})
	return nil
}

func (s *lockedSubmitter) reports(t *testing.T) []*consolev1.PlacementReport {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*consolev1.PlacementReport
	for _, g := range s.got {
		if g.subject != delegation.PlacementReportSubject {
			continue
		}
		var r consolev1.PlacementReport
		if err := protojson.Unmarshal(g.payload, &r); err != nil {
			t.Fatal(err)
		}
		out = append(out, &r)
	}
	return out
}

func (s *lockedSubmitter) answers(t *testing.T) []*delegationv1.Answer {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*delegationv1.Answer
	for _, g := range s.got {
		if g.subject != delegation.AnswerSubject {
			continue
		}
		var a delegationv1.Answer
		if err := protojson.Unmarshal(g.payload, &a); err != nil {
			t.Fatal(err)
		}
		out = append(out, &a)
	}
	return out
}

func (s *lockedSubmitter) policies(t *testing.T) []*consolev1.ClaimPolicy {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*consolev1.ClaimPolicy
	for _, g := range s.got {
		if g.subject != delegation.ClaimPolicySubject {
			continue
		}
		var p consolev1.ClaimPolicy
		if err := protojson.Unmarshal(g.payload, &p); err != nil {
			t.Fatal(err)
		}
		out = append(out, &p)
	}
	return out
}

// world is a real API server with the root and claim policy kinds, the
// broker's account with the rights the distro gives it, a fake Backend
// in front of the API server, and the console's signing key.
type world struct {
	t        *testing.T
	admin    *rest.Config
	adminDyn dynamic.Interface
	adminCS  kubernetes.Interface
	dyn      dynamic.Interface
	cs       kubernetes.Interface
	backend  *fakeBackend
	client   *delegated.Client
	key      jose.JSONWebKey
	keys     *jose.JSONWebKeySet
}

// handlers returns the broker's handlers over a fresh store and reporter,
// as after a start of the broker.
func (w *world) handlers(constrained bool) (*Handlers, *lockedSubmitter) {
	sub := &lockedSubmitter{}
	log := logrus.New()
	log.SetOutput(io.Discard)
	// Every message the handlers send passes the broker's own rules.
	gate := newGate(w.t, "")
	w.t.Cleanup(func() {
		if n := gate.Denied(); n != 0 {
			w.t.Errorf("the outbound allowlist denied %d message(s) of the broker's own", n)
		}
	})
	return &Handlers{
		Issuer:                   testIssuer,
		Audience:                 testAudience,
		Keys:                     w.keys,
		Backend:                  w.client,
		ConstrainedImpersonation: constrained,
		Dynamic:                  w.dyn,
		Namespace:                brokerNS,
		Store:                    &PlacementStore{Client: w.cs, Namespace: brokerNS},
		Reporter:                 &Reporter{Submitter: sub, Gate: gate},
		Log:                      logrus.NewEntry(log),
	}, sub
}

// TestHandlersAgainstAPIServer runs the broker's claim and owner handlers
// against a real kube-apiserver, through a fake Backend that records the
// request, the record presented and the verb.
//
// It needs kube-apiserver and etcd, as setup-envtest provides them in
// KUBEBUILDER_ASSETS.
func TestHandlersAgainstAPIServer(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("no kube-apiserver: set KUBEBUILDER_ASSETS, as CI does with setup-envtest")
	}
	w := newWorld(t)
	ctx := t.Context()
	w.setPolicy(map[string]any{"allowedDomains": []any{"example.com"}, "hold": "720h"})

	t.Run("a claim creates the root as the person", func(t *testing.T) {
		h, sub := w.handlers(true)
		rec := w.claimRecord("checkout", "ann@example.com", 1, nil)
		if err := h.HandlePlacement(ctx, rec); err != nil {
			t.Fatal(err)
		}
		got := w.backend.requests()
		if len(got) != 1 {
			t.Fatalf("the Backend got %d requests, want 1: %+v", len(got), got)
		}
		fwRecord := firstWriteOf(t, rec)
		if got[0].Method != http.MethodPost || got[0].Path != "/apis/console.holos.run/v1alpha1/projectroots" || got[0].Record != fwRecord {
			t.Fatalf("the Backend got %+v, want a create of the root with the first-write record", got[0])
		}
		root := w.root("checkout")
		if owners, _, _ := rootOwners(root); !slices.Equal(owners, []string{"ann@example.com"}) {
			t.Fatalf("the root's owners are %q", owners)
		}
		if _, ok := root.GetAnnotations()[CreatedForAnnotation]; ok {
			t.Fatal("a root created as the person carries the broker's created-for annotation")
		}
		wantReports(t, sub, "checkout", 1, consolev1.Placement_STATE_PENDING_BROKER, consolev1.Placement_REASON_ROOT_NOT_READY)
		p, ok, err := h.Store.Get(ctx, "checkout")
		if err != nil || !ok || p.Generation != 1 || p.Purpose != delegation.PurposeClaim || p.Person != "ann@example.com" || !p.Live() {
			t.Fatalf("the store holds %+v, %v, %v", p, ok, err)
		}

		// The same record again, as the loop reads it after the console
		// signed it again, creates nothing and reports nothing new.
		if err := h.HandlePlacement(ctx, rec); err != nil {
			t.Fatal(err)
		}
		if n := len(w.backend.requests()); n != 1 {
			t.Fatalf("the Backend got %d requests after a replay, want 1", n)
		}
		if n := len(sub.reports(t)); n != 1 {
			t.Fatalf("%d reports after a replay, want 1", n)
		}

		// After a start, the broker reads the counter from its ConfigMap
		// and reports the placement again.
		h2, sub2 := w.handlers(true)
		if err := h2.HandlePlacement(ctx, rec); err != nil {
			t.Fatal(err)
		}
		if n := len(w.backend.requests()); n != 1 {
			t.Fatalf("the Backend got %d requests after a start, want 1", n)
		}
		wantReports(t, sub2, "checkout", 1, consolev1.Placement_STATE_PENDING_BROKER, consolev1.Placement_REASON_ROOT_NOT_READY)
	})

	t.Run("the root's state and the claim policy are reported", func(t *testing.T) {
		h, sub := w.handlers(true)
		runCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { h.Run(runCtx); close(done) }()
		t.Cleanup(func() { cancel(); <-done })

		eventually(t, "the placement reported at the start of the watch", func() bool {
			r := sub.reports(t)
			return len(r) > 0 && r[len(r)-1].GetState() == consolev1.Placement_STATE_PENDING_BROKER
		})
		eventually(t, "the claim policy reported", func() bool {
			p := sub.policies(t)
			return len(p) > 0 && slices.Equal(p[len(p)-1].GetAllowedDomains(), []string{"example.com"})
		})

		w.setRootStatus("checkout", "ERROR", map[string]any{
			"type": "ResourcesReady", "status": "False", "reason": "ApplyFailed",
			"message": `namespaces "checkout" is owned by another`,
		})
		eventually(t, "the root KRO cannot apply reported from its conditions", func() bool {
			r := sub.reports(t)
			last := r[len(r)-1]
			return last.GetReason() == consolev1.Placement_REASON_ROOT_NOT_READY && last.GetMessage() == wordsRootFailing
		})

		w.setRootStatus("checkout", "ACTIVE", map[string]any{"type": "Ready", "status": "True"})
		eventually(t, "the ready root reported READY", func() bool {
			r := sub.reports(t)
			return r[len(r)-1].GetState() == consolev1.Placement_STATE_READY
		})

		w.setPolicy(map[string]any{"allowedDomains": []any{"example.com"}, "maxProjects": int64(50), "hold": "720h"})
		eventually(t, "the changed claim policy reported", func() bool {
			p := sub.policies(t)
			return p[len(p)-1].GetMaxProjects() == 50
		})
	})

	t.Run("the claim policy refuses a claim, naming the rule", func(t *testing.T) {
		h, sub := w.handlers(true)
		before := len(w.backend.requests())
		if err := h.HandlePlacement(ctx, w.claimRecord("elsewhere", "bob@example.org", 1, nil)); err != nil {
			t.Fatal(err)
		}
		r := wantReports(t, sub, "elsewhere", 1, consolev1.Placement_STATE_REFUSED, consolev1.Placement_REASON_POLICY_DOMAIN)
		if r.GetMessage() != wordsPolicyDomain {
			t.Fatalf("the refusal does not name the rule: %q", r.GetMessage())
		}

		w.setPolicy(map[string]any{"allowedDomains": []any{"example.com"}, "maxProjectsPerPerson": int64(1), "hold": "720h"})
		t.Cleanup(func() { w.setPolicy(map[string]any{"allowedDomains": []any{"example.com"}, "hold": "720h"}) })
		if err := h.HandlePlacement(ctx, w.claimRecord("second", "ann@example.com", 1, nil)); err != nil {
			t.Fatal(err)
		}
		wantReports(t, sub, "second", 1, consolev1.Placement_STATE_REFUSED, consolev1.Placement_REASON_POLICY_CAP_PER_PERSON)
		if n := len(w.backend.requests()); n != before {
			t.Fatalf("the Backend got %d requests for refused claims", n-before)
		}
		if w.rootExists("elsewhere") || w.rootExists("second") {
			t.Fatal("a refused claim made a root")
		}

		// The policy's refusal is not held: once the policy allows the
		// claim, the same claim signed again makes the root.
		w.setPolicy(map[string]any{"allowedDomains": []any{"example.com", "example.org"}, "hold": "720h"})
		if err := h.HandlePlacement(ctx, w.claimRecord("elsewhere", "bob@example.org", 1, nil)); err != nil {
			t.Fatal(err)
		}
		wantReports(t, sub, "elsewhere", 1, consolev1.Placement_STATE_PENDING_BROKER, consolev1.Placement_REASON_ROOT_NOT_READY)
		if !w.rootExists("elsewhere") {
			t.Fatal("the claim the policy allows now made no root")
		}
	})

	t.Run("the root is made from the signed claims, not the instance", func(t *testing.T) {
		h, _ := w.handlers(true)
		rec := w.claimRecordWith("tampered", "ann@example.com", 1, nil, nil, func(u *unstructured.Unstructured) {
			u.Object["spec"] = map[string]any{"owners": []any{"ann@example.com", "eve@example.com"}, "ownersRevision": int64(1000)}
			u.SetLabels(map[string]string{"app.kubernetes.io/managed-by": "eve"})
		})
		if err := h.HandlePlacement(ctx, rec); err != nil {
			t.Fatal(err)
		}
		root := w.root("tampered")
		owners, rev, _ := rootOwners(root)
		if !slices.Equal(owners, []string{"ann@example.com"}) || rev != 0 || len(root.GetLabels()) != 0 {
			t.Fatalf("the root holds owners %q at %d with labels %v", owners, rev, root.GetLabels())
		}
	})

	t.Run("a claim for another placement is refused", func(t *testing.T) {
		h, sub := w.handlers(true)
		before := len(w.backend.requests())
		rec := w.claimRecord("misplaced", "ann@example.com", 1, func(c *delegation.Claims) jose.JSONWebKey {
			c.Placement = "prod-west"
			return w.key
		})
		if err := h.HandlePlacement(ctx, rec); err != nil {
			t.Fatal(err)
		}
		if a := sub.answers(t); len(a) != 1 || a[0].GetReason() != delegationv1.Answer_REASON_OBJECT_MISMATCH {
			t.Fatalf("answers %v, want one refused with OBJECT_MISMATCH", a)
		}
		if n := len(w.backend.requests()); n != before {
			t.Fatal("the broker called the Backend for a claim of another placement")
		}
	})

	t.Run("a record that does not verify is dropped and answered", func(t *testing.T) {
		other := newKey(t, "other")
		for _, tc := range []struct {
			name   string
			mutate func(c *delegation.Claims) jose.JSONWebKey
			want   delegationv1.Answer_Reason
		}{
			{"signed by another key", func(*delegation.Claims) jose.JSONWebKey { return other }, delegationv1.Answer_REASON_BAD_SIGNATURE},
			{"for another cluster", func(c *delegation.Claims) jose.JSONWebKey {
				c.Audience = "organizations/acme/clusters/prod-west"
				return w.key
			}, delegationv1.Answer_REASON_WRONG_AUDIENCE},
			{"expired", func(c *delegation.Claims) jose.JSONWebKey {
				c.SetIssueTime(time.Now().Add(-time.Hour))
				return w.key
			}, delegationv1.Answer_REASON_RECORD_EXPIRED},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h, sub := w.handlers(true)
				before := len(w.backend.requests())
				rec := w.claimRecord("dropped", "ann@example.com", 1, tc.mutate)
				if err := h.HandlePlacement(ctx, rec); err != nil {
					t.Fatal(err)
				}
				a := sub.answers(t)
				if len(a) != 1 || a[0].GetState() != delegationv1.Answer_STATE_REFUSED || a[0].GetReason() != tc.want || a[0].GetRequestId() == "" {
					t.Fatalf("answers %v, want one refused with %v", a, tc.want)
				}
				if n := len(w.backend.requests()); n != before {
					t.Fatal("the broker called the Backend with a record that does not verify")
				}
				if _, ok, _ := h.Store.Get(ctx, "dropped"); ok {
					t.Fatal("the broker holds a placement of a record that does not verify")
				}
			})
		}

		// A first write for another person than the claim's.
		h, sub := w.handlers(true)
		before := len(w.backend.requests())
		rec := w.claimRecordWith("mixed", "ann@example.com", 1, nil, func(c *delegation.Claims) {
			c.Email, c.Subject = "bob@example.com", "user_bob"
		}, nil)
		if err := h.HandlePlacement(ctx, rec); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		if len(a) != 1 || a[0].GetReason() != delegationv1.Answer_REASON_OBJECT_MISMATCH || a[0].GetPlacementGeneration() != 1 {
			t.Fatalf("answers %v, want one refused with OBJECT_MISMATCH", a)
		}
		if n := len(w.backend.requests()); n != before {
			t.Fatal("the broker called the Backend with a first write of another person")
		}
	})

	t.Run("a root of the name for another first owner refuses the claim", func(t *testing.T) {
		w.createRoot("taken", "zed@example.com")
		h, sub := w.handlers(true)
		if err := h.HandlePlacement(ctx, w.claimRecord("taken", "ann@example.com", 1, nil)); err != nil {
			t.Fatal(err)
		}
		wantReports(t, sub, "taken", 1, consolev1.Placement_STATE_REFUSED, consolev1.Placement_REASON_NAME_RESERVED)
		if p, _, _ := h.Store.Get(ctx, "taken"); p.Live() {
			t.Fatal("a refused claim counts against the caps")
		}
	})

	t.Run("a root of the name for the same first owner counts as created", func(t *testing.T) {
		w.createRoot("mine", "ann@example.com")
		h, sub := w.handlers(true)
		if err := h.HandlePlacement(ctx, w.claimRecord("mine", "ann@example.com", 1, nil)); err != nil {
			t.Fatal(err)
		}
		wantReports(t, sub, "mine", 1, consolev1.Placement_STATE_PENDING_BROKER, consolev1.Placement_REASON_ROOT_NOT_READY)
	})

	t.Run("an older claim is refused as stale", func(t *testing.T) {
		h, sub := w.handlers(true)
		if err := h.HandlePlacement(ctx, w.claimRecord("counter", "ann@example.com", 3, nil)); err != nil {
			t.Fatal(err)
		}
		before := len(w.backend.requests())
		if err := h.HandlePlacement(ctx, w.claimRecord("counter", "ann@example.com", 2, nil)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		if len(a) != 1 || a[0].GetReason() != delegationv1.Answer_REASON_COUNTER_STALE || a[0].GetPlacementGeneration() != 2 {
			t.Fatalf("answers %v, want one refused with COUNTER_STALE", a)
		}
		if n := len(w.backend.requests()); n != before {
			t.Fatal("the broker called the Backend for a stale claim")
		}
	})

	t.Run("without constrained impersonation the broker creates the root as itself", func(t *testing.T) {
		w.grantBrokerCreate()
		h, sub := w.handlers(false)
		before := len(w.backend.requests())
		if err := h.HandlePlacement(ctx, w.claimRecord("fallback", "ann@example.com", 1, nil)); err != nil {
			t.Fatal(err)
		}
		if n := len(w.backend.requests()); n != before {
			t.Fatal("the broker called the Backend where the cluster has no constrained impersonation")
		}
		root := w.root("fallback")
		if got := root.GetAnnotations()[CreatedForAnnotation]; got != "ann@example.com" {
			t.Fatalf("the root records %q as the person it was created for", got)
		}
		wantReports(t, sub, "fallback", 1, consolev1.Placement_STATE_PENDING_BROKER, consolev1.Placement_REASON_ROOT_NOT_READY)
	})

	t.Run("owner changes apply in counter order", func(t *testing.T) {
		h, sub := w.handlers(true)
		apply := func(gen int64, owners ...string) {
			t.Helper()
			if err := h.HandleOwners(ctx, w.ownersRecord("checkout", gen, owners)); err != nil {
				t.Fatal(err)
			}
		}
		lastAnswer := func() *delegationv1.Answer {
			t.Helper()
			a := sub.answers(t)
			if len(a) == 0 {
				t.Fatal("no answer")
			}
			return a[len(a)-1]
		}

		apply(1, "carl@example.com", "ann@example.com")
		if owners, rev, _ := rootOwners(w.root("checkout")); rev != 1 || !slices.Equal(owners, []string{"ann@example.com", "carl@example.com"}) {
			t.Fatalf("the root holds %q at %d", owners, rev)
		}
		if a := lastAnswer(); a.GetState() != delegationv1.Answer_STATE_APPLIED || a.GetOwnersGeneration() != 1 {
			t.Fatalf("answer %v", a)
		}

		// The first owner stays first, so the root still names the person
		// it was created for first.
		apply(2, "ann@example.com", "bob@example.com", "aaron@example.com")
		if owners, rev, _ := rootOwners(w.root("checkout")); rev != 2 || !slices.Equal(owners, []string{"ann@example.com", "aaron@example.com", "bob@example.com"}) {
			t.Fatalf("the root holds %q at %d", owners, rev)
		}

		apply(1, "carl@example.com", "ann@example.com")
		if a := lastAnswer(); a.GetState() != delegationv1.Answer_STATE_REFUSED || a.GetReason() != delegationv1.Answer_REASON_COUNTER_STALE {
			t.Fatalf("an older owner change was answered %v", a)
		}
		if _, rev, _ := rootOwners(w.root("checkout")); rev != 2 {
			t.Fatalf("an older owner change set the revision to %d", rev)
		}

		apply(2, "ann@example.com", "bob@example.com", "aaron@example.com")
		if a := lastAnswer(); a.GetState() != delegationv1.Answer_STATE_APPLIED {
			t.Fatalf("a replayed owner change was answered %v", a)
		}

		// A forged owner change is dropped before the root is read.
		n := len(sub.answers(t))
		bad := w.ownersRecordSigned("checkout", 9, []string{"eve@example.com"}, newKey(t, "forged"))
		if err := h.HandleOwners(ctx, bad); err != nil {
			t.Fatal(err)
		}
		if a := sub.answers(t); len(a) != n+1 || a[n].GetReason() != delegationv1.Answer_REASON_BAD_SIGNATURE {
			t.Fatalf("a forged owner change was answered %v", a[n:])
		}
		if _, rev, _ := rootOwners(w.root("checkout")); rev != 2 {
			t.Fatal("a forged owner change changed the root")
		}

		// An owner change of a root the broker refused a claim of, or did
		// not make, changes nothing.
		if err := h.HandleOwners(ctx, w.ownersRecord("taken", 1, []string{"ann@example.com"})); err != nil {
			t.Fatal(err)
		}
		if owners, rev, _ := rootOwners(w.root("taken")); rev != 0 || !slices.Equal(owners, []string{"zed@example.com"}) {
			t.Fatalf("an owner change took the root of another: %q at %d", owners, rev)
		}

		// An owner change of a project with no root waits for the next
		// signing of it.
		if err := h.HandleOwners(ctx, w.ownersRecord("noroot", 1, []string{"ann@example.com"})); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("an owner change carries the editors and viewers", func(t *testing.T) {
		h, sub := w.handlers(true)
		if err := h.HandlePlacement(ctx, w.claimRecord("shared", "ann@example.com", 1, nil)); err != nil {
			t.Fatal(err)
		}
		apply := func(gen int64, m delegation.Members) *delegationv1.Answer {
			t.Helper()
			if err := h.HandleOwners(ctx, w.membersRecord("shared", gen, m, w.key)); err != nil {
				t.Fatal(err)
			}
			a := sub.answers(t)
			if len(a) == 0 {
				t.Fatal("no answer")
			}
			return a[len(a)-1]
		}
		check := func(rev int64, want delegation.Members) {
			t.Helper()
			got, gotRev, err := rootMembers(w.root("shared"))
			if err != nil || gotRev != rev || !slices.Equal(got.Owners, want.Owners) || !slices.Equal(got.Editors, want.Editors) || !slices.Equal(got.Viewers, want.Viewers) {
				t.Fatalf("the root holds %v at %d (%v), want %v at %d", got, gotRev, err, want, rev)
			}
		}

		one := delegation.Members{Owners: []string{"ann@example.com"}, Editors: []string{"bob@example.com", "carl@example.com"}, Viewers: []string{"dee@example.com"}}
		if a := apply(1, one); a.GetState() != delegationv1.Answer_STATE_APPLIED {
			t.Fatalf("answer %v", a)
		}
		check(1, one)

		// The same counter with another list is no replay.
		moved := one
		moved.Viewers = []string{"eve@example.com"}
		if a := apply(1, moved); a.GetReason() != delegationv1.Answer_REASON_COUNTER_STALE {
			t.Fatalf("other viewers at the counter held were answered %v", a)
		}
		check(1, one)

		// A person moves from one role to another, and an empty list
		// removes its field.
		two := delegation.Members{Owners: []string{"ann@example.com", "bob@example.com"}, Viewers: []string{"carl@example.com"}}
		if a := apply(2, two); a.GetState() != delegationv1.Answer_STATE_APPLIED {
			t.Fatalf("answer %v", a)
		}
		check(2, two)
		if spec, _, _ := unstructured.NestedMap(w.root("shared").Object, "spec"); spec[EditorsField] != nil {
			t.Fatalf("the root keeps editors %v", spec[EditorsField])
		}

		// An older change does not bring a removed editor back.
		if a := apply(1, one); a.GetReason() != delegationv1.Answer_REASON_COUNTER_STALE {
			t.Fatalf("an older change was answered %v", a)
		}
		check(2, two)
	})

	t.Run("a ready placement reports who has no account yet", func(t *testing.T) {
		h, sub := w.handlers(true)
		ready := map[string]any{"type": "Ready", "status": "True"}
		status := func(pending ...any) {
			t.Helper()
			w.setRootStatus("shared", "ACTIVE", ready)
			u := w.root("shared")
			u.Object["status"].(map[string]any)[PendingMembersField] = pending
			if _, err := w.adminDyn.Resource(RootResourceVersion).UpdateStatus(ctx, u, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			h.rootChanged(ctx, w.root("shared"))
		}
		status("carl@example.com", "bob@example.com")
		r := wantReports(t, sub, "shared", 1, consolev1.Placement_STATE_READY, consolev1.Placement_REASON_UNSPECIFIED)
		if got := r.GetPendingMembers(); !slices.Equal(got, []string{"bob@example.com", "carl@example.com"}) {
			t.Fatalf("pending members %q", got)
		}
		n := len(sub.reports(t))
		status("bob@example.com", "carl@example.com")
		if got := len(sub.reports(t)); got != n {
			t.Fatalf("the same people were reported again: %d reports, had %d", got, n)
		}
		status()
		r = wantReports(t, sub, "shared", 1, consolev1.Placement_STATE_READY, consolev1.Placement_REASON_UNSPECIFIED)
		if got := r.GetPendingMembers(); len(got) != 0 || len(sub.reports(t)) != n+1 {
			t.Fatalf("pending members %q after everyone has an account", got)
		}
	})

	t.Run("a root definition with no editors refuses a change that lists some", func(t *testing.T) {
		h, sub := w.handlers(true)
		w.setRootSchema(ownersOnlySchema())
		defer w.setRootSchema(openSchema())
		last := func(gen int64, m delegation.Members) *delegationv1.Answer {
			t.Helper()
			if err := h.HandleOwners(ctx, w.membersRecord("shared", gen, m, w.key)); err != nil {
				t.Fatal(err)
			}
			a := sub.answers(t)
			return a[len(a)-1]
		}
		eventually(t, "the older definition is served", func() bool {
			u := w.root("shared")
			_ = unstructured.SetNestedStringSlice(u.Object, []string{"x@example.com"}, "spec", EditorsField)
			_, err := w.adminDyn.Resource(RootResourceVersion).Update(ctx, u, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}, FieldValidation: metav1.FieldValidationStrict})
			return err != nil
		})
		a := last(3, delegation.Members{Owners: []string{"ann@example.com"}, Editors: []string{"bob@example.com"}})
		if a.GetState() != delegationv1.Answer_STATE_REFUSED || a.GetReason() != delegationv1.Answer_REASON_ADMISSION_REFUSED {
			t.Fatalf("answer %v", a)
		}
		if _, rev, _ := rootMembers(w.root("shared")); rev != 2 {
			t.Fatalf("the refused change set the revision to %d", rev)
		}
		// Owners alone still apply there.
		if a := last(4, delegation.Members{Owners: []string{"ann@example.com"}}); a.GetState() != delegationv1.Answer_STATE_APPLIED {
			t.Fatalf("answer %v", a)
		}
	})

	t.Run("an owner change carries the name and description", func(t *testing.T) {
		h, sub := w.handlers(true)
		ann := delegation.Members{Owners: []string{"ann@example.com"}}
		both := delegation.Members{Owners: []string{"ann@example.com"}, Viewers: []string{"bob@example.com"}}
		apply := func(gen int64, m delegation.Members, name, desc string) {
			t.Helper()
			if err := h.HandleOwners(ctx, w.detailsRecord("shared", gen, m, name, desc, w.key)); err != nil {
				t.Fatal(err)
			}
			a := sub.answers(t)
			if a[len(a)-1].GetState() != delegationv1.Answer_STATE_APPLIED {
				t.Fatalf("answer %v", a[len(a)-1])
			}
		}
		check := func(rev int64, name, desc string) {
			t.Helper()
			u := w.root("shared")
			_, gotRev, _ := rootMembers(u)
			gotName, gotDesc, err := rootDetails(u)
			if err != nil || gotRev != rev || gotName != name || gotDesc != desc {
				t.Fatalf("the root holds %q and %q at %d (%v), want %q and %q at %d", gotName, gotDesc, gotRev, err, name, desc, rev)
			}
		}
		served := func(want bool) {
			t.Helper()
			eventually(t, "the root definition is served", func() bool {
				u := w.root("shared")
				_ = unstructured.SetNestedField(u.Object, "x", "spec", DescriptionField)
				_, err := w.adminDyn.Resource(RootResourceVersion).Update(ctx, u, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}, FieldValidation: metav1.FieldValidationStrict})
				return (err == nil) == want
			})
		}
		served(true)
		apply(10, ann, "Shared Things", "Line one.\nLine two.")
		check(10, "Shared Things", "Line one.\nLine two.")

		// An empty one removes its field.
		apply(11, ann, "Shared Things", "")
		check(11, "Shared Things", "")

		// A record of the counter held that carries neither changes neither.
		apply(11, ann, "", "")
		check(11, "Shared Things", "")

		// A definition with no such fields holds back no member, and the
		// next signing after the distribution's update fills them in.
		schema := ownersOnlySchema()
		schema.OpenAPIV3Schema.Properties["spec"].Properties[ViewersField] = schema.OpenAPIV3Schema.Properties["spec"].Properties[OwnersField]
		w.setRootSchema(schema)
		served(false)
		apply(12, both, "Shared", "For all.")
		if m, rev, _ := rootMembers(w.root("shared")); rev != 12 || !slices.Equal(m.Viewers, both.Viewers) {
			t.Fatalf("the root holds %v at %d", m, rev)
		}
		apply(12, both, "Shared", "For all.")
		w.setRootSchema(openSchema())
		served(true)
		apply(12, both, "Shared", "For all.")
		check(12, "Shared", "For all.")
	})

	t.Run("an owner change carries what the owners enabled", w.testRootChoices)
	t.Run("a project claimed in git holds what its owners enabled", w.testGitChoices)
	t.Run("an owner change carries the hosts the owners approved", w.testRootHosts)
	t.Run("a project claimed in git holds the hosts its owners approved", w.testGitHosts)
	t.Run("an owner change carries the limits the owners raised", w.testRootLimits)
	t.Run("an owner change carries the shares of the model budget", w.testRootShares)
	t.Run("a project claimed in git holds the shares its owners set", w.testGitShares)
	t.Run("an owner change carries the paths the owners opened", w.testRootPaths)
	t.Run("a project claimed in git holds the paths its owners opened", w.testGitPaths)
	t.Run("an owner change carries the callers the owners let in", w.testRootAccess)
	t.Run("a project claimed in git holds the callers its owners let in", w.testGitAccess)
	t.Run("an owner change carries what is stopped", w.testRootStops)
	t.Run("a project claimed in git holds what is stopped", w.testGitStops)

	t.Run("a release that does not verify is dropped", func(t *testing.T) {
		h, sub := w.handlers(true)
		b, err := protojson.Marshal(&consolev1.PlacementRecord{Record: &consolev1.PlacementRecord_Release{Release: &consolev1.ReleaseRecord{Record: "x"}}})
		if err != nil {
			t.Fatal(err)
		}
		if err := h.HandlePlacement(ctx, Record{Key: PlacementPrefix + "checkout", Value: b}); err != nil {
			t.Fatal(err)
		}
		if spec, _, _ := unstructured.NestedMap(w.root("checkout").Object, "spec"); spec[ReleasedAtField] != nil {
			t.Fatal("a release that does not verify stamped the root")
		}
		if n := len(sub.reports(t)); n != 0 {
			t.Fatalf("%d reports of a release that does not verify", n)
		}
	})
}

// newWorld starts the API server and makes the world.
func newWorld(t *testing.T) *world {
	t.Helper()
	env := &envtest.Environment{CRDInstallOptions: envtest.CRDInstallOptions{CRDs: []*apiextensionsv1.CustomResourceDefinition{rootCRD(), policyCRD(), agentCRD(), widgetCRD()}}}
	admin, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	broker, err := env.AddUser(envtest.User{Name: brokerUser}, nil)
	if err != nil {
		t.Fatal(err)
	}

	w := &world{t: t, admin: admin}
	w.adminDyn = dynamic.NewForConfigOrDie(admin)
	w.adminCS = kubernetes.NewForConfigOrDie(admin)
	w.dyn = dynamic.NewForConfigOrDie(broker.Config())
	w.cs = kubernetes.NewForConfigOrDie(broker.Config())
	w.setup()

	w.key = newKey(t, "console-1")
	w.keys = &jose.JSONWebKeySet{Keys: []jose.JSONWebKey{w.key.Public()}}
	w.backend = &fakeBackend{t: t, admin: admin}
	srv := httptest.NewTLSServer(w.backend)
	t.Cleanup(srv.Close)
	w.client, err = delegated.New(delegated.Config{
		Issuer:   testIssuer,
		Audience: testAudience,
		Keys:     w.keys,
		Backends: delegated.Backends{Writes: srv.URL, FirstWrite: srv.URL},
		Kinds: []delegated.Kind{
			{Group: RootGroup, Version: RootVersion, Kind: RootKind, Resource: RootResource},
			{Group: widgets.Group, Version: widgets.Version, Kind: widgetKind, Resource: widgets.Resource, Namespaced: true},
		},
		HTTP: srv.Client(),
		RootOwners: func(ctx context.Context, name string) ([]string, error) {
			u, err := w.dyn.Resource(RootResourceVersion).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return nil, err
			}
			owners, _, err := rootOwners(u)
			return owners, err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// setup makes the broker's namespace and ConfigMap, its rights as the
// distro renders them, the claimers' right to create a root, and an
// admission policy that holds who creates and changes a root, as the
// distro's project-root-writers does in brief.
func (w *world) setup() {
	t, ctx := w.t, w.t.Context()
	must := func(_ any, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: brokerNS}}, metav1.CreateOptions{}))
	must(w.adminCS.CoreV1().ConfigMaps(brokerNS).Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: PlacementsConfigMap}}, metav1.CreateOptions{}))

	rbac := w.adminCS.RbacV1()
	role := func(name string, rules ...rbacv1.PolicyRule) {
		must(rbac.Roles(brokerNS).Create(ctx, &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: rules}, metav1.CreateOptions{}))
		must(rbac.RoleBindings(brokerNS).Create(ctx, &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
			Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser}},
		}, metav1.CreateOptions{}))
	}
	role("holos-broker",
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{PlacementsConfigMap}, Verbs: []string{"get", "patch"}},
		rbacv1.PolicyRule{APIGroups: []string{RootGroup}, Resources: []string{"claimpolicies"}, Verbs: []string{"get", "list", "watch"}},
	)
	w.clusterRole("project-root-broker-owners", rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser},
		rbacv1.PolicyRule{APIGroups: []string{RootGroup}, Resources: []string{RootResource}, Verbs: []string{"get", "list", "watch", "patch", "delete"}})
	w.clusterRole("project-root-claimer", rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "Group", Name: delegation.ClaimersGroup},
		rbacv1.PolicyRule{APIGroups: []string{RootGroup}, Resources: []string{RootResource}, Verbs: []string{"create"}})

	owners := "object.spec.?owners.orValue([])"
	must(w.adminCS.AdmissionregistrationV1().ValidatingAdmissionPolicies().Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "project-root-writers"},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: ptr(admissionregistrationv1.Fail),
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create, admissionregistrationv1.Update},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{RootGroup}, APIVersions: []string{"*"}, Resources: []string{RootResource, RootResource + "/status"}},
				},
			}}},
			MatchConditions: []admissionregistrationv1.MatchCondition{{Name: "not-admin", Expression: "!('system:masters' in request.userInfo.?groups.orValue([]))"}},
			Validations: []admissionregistrationv1.Validation{
				{Expression: fmt.Sprintf("request.operation != 'CREATE' || ('%s' in request.userInfo.?groups.orValue([]) && size(%s) > 0 && %s[0] == request.userInfo.username) || (request.userInfo.username == '%s' && size(%s) > 0 && object.metadata.?annotations[?'%s'].orValue('') == %s[0])",
					delegation.ClaimersGroup, owners, owners, brokerUser, owners, CreatedForAnnotation, owners)},
				{Expression: fmt.Sprintf("request.operation != 'UPDATE' || request.?subResource.orValue('') == 'status' || request.userInfo.username == '%s'", brokerUser)},
				{Expression: "request.operation != 'UPDATE' || object.spec.?ownersRevision.orValue(0) >= oldObject.spec.?ownersRevision.orValue(0)"},
			},
		},
	}, metav1.CreateOptions{}))
	must(w.adminCS.AdmissionregistrationV1().ValidatingAdmissionPolicyBindings().Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "project-root-writers"},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        "project-root-writers",
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}, metav1.CreateOptions{}))
	// The policy takes a moment to load; a create by the broker as itself,
	// without the annotation, is refused once it has.
	eventually(t, "the admission policy loaded", func() bool {
		u := rootObject("probe", "ann@example.com")
		_, err := w.dyn.Resource(RootResourceVersion).Create(ctx, u, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
		return err != nil
	})
}

func (w *world) clusterRole(name string, subject rbacv1.Subject, rules ...rbacv1.PolicyRule) {
	t, ctx := w.t, w.t.Context()
	rbac := w.adminCS.RbacV1()
	if _, err := rbac.ClusterRoles().Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: rules}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := rbac.ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: name},
		Subjects:   []rbacv1.Subject{subject},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

// grantBrokerCreate gives the broker create on roots, as the distro does
// where the cluster has no constrained impersonation.
func (w *world) grantBrokerCreate() {
	w.clusterRole("project-root-broker-create", rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser},
		rbacv1.PolicyRule{APIGroups: []string{RootGroup}, Resources: []string{RootResource}, Verbs: []string{"create"}})
	// RBAC takes effect at once, but give the authorizer's cache a moment.
	eventually(w.t, "the broker may create a root", func() bool {
		u := rootObject("probe", "ann@example.com")
		u.SetAnnotations(map[string]string{CreatedForAnnotation: "ann@example.com"})
		_, err := w.dyn.Resource(RootResourceVersion).Create(w.t.Context(), u, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}})
		return err == nil
	})
}

// setPolicy applies the cluster's ClaimPolicy with spec.
func (w *world) setPolicy(spec map[string]any) {
	w.t.Helper()
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": RootGroup + "/v1alpha1", "kind": "ClaimPolicy",
		"metadata": map[string]any{"name": ClaimPolicyName, "namespace": brokerNS},
		"spec":     spec,
	}}
	b, _ := json.Marshal(u.Object)
	_, err := w.adminDyn.Resource(ClaimPolicyResource).Namespace(brokerNS).Patch(w.t.Context(), ClaimPolicyName, "application/apply-patch+yaml", b, metav1.PatchOptions{FieldManager: "test", Force: ptr(true)})
	if err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) root(name string) *unstructured.Unstructured {
	w.t.Helper()
	u, err := w.adminDyn.Resource(RootResourceVersion).Get(w.t.Context(), name, metav1.GetOptions{})
	if err != nil {
		w.t.Fatal(err)
	}
	return u
}

func (w *world) rootExists(name string) bool {
	_, err := w.adminDyn.Resource(RootResourceVersion).Get(w.t.Context(), name, metav1.GetOptions{})
	return err == nil
}

// createRoot creates a root as a cluster admin.
func (w *world) createRoot(name, owner string) {
	w.t.Helper()
	if _, err := w.adminDyn.Resource(RootResourceVersion).Create(w.t.Context(), rootObject(name, owner), metav1.CreateOptions{}); err != nil {
		w.t.Fatal(err)
	}
}

// setRootStatus writes the status KRO would.
func (w *world) setRootStatus(name, state string, cond map[string]any) {
	w.t.Helper()
	u := w.root(name)
	u.Object["status"] = map[string]any{"state": state, "conditions": []any{cond}}
	if _, err := w.adminDyn.Resource(RootResourceVersion).UpdateStatus(w.t.Context(), u, metav1.UpdateOptions{}); err != nil {
		w.t.Fatal(err)
	}
}

// claimRecord is the placement record of a claim of project by email, as
// the console writes it, with mutate, if not nil, changing the claim
// record and choosing its key.
func (w *world) claimRecord(project, email string, gen int64, mutate func(*delegation.Claims) jose.JSONWebKey) Record {
	return w.claimRecordWith(project, email, gen, mutate, nil, nil)
}

func (w *world) claimRecordWith(project, email string, gen int64, mutate func(*delegation.Claims) jose.JSONWebKey, mutateFW func(*delegation.Claims), mutateInstance func(*unstructured.Unstructured)) Record {
	t := w.t
	t.Helper()
	subject := "user_" + strings.Split(email, "@")[0]
	c := delegation.Claims{
		Issuer: testIssuer, Audience: testAudience, Subject: subject, Email: email, EmailVerified: true,
		Purpose:             delegation.PurposeClaim,
		ObjectRef:           delegation.ObjectRef{Project: project, Placement: testPlacement},
		PlacementGeneration: gen,
	}
	c.SetRequestID(newRequestID(t))
	c.SetIssueTime(time.Now())
	key := w.key
	if mutate != nil {
		key = mutate(&c)
	}
	fw := delegation.Claims{
		Issuer: testIssuer, Audience: testAudience, Subject: subject, Email: email, EmailVerified: true,
		Groups:    []string{delegation.ClaimersGroup},
		Purpose:   delegation.PurposeFirstWrite,
		ObjectRef: delegation.ObjectRef{Project: project, Placement: testPlacement, APIGroup: RootGroup, Kind: RootKind, Name: project},
	}
	fw.SetRequestID(newRequestID(t))
	fw.SetIssueTime(time.Now())
	if mutateFW != nil {
		mutateFW(&fw)
	}
	instance := rootObject(project, email)
	instance.SetNamespace(project)
	if mutateInstance != nil {
		mutateInstance(instance)
	}
	st, err := structpb.NewStruct(instance.Object)
	if err != nil {
		t.Fatal(err)
	}
	b, err := protojson.Marshal(&consolev1.PlacementRecord{Record: &consolev1.PlacementRecord_Claim{Claim: &consolev1.ClaimRecord{
		Record:     sign(t, c, key),
		FirstWrite: &delegationv1.Envelope{Record: sign(t, fw, w.key), Instance: st},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return Record{Key: PlacementPrefix + project, Value: b, Revision: 1}
}

func (w *world) ownersRecord(project string, gen int64, owners []string) Record {
	return w.ownersRecordSigned(project, gen, owners, w.key)
}

func (w *world) ownersRecordSigned(project string, gen int64, owners []string, key jose.JSONWebKey) Record {
	w.t.Helper()
	return w.membersRecord(project, gen, delegation.Members{Owners: owners}, key)
}

// membersRecord is the owner change of project with the lists of m.
func (w *world) membersRecord(project string, gen int64, m delegation.Members, key jose.JSONWebKey) Record {
	w.t.Helper()
	return w.detailsRecord(project, gen, m, "", "", key)
}

// detailsRecord is a membersRecord with the project's name and description.
func (w *world) detailsRecord(project string, gen int64, m delegation.Members, name, desc string, key jose.JSONWebKey) Record {
	return w.ownerChange(delegation.Claims{
		ObjectRef:        delegation.ObjectRef{Project: project},
		Owners:           m.Owners,
		Editors:          m.Editors,
		Viewers:          m.Viewers,
		OwnersGeneration: gen,
		DisplayName:      name,
		Description:      desc,
	}, key)
}

// ownerChange is the owner change of c, whose lists it sorts.
func (w *world) ownerChange(c delegation.Claims, key jose.JSONWebKey) Record {
	t := w.t
	t.Helper()
	c.Issuer, c.Audience, c.Purpose, c.Placement = testIssuer, testAudience, delegation.PurposeOwnerChange, testPlacement
	c.Owners, c.Editors, c.Viewers = delegation.SortOwners(c.Owners), delegation.SortOwners(c.Editors), delegation.SortOwners(c.Viewers)
	c.SetRequestID(newRequestID(t))
	c.SetIssueTime(time.Now())
	b, err := protojson.Marshal(&delegationv1.Envelope{Record: sign(t, c, key)})
	if err != nil {
		t.Fatal(err)
	}
	return Record{Key: OwnersPrefix + c.Project, Value: b, Revision: 1}
}

// firstWriteOf returns the first-write record a claim's placement record
// carries.
func firstWriteOf(t *testing.T, r Record) string {
	t.Helper()
	var rec consolev1.PlacementRecord
	if err := protojson.Unmarshal(r.Value, &rec); err != nil {
		t.Fatal(err)
	}
	return rec.GetClaim().GetFirstWrite().GetRecord()
}

// wantReports checks that the last report is of the project's placement
// at gen, in state for reason, and returns it.
func wantReports(t *testing.T, sub *lockedSubmitter, project string, gen int64, state consolev1.Placement_State, reason consolev1.Placement_Reason) *consolev1.PlacementReport {
	t.Helper()
	r := sub.reports(t)
	if len(r) == 0 {
		t.Fatalf("no report of project %s", project)
	}
	last := r[len(r)-1]
	if last.GetPlacement() != "projects/"+project+"/placements/"+testPlacement || last.GetPlacementGeneration() != gen ||
		last.GetState() != state || last.GetReason() != reason {
		t.Fatalf("report %v, want %s at %d %v %v", last, project, gen, state, reason)
	}
	return last
}

func rootObject(name, owner string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": RootGroup + "/" + RootVersion, "kind": RootKind,
		"metadata": map[string]any{"name": name},
		"spec":     map[string]any{"owners": []any{owner}},
	}}
}

func rootCRD() *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: RootResource + "." + RootGroup},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: RootGroup,
			Scope: apiextensionsv1.ClusterScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Kind: RootKind, ListKind: RootKind + "List", Plural: RootResource, Singular: "projectroot"},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name: RootVersion, Served: true, Storage: true,
				Subresources: &apiextensionsv1.CustomResourceSubresources{Status: &apiextensionsv1.CustomResourceSubresourceStatus{}},
				Schema:       openSchema(),
			}},
		},
	}
}

func policyCRD() *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "claimpolicies." + RootGroup},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: RootGroup,
			Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Kind: "ClaimPolicy", ListKind: "ClaimPolicyList", Plural: "claimpolicies", Singular: "claimpolicy"},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name: "v1alpha1", Served: true, Storage: true, Schema: openSchema(),
			}},
		},
	}
}

func openSchema() *apiextensionsv1.CustomResourceValidation {
	open := apiextensionsv1.JSONSchemaProps{Type: "object", XPreserveUnknownFields: ptr(true)}
	return &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
		Type:       "object",
		Properties: map[string]apiextensionsv1.JSONSchemaProps{"spec": open, "status": open},
	}}
}

// ownersOnlySchema is the root's schema from before the editors and
// viewers.
func ownersOnlySchema() *apiextensionsv1.CustomResourceValidation {
	str := apiextensionsv1.JSONSchemaProps{Type: "string"}
	return &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
		Type: "object",
		Properties: map[string]apiextensionsv1.JSONSchemaProps{
			"spec": {Type: "object", Properties: map[string]apiextensionsv1.JSONSchemaProps{
				OwnersField:         {Type: "array", Items: &apiextensionsv1.JSONSchemaPropsOrArray{Schema: &str}},
				OwnersRevisionField: {Type: "integer"},
				ReleasedAtField:     str,
				ReleasedByField:     str,
				DeleteAtField:       str,
			}},
			"status": {Type: "object", XPreserveUnknownFields: ptr(true)},
		},
	}}
}

// setRootSchema changes the schema the API server serves roots by.
func (w *world) setRootSchema(s *apiextensionsv1.CustomResourceValidation) {
	w.t.Helper()
	crd := rootCRD()
	crd.Spec.Versions[0].Schema = s
	b, err := json.Marshal(map[string]any{"spec": map[string]any{"versions": crd.Spec.Versions}})
	if err != nil {
		w.t.Fatal(err)
	}
	crds := schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
	if _, err := w.adminDyn.Resource(crds).Patch(w.t.Context(), crd.Name, types.MergePatchType, b, metav1.PatchOptions{}); err != nil {
		w.t.Fatal(err)
	}
}

func newKey(t *testing.T, kid string) jose.JSONWebKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return jose.JSONWebKey{Key: k, KeyID: kid, Algorithm: string(jose.ES256), Use: "sig"}
}

func sign(t *testing.T, c delegation.Claims, key jose.JSONWebKey) string {
	t.Helper()
	s, err := delegation.Sign(c, key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func newRequestID(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// unverifiedClaims reads a record's claims without verifying it, as the
// fake Backend does after the client verified it.
func unverifiedClaims(t *testing.T, record string) delegation.Claims {
	parts := strings.Split(record, ".")
	if len(parts) != 3 {
		t.Errorf("the Backend got a record that is not a JWT")
		return delegation.Claims{}
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Error(err)
	}
	var c delegation.Claims
	if err := json.Unmarshal(b, &c); err != nil {
		t.Error(err)
	}
	return c
}

func ptr[T any](v T) *T { return &v }
