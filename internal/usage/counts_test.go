// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package usage

import (
	"context"
	"errors"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	fakediscovery "k8s.io/client-go/discovery/fake"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
)

// TestCount counts a table of Stack states.
func TestCount(t *testing.T) {
	cases := []struct {
		name     string
		state    string
		deleting bool
		want     Counts
	}{
		{name: "Creating is progressing", state: StateCreating, want: Counts{Progressing: 1}},
		{name: "Updating is progressing", state: StateUpdating, want: Counts{Progressing: 1}},
		{name: "no state is progressing", state: "", want: Counts{Progressing: 1}},
		{name: "an unknown state is progressing", state: "Hibernating", want: Counts{Progressing: 1}},
		{name: "Ready is ready", state: StateReady, want: Counts{Ready: 1}},
		{name: "Sleeping is sleeping", state: StateSleeping, want: Counts{Sleeping: 1}},
		{name: "Failed is failed", state: StateFailed, want: Counts{Failed: 1}},
		{name: "Deleting is not counted", state: StateDeleting, want: Counts{}},
		{name: "a Stack being deleted is not counted", state: StateReady, deleting: true, want: Counts{}},
	}
	all := []*unstructured.Unstructured{}
	var want Counts
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := stack("s"+string(rune('a'+i)), c.state, c.deleting)
			got := Count([]*unstructured.Unstructured{s})
			if got != c.want {
				t.Errorf("Count = %+v, want %+v", got, c.want)
			}
			all = append(all, s)
			want.Ready += c.want.Ready
			want.Progressing += c.want.Progressing
			want.Sleeping += c.want.Sleeping
			want.Failed += c.want.Failed
		})
	}
	got := Count(all)
	if got != want {
		t.Errorf("Count of all = %+v, want %+v", got, want)
	}
	if got.Active() != 7 {
		t.Errorf("Active = %d, want 7: four progressing, one each ready, sleeping and failed", got.Active())
	}
}

func stack(name, state string, deleting bool) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "api.holos.run/v1alpha1",
		"kind":       "Stack",
		"metadata":   map[string]any{"name": name, "namespace": "ns"},
	}}
	if state != "" {
		_ = unstructured.SetNestedField(u.Object, state, "status", "state")
	}
	if deleting {
		now := metav1.Now()
		u.SetDeletionTimestamp(&now)
		u.SetFinalizers([]string{"api.holos.run/stack"})
	}
	return u
}

// TestStacks counts the namespace's Stacks through the informer, and says
// they are unavailable on a cluster that serves no Stack kind.
func TestStacks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme,
		map[schema.GroupVersionResource]string{StackResource: "StackList"},
		stack("ready", StateReady, false), stack("sleeping", StateSleeping, false),
		stack("new", "", false), stack("gone", StateDeleting, false))
	disc := &fakediscovery.FakeDiscovery{Fake: &clienttesting.Fake{}}
	s := &Stacks{Dynamic: dyn, Discovery: disc, Namespace: "ns", SyncTimeout: 5 * time.Second}

	// No Stack kind.
	c, err := s.Count(ctx)
	if !IsUnavailable(err) {
		t.Fatalf("Count with no Stack kind: err = %v, want an UnavailableError", err)
	}
	if c != (Counts{}) {
		t.Errorf("Count with no Stack kind = %+v, want zeros", c)
	}

	// The kind is served.
	disc.Resources = []*metav1.APIResourceList{{
		GroupVersion: StackResource.GroupVersion().String(),
		APIResources: []metav1.APIResource{{Name: "stacks", Namespaced: true, Kind: "Stack"}},
	}}
	c, err = s.Count(ctx)
	if err != nil {
		t.Fatalf("Count: %v", err)
	}
	if want := (Counts{Ready: 1, Sleeping: 1, Progressing: 1}); c != want {
		t.Errorf("Count = %+v, want %+v", c, want)
	}

	// A new Stack reaches the informer.
	if _, err := dyn.Resource(StackResource).Namespace("ns").Create(ctx, stack("failed", StateFailed, false), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err = s.Count(ctx)
		if err == nil && c.Failed == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Count after a new failed Stack = %+v, %v", c, err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Discovery fails for a while: the informer's cache counts.
	var discErr error
	disc.PrependReactor("get", "resource", func(clienttesting.Action) (bool, runtime.Object, error) {
		return discErr != nil, nil, discErr
	})
	discErr = errors.New("connection refused")
	if c, err = s.Count(ctx); err != nil || c.Failed != 1 || c.Active() != 4 {
		t.Errorf("Count while discovery fails = %+v, %v; want the cache's 4", c, err)
	}
	discErr = nil

	// The kind goes away.
	disc.Resources = nil
	if _, err := s.Count(ctx); !IsUnavailable(err) {
		t.Fatalf("Count after the kind went away: err = %v, want an UnavailableError", err)
	}

	// Discovery fails with no informer: the counts are not known, which
	// is not the same as no Stacks.
	discErr = errors.New("connection refused")
	if c, err := s.Count(ctx); err == nil || IsUnavailable(err) || c != (Counts{}) {
		t.Errorf("Count while discovery fails with no informer = %+v, %v; want a plain error", c, err)
	}
}

// TestStacksNotSynced: a first list that does not finish is not known
// counts, unless the agent may not list Stacks, which reports zeros.
func TestStacksNotSynced(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	served := []*metav1.APIResourceList{{
		GroupVersion: StackResource.GroupVersion().String(),
		APIResources: []metav1.APIResource{{Name: "stacks", Namespaced: true, Kind: "Stack"}},
	}}
	for _, c := range []struct {
		name        string
		err         error
		unavailable bool
	}{
		{name: "forbidden", err: apierrors.NewForbidden(StackResource.GroupResource(), "", errors.New("RBAC")), unavailable: true},
		{name: "server error", err: apierrors.NewInternalError(errors.New("etcd")), unavailable: false},
	} {
		t.Run(c.name, func(t *testing.T) {
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
				map[schema.GroupVersionResource]string{StackResource: "StackList"})
			dyn.PrependReactor("list", "stacks", func(clienttesting.Action) (bool, runtime.Object, error) {
				return true, nil, c.err
			})
			disc := &fakediscovery.FakeDiscovery{Fake: &clienttesting.Fake{}}
			disc.Resources = served
			s := &Stacks{Dynamic: dyn, Discovery: disc, Namespace: "ns", SyncTimeout: 2 * time.Second}
			defer s.Stop()
			_, err := s.Count(ctx)
			if err == nil {
				t.Fatal("Count with a failing list returned no error")
			}
			if IsUnavailable(err) != c.unavailable {
				t.Errorf("Count: err = %v, unavailable %v, want %v", err, IsUnavailable(err), c.unavailable)
			}
		})
	}
}
