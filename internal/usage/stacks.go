// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package usage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
)

// StackResource is the Holos API's Stack kind.
var StackResource = schema.GroupVersionResource{Group: "api.holos.run", Version: "v1alpha1", Resource: "stacks"}

// DefaultSyncTimeout is how long Stacks waits for its informer's first
// list before it says the Stacks are unavailable.
const DefaultSyncTimeout = 30 * time.Second

// UnavailableError says the agent cannot count the namespace's Stacks
// and the namespace has none to report: the cluster serves no Stack kind,
// or the agent may not list Stacks. The agent reports zeros.
type UnavailableError struct{ Err error }

func (e *UnavailableError) Error() string { return e.Err.Error() }
func (e *UnavailableError) Unwrap() error { return e.Err }

// Stacks counts the Stacks of one namespace through an informer, which it
// starts the first time the cluster serves the Stack kind. A cluster that
// does not serve it has no previews, and Count says so with an
// *UnavailableError. The informer stops when the kind goes away and starts
// again when it comes back.
//
// Any other failure, such as a discovery request that fails or a first
// list that has not finished, is an error of another kind: the counts are
// not known, and the agent skips the report rather than send zeros. Once
// the informer has listed, its cache counts through a failed discovery.
type Stacks struct {
	Dynamic   dynamic.Interface
	Discovery discovery.DiscoveryInterface
	Namespace string
	// SyncTimeout bounds the wait for the informer's first list.
	// DefaultSyncTimeout if zero.
	SyncTimeout time.Duration

	mu       sync.Mutex
	informer cache.SharedIndexInformer
	stop     context.CancelFunc
	watchErr error
}

// Count returns the counts of the namespace's Stacks. The informer runs
// until ctx ends. It returns zero counts and an *UnavailableError when the
// namespace has no Stacks to count, and another error when the counts are
// not known.
func (s *Stacks) Count(ctx context.Context) (Counts, error) {
	served, err := s.served()
	switch {
	case err == nil && !served:
		s.Stop()
		return Counts{}, &UnavailableError{Err: fmt.Errorf("the cluster serves no Stack kind, %s: the Holos API is not installed", StackResource.GroupVersion())}
	case err != nil:
		// Discovery failed: count from the cache if the informer listed.
		s.mu.Lock()
		inf := s.informer
		s.mu.Unlock()
		if inf == nil || !inf.HasSynced() {
			return Counts{}, err
		}
		return s.count(inf), nil
	}
	inf := s.start(ctx)
	timeout := s.SyncTimeout
	if timeout <= 0 {
		timeout = DefaultSyncTimeout
	}
	sctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if !cache.WaitForCacheSync(sctx.Done(), inf.HasSynced) {
		s.mu.Lock()
		werr := s.watchErr
		s.mu.Unlock()
		// The agent may not list Stacks: it never will until someone
		// grants it, so it reports zeros meanwhile rather than go quiet.
		if apierrors.IsForbidden(werr) {
			return Counts{}, &UnavailableError{Err: fmt.Errorf("list Stacks in %s: %w", s.Namespace, werr)}
		}
		if werr == nil {
			werr = fmt.Errorf("the first list did not finish within %s", timeout)
		}
		return Counts{}, fmt.Errorf("list Stacks in %s: %w", s.Namespace, werr)
	}
	return s.count(inf), nil
}

func (s *Stacks) count(inf cache.SharedIndexInformer) Counts {
	var stacks []*unstructured.Unstructured
	for _, o := range inf.GetStore().List() {
		if u, ok := o.(*unstructured.Unstructured); ok {
			stacks = append(stacks, u)
		}
	}
	return Count(stacks)
}

// served reports whether the cluster serves the Stack kind. It returns an
// error when discovery fails for any reason but the group version being
// absent.
func (s *Stacks) served() (bool, error) {
	gv := StackResource.GroupVersion().String()
	list, err := s.Discovery.ServerResourcesForGroupVersion(gv)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("discover %s: %w", gv, err)
	}
	for _, r := range list.APIResources {
		if r.Name == StackResource.Resource {
			return true, nil
		}
	}
	return false, nil
}

// start returns the informer, which it starts if it does not run.
func (s *Stacks) start(ctx context.Context) cache.SharedIndexInformer {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.informer != nil {
		return s.informer
	}
	inf := dynamicinformer.NewFilteredDynamicInformer(s.Dynamic, StackResource, s.Namespace, 0, cache.Indexers{}, nil).Informer()
	_ = inf.SetWatchErrorHandler(func(_ *cache.Reflector, err error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.watchErr = err
	})
	ictx, cancel := context.WithCancel(ctx)
	s.informer, s.stop, s.watchErr = inf, cancel, nil
	go inf.Run(ictx.Done())
	return inf
}

// Stop stops the informer, if it runs.
func (s *Stacks) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stop != nil {
		s.stop()
	}
	s.informer, s.stop, s.watchErr = nil, nil, nil
}

// IsUnavailable reports whether err says the Stacks cannot be counted.
func IsUnavailable(err error) bool {
	_, ok := errors.AsType[*UnavailableError](err)
	return ok
}
