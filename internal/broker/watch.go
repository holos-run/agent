// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// resync is how often the informers hand every object to the handlers
// again, so a report that failed to send is sent again.
const resync = 10 * time.Minute

// Run watches the project roots and the claim policy until ctx ends. It
// reports a placement whenever the state of its root changes, or who of its
// people has no account yet, and the claim policy whenever it changes; both at its start, too, since the
// watch begins by reading every object. Beside them it holds the
// projects it released.
func (h *Handlers) Run(ctx context.Context) {
	roots := dynamicinformer.NewDynamicSharedInformerFactory(h.Dynamic, resync)
	rootInformer := roots.ForResource(RootResourceVersion).Informer()
	onRoot := func(obj any) {
		if u, ok := obj.(*unstructured.Unstructured); ok {
			h.rootChanged(ctx, u)
		}
	}
	if _, err := rootInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    onRoot,
		UpdateFunc: func(_, obj any) { onRoot(obj) },
	}); err != nil {
		h.Log.Errorf("Not watching the project roots: %v", err)
		return
	}

	policies := dynamicinformer.NewFilteredDynamicSharedInformerFactory(h.Dynamic, resync, h.Namespace,
		func(o *metav1.ListOptions) {
			o.FieldSelector = fields.OneTermEqualSelector("metadata.name", ClaimPolicyName).String()
		})
	var (
		mu   sync.Mutex
		last *consolev1.ClaimPolicy
	)
	onPolicy := func(u *unstructured.Unstructured) {
		mu.Lock()
		defer mu.Unlock()
		p, err := ClaimPolicyFrom(u)
		if err != nil {
			h.Log.Warnf("Not reporting the claim policy: the ClaimPolicy %s: %v", ClaimPolicyName, err)
			return
		}
		m := p.Proto()
		// The console sends a form's change to such a broker alone.
		m.FormChanges = h.Forms != nil
		// And the hosts that owners approve.
		m.HostApprovals = h.HostLists != nil
		// And the limits that they raise.
		m.ProjectLimits = h.Limits != nil
		// And the stops of the kinds that something on the cluster obeys.
		m.StoppableKinds = h.StopKinds
		// And the shares of a model budget, for the kinds that the gateway knows.
		m.ModelShareKinds = h.ShareKinds
		// And the paths that owners open to programs.
		m.PathApprovals = h.PathLists != nil
		// And the callers that owners let in.
		m.AccessApprovals = h.AccessApprovals
		// And the kinds that they delete an object of.
		if h.Forms != nil && h.Forms.Deletable != nil {
			if m.ObjectDeletes, err = h.Forms.Deletable(); err != nil {
				h.Log.Warnf("Taking no deletion of an object: %v", err)
				m.ObjectDeletes = nil
			}
		}
		if last != nil && proto.Equal(m, last) {
			return
		}
		if err := h.Reporter.ReportClaimPolicy(proto.Clone(m).(*consolev1.ClaimPolicy)); err != nil {
			h.Log.Warnf("Could not report the claim policy: %v", err)
			return
		}
		last = m
	}
	if _, err := policies.ForResource(ClaimPolicyResource).Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if u, ok := obj.(*unstructured.Unstructured); ok {
				onPolicy(u)
			}
		},
		UpdateFunc: func(_, obj any) {
			if u, ok := obj.(*unstructured.Unstructured); ok {
				onPolicy(u)
			}
		},
		DeleteFunc: func(any) { onPolicy(nil) },
	}); err != nil {
		h.Log.Errorf("Not watching the claim policy: %v", err)
		return
	}

	roots.Start(ctx.Done())
	policies.Start(ctx.Done())
	holds := make(chan struct{})
	go func() { defer close(holds); h.runHolds(ctx) }()
	defer func() { <-holds }()
	synced := policies.WaitForCacheSync(ctx.Done())
	if ok := synced[ClaimPolicyResource]; ok {
		// A cluster with no policy reports one that allows nobody, so the
		// console shows why every claim is refused.
		if items, _ := policies.ForResource(ClaimPolicyResource).Lister().List(labels.Everything()); len(items) == 0 {
			onPolicy(nil)
		}
	}
	<-ctx.Done()
	roots.Shutdown()
	policies.Shutdown()
}

// rootChanged reports the placement of a root, when the broker holds a
// claim of it that it acted on.
func (h *Handlers) rootChanged(ctx context.Context, u *unstructured.Unstructured) {
	p, ok, err := h.Store.Get(ctx, u.GetName())
	if err != nil {
		h.Log.Warnf("Not reporting the placement of root %s: %v", u.GetName(), err)
		return
	}
	if !ok || !p.Live() {
		return
	}
	state, reason, msg, detail := rootState(u)
	h.logFailing(u.GetName(), detail)
	if err := h.report(u.GetName(), p, state, reason, msg, time.Time{}, pendingMembers(u)); err != nil {
		h.Log.Warnf("Could not report the placement of project %s: %v", u.GetName(), err)
	}
}
