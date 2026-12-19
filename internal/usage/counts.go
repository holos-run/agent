// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package usage

import (
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// The states of a Stack, in status.state of api.holos.run/v1alpha1.
const (
	StateCreating = "Creating"
	StateReady    = "Ready"
	StateSleeping = "Sleeping"
	StateUpdating = "Updating"
	StateFailed   = "Failed"
	StateDeleting = "Deleting"
)

// Counts are the previews of the namespace, by the state of their Stack.
// Their sum is the active_preview_count of a snapshot.
type Counts struct {
	Ready       int32
	Progressing int32
	Sleeping    int32
	Failed      int32
}

// Active returns the number of previews that bill: the sum of the four.
func (c Counts) Active() int32 { return c.Ready + c.Progressing + c.Sleeping + c.Failed }

// Add counts one Stack in state, which is being deleted if deleting.
//
// Ready is ready, Sleeping is sleeping and Failed is failed. Creating and
// Updating are progressing, and so are a state not set yet and a state the
// agent does not know, as the console's contract says. A Stack in state
// Deleting, or one Kubernetes is deleting whatever its state, is not
// counted: it no longer bills.
func (c *Counts) Add(state string, deleting bool) {
	if deleting {
		return
	}
	switch state {
	case StateDeleting:
	case StateReady:
		c.Ready++
	case StateSleeping:
		c.Sleeping++
	case StateFailed:
		c.Failed++
	default:
		c.Progressing++
	}
}

// Count counts the Stacks given.
func Count(stacks []*unstructured.Unstructured) Counts {
	var c Counts
	for _, s := range stacks {
		state, _, _ := unstructured.NestedString(s.Object, "status", "state")
		c.Add(state, s.GetDeletionTimestamp() != nil)
	}
	return c
}
