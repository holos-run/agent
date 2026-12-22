// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// PlacementsConfigMap is the ConfigMap of the broker's namespace where it
// keeps what it holds of each placement, under the key PlacementsKey.
// The broker's manifest makes it empty, and the broker writes the key by
// server-side apply.
const (
	PlacementsConfigMap = "holos-broker-placements"
	PlacementsKey       = "placements.json"
)

// Placement is what the broker holds of one project's placement on its
// cluster: the counter and purpose of the last claim or release it acted
// on, as the contract says it keeps them in its own state, and not on the
// root alone, and what it last decided.
type Placement struct {
	// Placement is the placement's ID, the cluster's ID.
	Placement string `json:"placement"`
	// Generation and Purpose are the placement_generation and purpose of
	// the record the broker acted on last.
	Generation int64              `json:"generation"`
	Purpose    delegation.Purpose `json:"purpose"`
	// Person is the email address of the person who claimed, by which
	// the claim policy counts projects per person.
	Person string `json:"person"`
	// Refused is the reason the broker refused the claim, unset when it
	// did not, and Message the cluster's words for it, which stay on the
	// cluster.
	Refused consolev1.Placement_Reason `json:"refused,omitempty"`
	Message string                     `json:"message,omitempty"`

	// Agent is the seeding of the project agent of the claim, which a
	// new claim starts afresh.
	Agent AgentSeed `json:"agent,omitzero"`

	// Root is set on a release of a claim the broker acted on: the broker
	// holds the project's root, and deletes it when the hold ends. A
	// release of anything else touches no root.
	Root bool `json:"root,omitempty"`
	// ReleasedAt, ReleasedBy and DeleteAt are the release the broker
	// stamps on the root: when, by whom, and the end of the hold.
	ReleasedAt time.Time `json:"releasedAt,omitzero"`
	ReleasedBy string    `json:"releasedBy,omitempty"`
	DeleteAt   time.Time `json:"deleteAt,omitzero"`
	// DeletedAt is when the broker saw the released project's namespace
	// gone, or held none of it. The broker keeps the placement as a
	// tombstone for DeletedKept after it.
	DeletedAt time.Time `json:"deletedAt,omitzero"`
}

// AgentSeed is what the broker holds of the project agent it seeds for a
// claim: whether it wrote the HolosAgent, the last seed token it minted,
// when it may mint again, and what stops it.
type AgentSeed struct {
	// Written is set once the HolosAgent of the claim is written.
	Written bool `json:"written,omitempty"`
	// Enrolled is set once the agent reports Enrolled: the broker never
	// seeds the namespace again for the claim.
	Enrolled bool `json:"enrolled,omitempty"`
	// TokenID is the seed token the broker last minted, and TokenExpires
	// its expiry: while it lives, the agent may still enroll with it.
	TokenID      string    `json:"tokenID,omitempty"`
	TokenExpires time.Time `json:"tokenExpires,omitzero"`
	// Tries is how many times the broker asked for a seed token, and Next
	// the earliest time it asks again.
	Tries int       `json:"tries,omitempty"`
	Next  time.Time `json:"next,omitzero"`
	// Message says what stops the seeding, such as the console's refusal
	// while an owner's own token lives. The broker reports with the
	// placement that something does, and not these words.
	Message string `json:"message,omitempty"`
}

// Live reports whether the placement holds a claim the broker acted on:
// one that counts against the claim policy's caps.
func (p Placement) Live() bool {
	return p.Purpose == delegation.PurposeClaim && p.Refused == consolev1.Placement_REASON_UNSPECIFIED
}

// PlacementStore keeps the broker's Placements, by project, in memory and
// in the ConfigMap PlacementsConfigMap. It is safe for concurrent use.
type PlacementStore struct {
	// Client and Namespace find the ConfigMap. With no Client, the store
	// keeps the placements in memory alone, as the tests do.
	Client    kubernetes.Interface
	Namespace string

	mu     sync.Mutex
	loaded bool
	byID   map[string]Placement
}

// Load reads the ConfigMap. Get, All and Put call it when it has not
// succeeded yet.
func (s *PlacementStore) Load(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.load(ctx)
}

func (s *PlacementStore) load(ctx context.Context) error {
	if s.loaded {
		return nil
	}
	m := map[string]Placement{}
	if s.Client != nil {
		cm, err := s.Client.CoreV1().ConfigMaps(s.Namespace).Get(ctx, PlacementsConfigMap, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("the ConfigMap %s does not exist in namespace %s, where the broker keeps what it holds of each placement; apply the broker's manifest again to make it", PlacementsConfigMap, s.Namespace)
		}
		if err != nil {
			return fmt.Errorf("read the ConfigMap %s: %w", PlacementsConfigMap, err)
		}
		if v := cm.Data[PlacementsKey]; v != "" {
			if err := json.Unmarshal([]byte(v), &m); err != nil {
				return fmt.Errorf("the key %s of the ConfigMap %s: %w", PlacementsKey, PlacementsConfigMap, err)
			}
		}
	}
	s.byID, s.loaded = m, true
	return nil
}

// Get returns the placement of project, and whether the broker holds one.
func (s *PlacementStore) Get(ctx context.Context, project string) (Placement, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.load(ctx); err != nil {
		return Placement{}, false, err
	}
	p, ok := s.byID[project]
	return p, ok, nil
}

// All returns a copy of every placement, by project.
func (s *PlacementStore) All(ctx context.Context) (map[string]Placement, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.load(ctx); err != nil {
		return nil, err
	}
	return maps.Clone(s.byID), nil
}

// Put sets the placement of project and writes every placement to the
// ConfigMap. On an error the store holds what it held before.
func (s *PlacementStore) Put(ctx context.Context, project string, p Placement) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.load(ctx); err != nil {
		return err
	}
	return s.put(ctx, project, p)
}

// Update changes the placement of project with fn, under the store's
// lock, so a change of the seeding never undoes a claim the loop acted on
// meanwhile. fn gets the placement held and whether there is one, and
// returns false to change nothing.
func (s *PlacementStore) Update(ctx context.Context, project string, fn func(p *Placement, ok bool) bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.load(ctx); err != nil {
		return err
	}
	p, ok := s.byID[project]
	if !fn(&p, ok) {
		return nil
	}
	return s.put(ctx, project, p)
}

// Delete forgets the placement of project, if the broker still holds the
// one of generation.
func (s *PlacementStore) Delete(ctx context.Context, project string, generation int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.load(ctx); err != nil {
		return err
	}
	if p, ok := s.byID[project]; !ok || p.Generation != generation {
		return nil
	}
	next := maps.Clone(s.byID)
	delete(next, project)
	return s.write(ctx, next)
}

// put writes the placement of project; the caller holds the lock.
func (s *PlacementStore) put(ctx context.Context, project string, p Placement) error {
	next := maps.Clone(s.byID)
	next[project] = p
	return s.write(ctx, next)
}

// write writes every placement; the caller holds the lock.
func (s *PlacementStore) write(ctx context.Context, next map[string]Placement) error {
	if s.Client != nil {
		b, err := json.Marshal(next)
		if err != nil {
			return err
		}
		cms := s.Client.CoreV1().ConfigMaps(s.Namespace)
		ac := corev1ac.ConfigMap(PlacementsConfigMap, s.Namespace).WithData(map[string]string{PlacementsKey: string(b)})
		if _, err := cms.Apply(ctx, ac, metav1.ApplyOptions{FieldManager: Name, Force: true}); err != nil {
			return fmt.Errorf("write the ConfigMap %s: %w", PlacementsConfigMap, err)
		}
	}
	s.byID = next
	return nil
}
