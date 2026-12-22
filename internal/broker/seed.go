// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/client-go/kubernetes"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/enroll"
	"github.com/holos-run/agent/internal/status"
)

// The intervals of the seeding when Seeding's own are not set.
const (
	// DefaultSeedInterval is how often the broker looks at the agents it
	// seeds.
	DefaultSeedInterval = 30 * time.Second
	// DefaultSeedBackoff is the first wait before the broker asks for a
	// seed token again, after a refusal, a failure, or a token that
	// expired before the agent enrolled with it. Each try in a row
	// doubles it, up to DefaultMaxSeedBackoff.
	DefaultSeedBackoff    = time.Minute
	DefaultMaxSeedBackoff = time.Hour
)

// ErrSeedRefused is what a Minter returns when the console refuses to
// mint a seed token for a reason that may pass, such as an owner's own
// token that is still live, or an agent of the placement that enrolled.
var ErrSeedRefused = errors.New("the console refused a seed token")

// SeedToken is a provisioning token the console minted for a placement's
// agent.
type SeedToken struct {
	// ID is the token's ID, which goes in the Secret's token-id.
	ID string
	// JWT is the provisioning JWT, which goes in the Secret's token. It
	// is a secret.
	JWT string
	// Expires is when the token expires.
	Expires time.Time
}

// Minter mints the seed token of a placement:
// PlacementService.MintSeedToken. *ConsoleMinter is one.
type Minter interface {
	MintSeedToken(ctx context.Context, project, placement string) (SeedToken, error)
}

// Seeding is how the broker seeds the project agents of its claims.
//
// For each live claim whose HolosAgent it wrote and whose root is ready,
// it reads the agent's status ConfigMap. Once the agent reports Enrolled,
// it never seeds the namespace again for that claim: an agent that finds
// an unused token enrolls again as a new site, which would orphan the old
// one. Otherwise, when it holds no seed token that still lives, it mints
// one over HTTPS and writes the Secret holos-agent-provisioning itself, by
// server-side apply. If the agent has not enrolled when the token expires,
// it mints another, with backoff. A refusal of the console, such as for
// an owner's own token that is still live, it reports with the placement
// and tries again later; it never revokes a person's token.
type Seeding struct {
	// Minter mints the seed tokens.
	Minter Minter
	// Client writes the Secret and reads the agent's status ConfigMap.
	Client kubernetes.Interface
	// Interval, Backoff and MaxBackoff are the package's defaults if not
	// positive.
	Interval   time.Duration
	Backoff    time.Duration
	MaxBackoff time.Duration
}

// seedSoon has the seeding look at every claim at once.
func (h *Handlers) seedSoon() {
	h.seedOnce.Do(h.initSeed)
	select {
	case h.seedNow <- struct{}{}:
	default:
	}
}

func (h *Handlers) initSeed() { h.seedNow = make(chan struct{}, 1) }

// runSeeding seeds the project agents until ctx ends.
func (h *Handlers) runSeeding(ctx context.Context) {
	if h.Seed == nil {
		return
	}
	h.seedOnce.Do(h.initSeed)
	t := time.NewTicker(positive(h.Seed.Interval, DefaultSeedInterval))
	defer t.Stop()
	for {
		h.SeedAll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-h.seedNow:
		}
	}
}

// SeedAll seeds the agent of every live claim whose HolosAgent the broker
// wrote, in the order of the projects' names.
func (h *Handlers) SeedAll(ctx context.Context) {
	if h.Seed == nil {
		return
	}
	all, err := h.Store.All(ctx)
	if err != nil {
		h.Log.Warnf("Not seeding project agents: %v", err)
		return
	}
	projects := make([]string, 0, len(all))
	for project, p := range all {
		if p.Live() && p.Agent.Written && !p.Agent.Enrolled {
			projects = append(projects, project)
		}
	}
	sort.Strings(projects)
	for _, project := range projects {
		if ctx.Err() != nil {
			return
		}
		if err := h.seed(ctx, project, all[project]); err != nil {
			h.Log.Warnf("Could not seed the agent of project %s: %v", project, err)
		}
	}
}

// seed takes the next step of seeding the agent of one claim.
func (h *Handlers) seed(ctx context.Context, project string, p Placement) error {
	root, err := h.Dynamic.Resource(RootResourceVersion).Get(ctx, project, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the root: %w", err)
	}
	if state, _, _, _ := rootState(root); state != consolev1.Placement_STATE_READY {
		return nil
	}

	enrolled, err := h.agentEnrolled(ctx, project)
	if err != nil {
		h.Log.Warnf("Could not read the status of the agent of project %s: %v", project, err)
	}
	if enrolled {
		return h.updateSeed(ctx, project, p, func(a *AgentSeed) {
			a.Enrolled, a.Message = true, ""
			h.Log.Infof("The agent of project %s enrolled; the broker seeds it no more", project)
		})
	}
	now := h.now()
	if now.Before(p.Agent.TokenExpires) || now.Before(p.Agent.Next) {
		return nil
	}

	tok, err := h.Seed.Minter.MintSeedToken(ctx, project, p.Placement)
	if err != nil {
		tries := p.Agent.Tries + 1
		next := now.Add(h.seedBackoff(tries))
		msg := p.Agent.Message
		if errors.Is(err, ErrSeedRefused) {
			msg = fmt.Sprintf("the project agent is not seeded yet: %v; the broker asks again after %s", err, next.UTC().Format(time.RFC3339))
			h.Log.Infof("The console refused a seed token for project %s: %v", project, err)
		} else {
			h.Log.Warnf("Could not mint a seed token for project %s: %v", project, err)
		}
		return h.updateSeed(ctx, project, p, func(a *AgentSeed) {
			a.Tries, a.Next, a.Message = tries, next, msg
		})
	}
	if err := h.writeSeedSecret(ctx, project, tok); err != nil {
		tries := p.Agent.Tries + 1
		_ = h.updateSeed(ctx, project, p, func(a *AgentSeed) {
			a.Tries, a.Next = tries, now.Add(h.seedBackoff(1))
		})
		return fmt.Errorf("write the Secret %s with token %s: %w", enroll.SecretName, tok.ID, err)
	}
	h.Log.Infof("Seeded the agent of project %s with token %s, which expires at %s", project, tok.ID, tok.Expires.UTC().Format(time.RFC3339))
	tries := p.Agent.Tries + 1
	return h.updateSeed(ctx, project, p, func(a *AgentSeed) {
		a.TokenID, a.TokenExpires = tok.ID, tok.Expires
		a.Tries, a.Next, a.Message = tries, tok.Expires.Add(h.seedBackoff(tries)), ""
	})
}

// updateSeed changes the seeding of the claim p, if the broker still
// holds it, and reports the placement when its message changed.
func (h *Handlers) updateSeed(ctx context.Context, project string, p Placement, fn func(a *AgentSeed)) error {
	var changed *Placement
	err := h.Store.Update(ctx, project, func(cur *Placement, ok bool) bool {
		if !ok || !cur.Live() || cur.Generation != p.Generation || !cur.Agent.Written {
			return false
		}
		fn(&cur.Agent)
		cp := *cur
		changed = &cp
		return true
	})
	if err != nil || changed == nil {
		return err
	}
	if changed.Agent.Message != p.Agent.Message {
		return h.reportHeld(ctx, project, *changed)
	}
	return nil
}

// agentEnrolled reports whether the agent in the project's namespace says
// it is Enrolled in its status ConfigMap.
func (h *Handlers) agentEnrolled(ctx context.Context, project string) (bool, error) {
	cm, err := h.Seed.Client.CoreV1().ConfigMaps(project).Get(ctx, status.ConfigMapName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	v := cm.Data[status.Key]
	if v == "" {
		return false, nil
	}
	var st status.Status
	if err := json.Unmarshal([]byte(v), &st); err != nil {
		return false, fmt.Errorf("the key %s of the ConfigMap %s: %w", status.Key, status.ConfigMapName, err)
	}
	for _, c := range st.Conditions {
		if c.Type == status.Enrolled {
			return c.Status == status.True, nil
		}
	}
	return false, nil
}

// writeSeedSecret writes the token to the Secret holos-agent-provisioning
// of the project's namespace, by server-side apply, as the broker.
func (h *Handlers) writeSeedSecret(ctx context.Context, project string, tok SeedToken) error {
	ac := corev1ac.Secret(enroll.SecretName, project).
		WithLabels(map[string]string{"app.kubernetes.io/managed-by": Name}).
		WithData(map[string][]byte{enroll.TokenKey: []byte(tok.JWT), enroll.TokenIDKey: []byte(tok.ID)})
	_, err := h.Seed.Client.CoreV1().Secrets(project).Apply(ctx, ac, metav1.ApplyOptions{FieldManager: Name, Force: true})
	return err
}

// seedBackoff is the wait before the try after tries in a row.
func (h *Handlers) seedBackoff(tries int) time.Duration {
	d := positive(h.Seed.Backoff, DefaultSeedBackoff)
	max := positive(h.Seed.MaxBackoff, DefaultMaxSeedBackoff)
	for i := 1; i < tries && d < max; i++ {
		d *= 2
	}
	return min(d, max)
}

// placementMessage is the message a placement is reported with: the
// root's, or, for a ready root, that the console refused to seed its agent.
// The console's own words for that stay in what the broker holds.
func placementMessage(p Placement, state consolev1.Placement_State, msg string) string {
	if state == consolev1.Placement_STATE_READY && p.Agent.Message != "" {
		return wordsSeedRefused
	}
	return msg
}
