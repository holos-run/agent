// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// Backend presents a delegation record to the cluster's
// holos-authenticator, which writes the one object the record names as the
// person it names. *delegated.Client of go.holos.run/authenticator is one:
// it verifies the record again, and the Backend and admission again after
// it.
type Backend interface {
	Present(ctx context.Context, record string, instance map[string]any) *delegationv1.Answer
}

// Handlers are the broker's handlers of claims and owner changes, and the
// reports of each placement it holds.
//
// The broker verifies every record itself before it acts on it, and before
// it calls the Backend: its signature against the console's keys, its
// issuer, audience, expiry and purpose, and that it is for the project of
// its key. A record that does not verify is dropped, and answered to the
// console with the reason. It never acts on a record the console did not
// sign for this cluster.
type Handlers struct {
	// Issuer is the console's issuer URL, Audience this cluster's
	// identifier, and Keys the console's key set.
	Issuer   string
	Audience string
	Keys     delegation.KeySet
	// Backend creates a project's root as the person who claimed, where
	// the cluster has constrained impersonation.
	Backend Backend
	// ConstrainedImpersonation is false where the cluster's API server has
	// no constrained impersonation. The broker then creates a root as
	// itself, and records the person on it in CreatedForAnnotation.
	ConstrainedImpersonation bool
	// Dynamic is the broker's own client: it reads roots and the claim
	// policy, changes a root's owners, and creates a root where
	// ConstrainedImpersonation is false.
	Dynamic dynamic.Interface
	// Namespace is the broker's namespace, which holds the claim policy.
	Namespace string
	// SitesNamespace is the ingress gateway's namespace, where the Secrets
	// of the certificates of the projects' static sites are. Empty where
	// the cluster has no static sites.
	SitesNamespace string
	// GitProjects returns the projects claimed in git, as GitProjectsFile
	// does. Nil is none.
	GitProjects func() (*consolev1.GitProjectsReport, error)
	// HostLists returns the hosts that no owner can approve, as HostListsFile
	// does. Nil where the broker's package gives it none, and the broker then
	// takes no approval of a host, and says so to the console.
	HostLists func() (*HostLists, error)
	// Limits returns the maximums that an owner may raise a limit to, as
	// LimitsFile does. Nil where the broker's package gives it none, and the
	// broker then takes no raise, and says so to the console.
	Limits func() (*Limits, error)
	// StopKinds are the kinds of object whose controllers on the cluster obey a
	// stop, sorted, as the function AppKinds reads them. The broker takes a stop
	// of these alone, and a lift of any.
	StopKinds []string
	// ShareKinds are the kinds of app and agent whose names the cluster's model
	// gateway knows at a call, sorted, as AppKinds reads them. The broker takes a
	// share of a project's model budget for these alone. Empty where the cluster
	// counts no budget, and the broker then changes no share.
	ShareKinds []string
	// PathLists returns the paths of apps that the platform team lets no owner open to
	// programs, as PathListsFile reads them. Nil where the package gives no file, and
	// the broker then changes no approval of a path.
	PathLists func() (*PathLists, error)
	// AccessApprovals is whether a controller on the cluster turns the approvals of
	// callers into policies of the mesh, and says what came of each on the project's
	// namespace. The broker changes none where it is false. AccessWait is
	// DefaultAccessWait when it is 0.
	AccessApprovals bool
	AccessWait      time.Duration
	// Forms makes the changes that people fill in in the console's forms. Nil
	// where the broker's package gives it no Backend for them, and the broker
	// then takes none.
	Forms *Forms
	// FormLog keeps how the changes of forms ended.
	FormLog FormLog
	// Store holds what the broker holds of each placement.
	Store *PlacementStore
	// Reporter sends the reports and answers.
	Reporter *Reporter
	Log      *logrus.Entry
	// Now returns the time. time.Now if nil.
	Now func() time.Time
	// Contracts are the kinds of object the broker writes in a project's
	// namespace from a delegation record, as the person it names. The
	// broker refuses a record for any other kind.
	Contracts []schema.GroupKind
	// HoldInterval is how often the broker looks at the projects it
	// released; DefaultHoldInterval if not positive.
	HoldInterval time.Duration
	// LockWait is how long a release waits for its namespace to be marked
	// as released; DefaultLockWait if not positive.
	LockWait time.Duration

	mu sync.Mutex
	// sent is the last report sent of each project, by its state, reason,
	// message and pending members, so a report is sent once for each change and again
	// after each start.
	sent map[string]sentReport
	// failing is what KRO last said of each project's root it could not
	// apply, so the log has it once for each change.
	failing map[string]string
	// refusedHosts are the approvals of hosts that the cluster did not take of
	// each project, with the reason, so the log has each once.
	refusedHosts map[string]map[string]string
	// refusedLimits are the raises that the cluster did not take of each
	// project, for the same reason.
	refusedLimits map[string]map[string]string
	// refusedStops are the stops and the lifts that the cluster did not take of
	// each project, for the same reason.
	refusedStops map[string]map[string]string
	// refusedShares are the shares of a model budget that the cluster did not take
	// of each project, for the same reason.
	refusedShares map[string]map[string]string
	// refusedPaths are the approvals of a path that the cluster did not take of each
	// project, for the same reason.
	refusedPaths map[string]map[string]string
	// refusedAccess are the approvals of a caller of each project that let nobody in,
	// for the same reason.
	refusedAccess map[string]map[string]string
}

// sentReport is the last report sent of a project.
type sentReport struct {
	generation int64
	key        string
}

// Routes returns the routes of the records the handlers act on: claims
// and releases, owner changes, delegation records and the changes of forms.
func (h *Handlers) Routes() []Route {
	return []Route{
		{Prefix: PlacementPrefix, Handler: HandlerFunc(h.HandlePlacement)},
		{Prefix: OwnersPrefix, Handler: HandlerFunc(h.HandleOwners)},
		{Prefix: DelegationPrefix, Handler: HandlerFunc(h.HandleDelegation)},
		// A person waits for each, and it asks two servers of the cluster.
		{Prefix: FormPrefix, Handler: HandlerFunc(h.HandleForm), Apart: true},
	}
}

// HandlePlacement acts on a project's claim or release.
func (h *Handlers) HandlePlacement(ctx context.Context, r Record) error {
	project := strings.TrimPrefix(r.Key, PlacementPrefix)
	var rec consolev1.PlacementRecord
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(r.Value, &rec); err != nil {
		h.Log.WithField("key", r.Key).Warnf("Dropped the placement record of project %s, which is not a PlacementRecord: %v", project, err)
		return nil
	}
	switch v := rec.GetRecord().(type) {
	case *consolev1.PlacementRecord_Claim:
		return h.claim(ctx, project, v.Claim)
	case *consolev1.PlacementRecord_Release:
		return h.release(ctx, project, v.Release)
	}
	h.Log.WithField("key", r.Key).Warnf("Dropped the placement record of project %s, which holds neither a claim nor a release", project)
	return nil
}

// claim acts on a claim: it checks the claim policy, then creates the
// project's root as the person who claimed, and reports.
func (h *Handlers) claim(ctx context.Context, project string, cr *consolev1.ClaimRecord) error {
	c, err := h.verify(cr.GetRecord(), delegation.PurposeClaim)
	if err != nil {
		return h.drop(cr.GetRecord(), delegation.PurposeClaim, err, "the claim of project "+project)
	}
	if c.Project != project {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsOtherKey,
			fmt.Sprintf("the claim is for project %s, and sits at the key of project %s", c.Project, project))
	}
	if id := h.clusterID(); id != "" && c.Placement != id {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsOtherPlacement,
			fmt.Sprintf("the claim is for placement %s, and this cluster is %s", c.Placement, id))
	}
	fwEnv := cr.GetFirstWrite()
	fw, err := h.verify(fwEnv.GetRecord(), delegation.PurposeFirstWrite)
	if err != nil {
		return h.refuseRecord(c, delegation.Reason(err), wordsFirstWrite, "the claim's first write does not verify: "+err.Error())
	}
	if err := checkFirstWrite(c, fw, fwEnv.GetInstance().AsMap()); err != nil {
		return h.refuseRecord(c, delegation.Reason(err), wordsFirstWrite, "the claim's first write: "+err.Error())
	}
	// The signature covers the instance's group, kind, namespace and name
	// alone, so the broker presents a root it makes from the signed claims,
	// never the rest of the instance: the person as its one owner, at
	// revision 0, with no label or annotation.
	instance := rootInstance(c)

	held, ok, err := h.Store.Get(ctx, project)
	if err != nil {
		return err
	}
	var heldGen int64
	var heldPurpose delegation.Purpose
	if ok {
		heldGen, heldPurpose = held.Generation, held.Purpose
	}
	apply, err := c.CheckPlacementChange(heldGen, heldPurpose)
	switch {
	case errors.Is(err, delegation.ErrCounterStale):
		return h.refuseRecord(c, delegationv1.Answer_REASON_COUNTER_STALE, wordsStale, err.Error())
	case err != nil:
		return err
	case !apply:
		// The claim or release the broker acted on, read again or signed
		// again.
		if held.Purpose == delegation.PurposeRelease {
			return h.holdRelease(ctx, project, held)
		}
		return h.reportHeld(ctx, project, held)
	}

	p := Placement{Placement: c.Placement, Generation: c.PlacementGeneration, Purpose: c.Purpose, Person: c.Email}
	policy, err := h.claimPolicy(ctx)
	if err != nil {
		return err
	}
	all, err := h.Store.All(ctx)
	if err != nil {
		return err
	}
	if ref := policy.Check(c.Email, project, all); ref != nil {
		// A refusal by the policy is not held: the console signs the claim
		// again every few minutes, and the broker checks it again each
		// time, so a claim refused while the policy was missing, or a cap
		// was reached, passes once the policy allows it.
		return h.reportRefusal(project, p, ref)
	}

	if held.HoldsRoot() {
		// A claim before the hold ended brings the project back: the
		// broker clears the release from the root, and keeps it.
		revived, err := h.revive(ctx, project)
		if err != nil {
			return err
		}
		if revived {
			if err := h.Store.Put(ctx, project, p); err != nil {
				return err
			}
			return h.reportHeld(ctx, project, p)
		}
		// The root is gone, and the broker has not looked since: the new
		// project does not get the old one's certificate.
		if err := h.deleteSitesSecret(ctx, project); err != nil {
			return err
		}
	}

	marked := false
	if c.Adopt {
		var ref *Refusal
		if marked, ref, err = h.adopt(ctx, project, c.Placement); err != nil {
			return err
		}
		if ref != nil {
			// Not held, as a refusal by the policy: once the marker is
			// there, the owner confirms again and the claim passes.
			return h.reportRefusal(project, p, ref)
		}
	}

	res := h.createRoot(ctx, c, fwEnv.GetRecord(), instance)
	switch res.State {
	case delegationv1.Answer_STATE_APPLIED:
		h.Log.Infof("Created the root of project %s for %s: %s", project, c.Email, res.GetMessage())
	case delegationv1.Answer_STATE_REFUSED:
		p.Refused = consolev1.Placement_REASON_BROKER_REFUSED
		if res.GetReason() == delegationv1.Answer_REASON_NAME_RESERVED {
			p.Refused = consolev1.Placement_REASON_NAME_RESERVED
		}
		p.Message = fmt.Sprintf("the cluster refused the root of project %s (%s): %s", project, res.GetReason(), res.GetMessage())
		h.Log.Infof("Refused the claim of project %s by %s: %s", project, c.Email, p.Message)
		if marked {
			h.unmark(ctx, project)
		}
	default:
		// The cluster did not answer: the loop tries the claim again.
		return fmt.Errorf("create the root of project %s: %s: %s", project, res.GetReason(), res.GetMessage())
	}
	if err := h.Store.Put(ctx, project, p); err != nil {
		return err
	}
	return h.reportHeld(ctx, project, p)
}

// rootInstance is the root of the claim's project: named for it, with the
// person who claimed as its one owner. It carries the project as its
// namespace, as the console's instance does and the record names it; the
// API server takes none for a cluster-scoped kind.
func rootInstance(c delegation.Claims) map[string]any {
	return map[string]any{
		"apiVersion": RootGroup + "/" + RootVersion,
		"kind":       RootKind,
		"metadata":   map[string]any{"name": c.Project, "namespace": c.Project},
		"spec":       map[string]any{"owners": []any{c.Email}},
	}
}

// clusterID is the cluster's ID, the last segment of the audience
// organizations/{organization}/clusters/{cluster}, or empty for an
// audience of another form.
func (h *Handlers) clusterID() string {
	parts := strings.Split(h.Audience, "/")
	if len(parts) != 4 || parts[0] != "organizations" || parts[2] != "clusters" {
		return ""
	}
	return parts[3]
}

// checkFirstWrite checks that the first write is the one the claim
// carries, for the root named for the claim's project, whose first owner
// is the person who claimed.
func checkFirstWrite(c, fw delegation.Claims, instance map[string]any) error {
	if err := c.CheckClaim(fw, RootGroup, RootKind); err != nil {
		return err
	}
	if err := delegation.CheckEnvelope(fw, instance); err != nil {
		return err
	}
	if fw.Name != c.Project {
		return fmt.Errorf("%w: the root is named %s, and a root is named for its project, %s", delegation.ErrObjectMismatch, fw.Name, c.Project)
	}
	owners, _, _ := unstructured.NestedStringSlice(instance, "spec", "owners")
	if len(owners) == 0 || owners[0] != c.Email {
		return fmt.Errorf("%w: the root's first owner is not %s, who claimed", delegation.ErrObjectMismatch, c.Email)
	}
	return nil
}

// createRoot creates the project's root as the person who claimed:
// through the Backend, presenting the first-write record, or, where the
// cluster has no constrained impersonation, as the broker itself, with
// the person in CreatedForAnnotation. Either is a create, never an apply,
// and a root of the name that exists for the same first owner counts as
// created.
func (h *Handlers) createRoot(ctx context.Context, c delegation.Claims, record string, instance map[string]any) *delegationv1.Answer {
	if h.ConstrainedImpersonation {
		return h.Backend.Present(ctx, record, instance)
	}
	answer := func(s delegationv1.Answer_State, r delegationv1.Answer_Reason, msg string) *delegationv1.Answer {
		return &delegationv1.Answer{State: s, Reason: r, Message: msg}
	}
	u := &unstructured.Unstructured{Object: instance}
	u = u.DeepCopy()
	// The root is cluster-scoped: the console's instance carries the
	// project as its namespace, which the record names, and the API server
	// takes none.
	u.SetNamespace("")
	ann := u.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
	}
	ann[CreatedForAnnotation] = c.Email
	u.SetAnnotations(ann)
	roots := h.Dynamic.Resource(RootResourceVersion)
	_, err := roots.Create(ctx, u, metav1.CreateOptions{FieldManager: Name})
	switch {
	case err == nil:
		return answer(delegationv1.Answer_STATE_APPLIED, 0, "created by the broker for "+c.Email+", since the cluster has no constrained impersonation")
	case apierrors.IsAlreadyExists(err):
		got, err := roots.Get(ctx, u.GetName(), metav1.GetOptions{})
		if err != nil {
			return answer(delegationv1.Answer_STATE_FAILED, delegationv1.Answer_REASON_CLUSTER_UNAVAILABLE, "the root exists, and reading its owners failed: "+err.Error())
		}
		owners, _, err := rootOwners(got)
		if err != nil || len(owners) == 0 || owners[0] != c.Email {
			return answer(delegationv1.Answer_STATE_REFUSED, delegationv1.Answer_REASON_NAME_RESERVED, "a root named "+u.GetName()+" exists for another first owner")
		}
		return answer(delegationv1.Answer_STATE_APPLIED, 0, "the root exists already, for the same first owner")
	case apierrors.IsForbidden(err), apierrors.IsInvalid(err), apierrors.IsBadRequest(err):
		return answer(delegationv1.Answer_STATE_REFUSED, delegationv1.Answer_REASON_ADMISSION_REFUSED, err.Error())
	}
	return answer(delegationv1.Answer_STATE_FAILED, delegationv1.Answer_REASON_CLUSTER_UNAVAILABLE, err.Error())
}

// HandleOwners applies a project's owner change, the full lists of its
// owners, editors and viewers, to its root, as the broker itself, in the
// order of the change's one counter: one of a lower counter than the root
// holds is refused, so a replayed older list never brings a removed person
// back.
func (h *Handlers) HandleOwners(ctx context.Context, r Record) error {
	project := strings.TrimPrefix(r.Key, OwnersPrefix)
	var env delegationv1.Envelope
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(r.Value, &env); err != nil {
		h.Log.WithField("key", r.Key).Warnf("Dropped the owners record of project %s, which is not an Envelope: %v", project, err)
		return nil
	}
	c, err := h.verify(env.GetRecord(), delegation.PurposeOwnerChange)
	if err != nil {
		return h.drop(env.GetRecord(), delegation.PurposeOwnerChange, err, "the owner change of project "+project)
	}
	if c.Project != project {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsOtherKey,
			fmt.Sprintf("the owner change is for project %s, and sits at the key of project %s", c.Project, project))
	}
	if err := delegation.CheckEnvelope(c, env.GetInstance().AsMap()); err != nil {
		return h.refuseRecord(c, delegation.Reason(err), wordsInstance, err.Error())
	}

	// The broker changes the owners only of a root it made for a claim it
	// acted on, never of a root of the name it refused or did not make.
	held, ok, err := h.Store.Get(ctx, project)
	if err != nil {
		return err
	}
	if !ok || !held.Live() {
		return h.gitOwnerChange(ctx, c)
	}
	roots := h.Dynamic.Resource(RootResourceVersion)
	root, err := roots.Get(ctx, project, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		// The claim makes the root with its first owner; the console signs
		// the change again within minutes, and the broker applies it then.
		h.Log.Infof("Not yet applying owner change %d of project %s: the project has no root on the cluster", c.OwnersGeneration, project)
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the root of project %s: %w", project, err)
	}
	members, rev, err := rootMembers(root)
	if err != nil {
		return err
	}
	apply, err := c.CheckOwnerChange(rev, members)
	switch stopsRev := rootStopsRevision(root); {
	case errors.Is(err, delegation.ErrCounterStale):
		return h.refuseRecord(c, delegationv1.Answer_REASON_COUNTER_STALE, wordsStale, err.Error())
	case err != nil:
		return err
	case c.OwnersGeneration < stopsRev:
		return h.refuseRecord(c, delegationv1.Answer_REASON_COUNTER_STALE, wordsStale,
			fmt.Sprintf("the root holds the stops of owner change %d, and the record is %d", stopsRev, c.OwnersGeneration))
	}
	// The stops come first: nothing else of the change holds one back.
	root, stopped, err := h.takeRootStops(ctx, c, root)
	if err != nil {
		return err
	}
	enabled, err := rootCapabilities(root)
	if err != nil {
		return err
	}
	open, err := rootHosts(root)
	if err != nil {
		return err
	}
	hosts := h.hostApprovals(c, open)
	raised, err := rootLimits(root)
	if err != nil {
		return err
	}
	limits := h.limitRaises(c, raised)
	split, err := rootShares(root)
	if err != nil {
		return err
	}
	shares := h.modelShares(c, split)
	opened, err := rootPaths(root)
	if err != nil {
		return err
	}
	paths := h.pathApprovals(c, opened)
	letIn, err := rootAccess(root)
	if err != nil {
		return err
	}
	access := h.accessApprovals(c, letIn)
	if !apply {
		if root, err = h.fillDetails(ctx, c, root); err != nil {
			return err
		}
		if root, enabled, err = h.fillCapabilities(ctx, c, root, enabled); err != nil {
			return err
		}
		root, held, err := h.fillHosts(ctx, c, root, open, hosts.want)
		if err != nil {
			return err
		}
		h.recordHosts(c, hosts, open, held)
		if root, shares, err = h.fillShares(ctx, c, root, shares); err != nil {
			return err
		}
		h.recordShares(c, shares)
		if root, paths, err = h.fillPaths(ctx, c, root, paths); err != nil {
			return err
		}
		h.recordPaths(c, paths)
		if root, access, err = h.fillAccess(ctx, c, root, access); err != nil {
			return err
		}
		raisedNow, err := h.fillLimits(ctx, c, root, raised, limits.want)
		if err != nil {
			return err
		}
		h.recordLimits(c, limits, raised, raisedNow)
		if access, err = h.readAccess(ctx, project, access); err != nil {
			return err
		}
		h.recordAccess(c, access)
		return h.applied(c, wordsOwnersHeld, stopped, enabled, hosts, held, limits, raisedNow, shares, paths, access)
	}

	first := ""
	if len(members.Owners) > 0 {
		first = members.Owners[0]
	}
	spec := map[string]any{
		OwnersField:         firstOwnerFirst(c.Owners, first),
		EditorsField:        orNull(c.Editors),
		ViewersField:        orNull(c.Viewers),
		OwnersRevisionField: c.OwnersGeneration,
		DisplayNameField:    textOrNull(c.DisplayName),
		DescriptionField:    textOrNull(c.Description),

		EnabledCapabilitiesField: orNull(c.EnabledCapabilities),
		ApprovedHostsField:       orNull(hosts.want),
		LimitsField:              limitsPatch(raised, limits.want),
		ModelSharesField:         orNull(shares.want),
		ApprovedPathsField:       orNull(paths.want),
		ApprovedAccessField:      orNull(access.want),
	}
	kept, openNow, raisedNow := c.EnabledCapabilities, hosts.want, limits.want
	shares.held, paths.held, access.kept = shares.want, paths.want, access.want
	_, err = h.patchRoot(ctx, root, spec)
	if refusedByCluster(err) && len(access.want) != 0 {
		// Who may use the project never waits for the callers its owners let in.
		detail := err
		delete(spec, ApprovedAccessField)
		access.kept = access.before
		if _, err = h.patchRoot(ctx, root, spec); err == nil {
			h.Log.Warnf("The cluster refused the callers %q that the owners of project %s approved, so its root keeps the ones it had: %v", access.want, project, detail)
		}
	}
	if refusedByCluster(err) && len(paths.want) != 0 {
		// Nor for the paths its owners opened.
		detail := err
		delete(spec, ApprovedPathsField)
		paths.held = paths.before
		if _, err = h.patchRoot(ctx, root, spec); err == nil {
			h.Log.Warnf("The cluster refused the paths %q that the owners of project %s approved, so its root keeps the ones it had: %v", paths.want, project, detail)
		}
	}
	if refusedByCluster(err) && len(shares.want) != 0 {
		// Nor for how its owners split its model budget.
		detail := err
		delete(spec, ModelSharesField)
		shares.held = shares.before
		if _, err = h.patchRoot(ctx, root, spec); err == nil {
			h.Log.Warnf("The cluster refused the shares %q of the model budget that the owners of project %s set, so its root keeps the ones it had: %v", shares.want, project, detail)
		}
	}
	if refusedByCluster(err) && len(limits.want) != 0 {
		// Nor for the limits its owners raised.
		detail := err
		delete(spec, LimitsField)
		raisedNow = raised
		if _, err = h.patchRoot(ctx, root, spec); err == nil {
			h.Log.Warnf("The cluster refused the limits %v that the owners of project %s raised, so its root keeps the ones it had: %v", limits.want, project, detail)
		}
	}
	if refusedByCluster(err) && len(hosts.want) != 0 {
		// Nor for the hosts its owners approved.
		detail := err
		delete(spec, ApprovedHostsField)
		openNow = open
		if _, err = h.patchRoot(ctx, root, spec); err == nil {
			h.Log.Warnf("The cluster refused the hosts %q that the owners of project %s approved, so its root keeps the ones it had: %v", hosts.want, project, detail)
		}
	}
	if refusedByCluster(err) && len(c.EnabledCapabilities) != 0 {
		// Nor for what the owners enabled.
		detail := err
		delete(spec, EnabledCapabilitiesField)
		kept = enabled
		if _, err = h.patchRoot(ctx, root, spec); err == nil {
			h.Log.Warnf("The cluster refused the capabilities %q that the owners of project %s enabled, so its root keeps the ones it had: %v", c.EnabledCapabilities, project, detail)
		}
	}
	if refusedByCluster(err) && (c.DisplayName != "" || c.Description != "") {
		// Who may use the project never waits for its name or description,
		// such as on a root definition from before them.
		detail := err
		delete(spec, DisplayNameField)
		delete(spec, DescriptionField)
		if _, err = h.patchRoot(ctx, root, spec); err == nil {
			h.Log.Warnf("The cluster refused the name and description of project %s, so its root keeps the ones it had: %v", project, detail)
		}
	}
	switch {
	case err == nil:
	case refusedByCluster(err):
		return h.refuseRest(c, stopped, delegationv1.Answer_REASON_ADMISSION_REFUSED, wordsOwnersRefused, err.Error())
	default:
		return fmt.Errorf("change the owners of the root of project %s: %w", project, err)
	}
	h.Log.Infof("Applied owner change %d to the root of project %s: owners %q, editors %q, viewers %q, enabled capabilities %q", c.OwnersGeneration, project, c.Owners, c.Editors, c.Viewers, kept)
	h.recordHosts(c, hosts, open, openNow)
	h.recordLimits(c, limits, raised, raisedNow)
	h.recordShares(c, shares)
	h.recordPaths(c, paths)
	if access, err = h.readAccess(ctx, project, access); err != nil {
		return err
	}
	h.recordAccess(c, access)
	return h.applied(c, wordsOwnersHeld, stopped, kept, hosts, openNow, limits, raisedNow, shares, paths, access)
}

// fillDetails sets the project's name and description on a root that holds
// the owner change c already and lacks them, such as one whose definition
// had no fields for them when the change applied. The console raises the
// counter with each change of either, so at one counter there is one name and
// one description. A record that carries neither fills nothing: the console
// signs such a one for a broker that did not take them yet. A refusal by the
// cluster holds nothing back, and is logged alone. It returns the root as the
// cluster has it then.
func (h *Handlers) fillDetails(ctx context.Context, c delegation.Claims, root *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	if c.DisplayName == "" && c.Description == "" {
		return root, nil
	}
	name, desc, err := rootDetails(root)
	if err != nil {
		return nil, err
	}
	if name == c.DisplayName && desc == c.Description {
		return root, nil
	}
	patched, err := h.patchRoot(ctx, root, map[string]any{
		DisplayNameField: textOrNull(c.DisplayName),
		DescriptionField: textOrNull(c.Description),
	})
	if refusedByCluster(err) {
		h.Log.Warnf("The cluster refused the name and description of project %s: %v", c.Project, err)
		return root, nil
	}
	if err != nil {
		return nil, fmt.Errorf("set the name and description of the root of project %s: %w", c.Project, err)
	}
	h.Log.Infof("Set the name and description of the root of project %s", c.Project)
	return patched, nil
}

// fillCapabilities sets the capabilities of the owner change c on a root that
// holds the change already and lists others, enabled, such as one whose
// definition had no field for them when the change applied. It returns the ones
// the root lists then. The console raises the counter with each choice, so at
// one counter there is one list, and an empty one is that list too. A refusal
// by the cluster holds nothing back, and is logged alone. It returns the root as
// the cluster has it then too.
func (h *Handlers) fillCapabilities(ctx context.Context, c delegation.Claims, root *unstructured.Unstructured, enabled []string) (*unstructured.Unstructured, []string, error) {
	if slices.Equal(enabled, c.EnabledCapabilities) {
		return root, enabled, nil
	}
	patched, err := h.patchRoot(ctx, root, map[string]any{EnabledCapabilitiesField: orNull(c.EnabledCapabilities)})
	if refusedByCluster(err) {
		h.Log.Warnf("The cluster refused the capabilities %q that the owners of project %s enabled: %v", c.EnabledCapabilities, c.Project, err)
		return root, enabled, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("set the enabled capabilities of the root of project %s: %w", c.Project, err)
	}
	h.Log.Infof("Set the enabled capabilities of the root of project %s: %q", c.Project, c.EnabledCapabilities)
	return patched, c.EnabledCapabilities, nil
}

// fillHosts sets the approved hosts want on a root that holds the owner change c
// already and lists others, held: the platform team changed the hosts it denies,
// or the root's definition had no field for them when the change applied. It
// returns the ones the root lists then, and the root as the cluster has it. A
// refusal by the cluster holds nothing back, and is logged alone.
func (h *Handlers) fillHosts(ctx context.Context, c delegation.Claims, root *unstructured.Unstructured, held, want []string) (*unstructured.Unstructured, []string, error) {
	if slices.Equal(held, want) {
		return root, held, nil
	}
	patched, err := h.patchRoot(ctx, root, map[string]any{ApprovedHostsField: orNull(want)})
	if refusedByCluster(err) {
		h.Log.Warnf("The cluster refused the hosts %q that the owners of project %s approved: %v", want, c.Project, err)
		return root, held, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("set the approved hosts of the root of project %s: %w", c.Project, err)
	}
	return patched, want, nil
}

// fillLimits sets the limits want on a root that holds the owner change c
// already and holds others: the platform team changed a maximum, or the root's
// definition had no field for them when the change applied. It returns the ones
// the root holds then. A refusal by the cluster holds nothing back, and is
// logged alone.
func (h *Handlers) fillLimits(ctx context.Context, c delegation.Claims, root *unstructured.Unstructured, held, want map[string]int64) (map[string]int64, error) {
	if maps.Equal(held, want) {
		return held, nil
	}
	_, err := h.patchRoot(ctx, root, map[string]any{LimitsField: limitsPatch(held, want)})
	if refusedByCluster(err) {
		h.Log.Warnf("The cluster refused the limits %v that the owners of project %s raised: %v", want, c.Project, err)
		return held, nil
	}
	if err != nil {
		return nil, fmt.Errorf("set the limits of the root of project %s: %w", c.Project, err)
	}
	return want, nil
}

// patchRoot merges spec into the root's. The resourceVersion makes the patch
// fail, and the loop try again, if the root changed since the broker read it.
// The patch is strict, so that a root definition from before a field refuses
// it, and the API server does not drop it in silence. It returns the root as
// patched.
func (h *Handlers) patchRoot(ctx context.Context, root *unstructured.Unstructured, spec map[string]any) (*unstructured.Unstructured, error) {
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"resourceVersion": root.GetResourceVersion()},
		"spec":     spec,
	})
	if err != nil {
		return nil, err
	}
	return h.Dynamic.Resource(RootResourceVersion).Patch(ctx, root.GetName(), types.MergePatchType, patch, metav1.PatchOptions{FieldManager: Name, FieldValidation: metav1.FieldValidationStrict})
}

// refusedByCluster reports whether the API server or its admission refused a
// write, which trying again does not change.
func refusedByCluster(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsBadRequest(err)
}

// textOrNull is s, or the null that removes a field in a merge patch.
func textOrNull(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// orNull returns list, or, for an empty one, the null that removes the
// field in a merge patch.
func orNull(list []string) any {
	if len(list) == 0 {
		return nil
	}
	return list
}

// firstOwnerFirst returns owners, sorted, with first moved to the front
// when it is one of them: a root's first owner is the person it was
// created for, which the root's guard and a replayed first write read.
func firstOwnerFirst(owners []string, first string) []string {
	out := delegation.SortOwners(owners)
	if i := slices.Index(out, first); i > 0 {
		out = append([]string{first}, slices.Delete(out, i, i+1)...)
	}
	return out
}

// claimPolicy reads the cluster's claim policy.
func (h *Handlers) claimPolicy(ctx context.Context) (ClaimPolicy, error) {
	u, err := h.Dynamic.Resource(ClaimPolicyResource).Namespace(h.Namespace).Get(ctx, ClaimPolicyName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return ClaimPolicyFrom(nil)
	}
	if err != nil {
		return ClaimPolicy{}, fmt.Errorf("read the claim policy: %w", err)
	}
	p, err := ClaimPolicyFrom(u)
	if err != nil {
		return ClaimPolicy{}, fmt.Errorf("the ClaimPolicy %s: %w", ClaimPolicyName, err)
	}
	return p, nil
}

// reportHeld reports the placement the broker holds: REFUSED for a claim
// it refused, and for a claim it acted on, the state of the root.
func (h *Handlers) reportHeld(ctx context.Context, project string, p Placement) error {
	if p.Purpose != delegation.PurposeClaim {
		return nil
	}
	if p.Refused != consolev1.Placement_REASON_UNSPECIFIED {
		return h.report(project, p, consolev1.Placement_STATE_REFUSED, p.Refused, rootRefusedWords(p.Refused), time.Time{}, nil)
	}
	root, err := h.Dynamic.Resource(RootResourceVersion).Get(ctx, project, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		root = nil
	case err != nil:
		return fmt.Errorf("read the root of project %s: %w", project, err)
	}
	state, reason, msg, detail := rootState(root)
	h.logFailing(project, detail)
	return h.report(project, p, state, reason, msg, time.Time{}, pendingMembers(root))
}

// reportRefusal logs why the broker refuses the claim p, and reports it.
// The broker does not hold such a refusal.
func (h *Handlers) reportRefusal(project string, p Placement, ref *Refusal) error {
	h.Log.Infof("Refused the claim of project %s by %s: %s", project, p.Person, ref.Detail)
	return h.report(project, p, consolev1.Placement_STATE_REFUSED, ref.Reason, ref.Message, time.Time{}, nil)
}

// logFailing logs what KRO says of a project's root it could not apply,
// once for each change. The report says only that KRO could not.
func (h *Handlers) logFailing(project, detail string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failing[project] == detail {
		return
	}
	if h.failing == nil {
		h.failing = map[string]string{}
	}
	h.failing[project] = detail
	if detail != "" {
		h.Log.Warnf("The root of project %s is not ready: %s", project, detail)
	}
}

// report sends the placement's report unless it is the one sent last.
// purge is the end of the hold of a RELEASED placement, and when a
// DELETED one was deleted, and zero for every other state. pending are the
// project's people with no account on the cluster yet, which only a READY
// placement reports.
func (h *Handlers) report(project string, p Placement, state consolev1.Placement_State, reason consolev1.Placement_Reason, msg string, purge time.Time, pending []string) error {
	if state != consolev1.Placement_STATE_READY {
		pending = nil
	}
	key := fmt.Sprintf("%s/%s/%s/%d/%q", state, reason, msg, purge.Unix(), pending)
	h.mu.Lock()
	defer h.mu.Unlock()
	last, ok := h.sent[project]
	// A report of an older claim than one reported already, such as from
	// the watch while the loop acted on a newer claim, is not sent.
	if ok && (p.Generation < last.generation || (p.Generation == last.generation && key == last.key)) {
		return nil
	}
	r := &consolev1.PlacementReport{
		Placement:           "projects/" + project + "/placements/" + p.Placement,
		PlacementGeneration: p.Generation,
		State:               state,
		Reason:              reason,
		Message:             msg,
		PendingMembers:      pending,
	}
	if !purge.IsZero() {
		r.PurgeTime = timestamppb.New(purge)
	}
	err := h.Reporter.ReportPlacement(r)
	if err != nil {
		return err
	}
	if h.sent == nil {
		h.sent = map[string]sentReport{}
	}
	h.sent[project] = sentReport{generation: p.Generation, key: key}
	return nil
}

// verify verifies a record for this cluster, of one of purposes.
func (h *Handlers) verify(record string, purposes ...delegation.Purpose) (delegation.Claims, error) {
	return delegation.Verify(record, h.Keys, delegation.VerifyOptions{
		Issuer: h.Issuer, Audience: h.Audience, Purposes: purposes, Now: h.now(),
	})
}

// drop answers a record that does not verify, which the broker does not
// act on, with the request id read from its unverified payload, so the
// console can match the answer. One that names no request is logged
// alone.
func (h *Handlers) drop(record string, purpose delegation.Purpose, err error, what string) error {
	h.Log.Warnf("Dropped %s, which does not verify: %v", what, err)
	id := unverifiedRequestID(record)
	if id == "" {
		return nil
	}
	return h.Reporter.Answer(&delegationv1.Answer{
		RequestId: id,
		State:     delegationv1.Answer_STATE_REFUSED,
		Reason:    delegation.Reason(err),
		Message:   wordsDropped,
		Purpose:   purpose.Proto(),
	})
}

// refuseRecord answers a verified record the broker refuses with words, and
// logs detail, which can quote the cluster.
func (h *Handlers) refuseRecord(c delegation.Claims, reason delegationv1.Answer_Reason, words, detail string) error {
	h.Log.Warnf("Refused the %s record %s of project %s: %s: %s", c.Purpose, c.RequestID, c.Project, reason, detail)
	return h.answer(c, delegationv1.Answer_STATE_REFUSED, reason, words)
}

// refuseRest is refuseRecord for an owner change whose stops the broker looked at
// before it refused the rest, so the answer says what became of them.
func (h *Handlers) refuseRest(c delegation.Claims, stopped stopChange, reason delegationv1.Answer_Reason, words, detail string) error {
	h.Log.Warnf("Refused the %s record %s of project %s: %s: %s", c.Purpose, c.RequestID, c.Project, reason, detail)
	a := answerTo(c, delegationv1.Answer_STATE_REFUSED, reason, words)
	stopped.answer(a, c)
	return h.Reporter.Answer(a)
}

// answer answers a verified record.
func (h *Handlers) answer(c delegation.Claims, state delegationv1.Answer_State, reason delegationv1.Answer_Reason, msg string) error {
	return h.Reporter.Answer(answerTo(c, state, reason, msg))
}

// applied answers an owner change that is on the cluster, with the
// capabilities that the cluster holds as enabled by the project's owners, and
// what became of the stops, of the hosts they approved, of which the cluster
// holds held, of the limits they raised, of the shares of the model budget, of the
// paths they opened to programs and of the callers they let in.
func (h *Handlers) applied(c delegation.Claims, msg string, stopped stopChange, enabled []string, hosts hostApprovals, held []string, limits limitRaises, raised map[string]int64, shares modelShares, paths pathApprovals, access accessApprovals) error {
	a := answerTo(c, delegationv1.Answer_STATE_APPLIED, 0, msg)
	stopped.answer(a, c)
	a.EnabledCapabilities = enabled
	hosts.answer(a, c, held)
	limits.answer(a, c, raised)
	shares.answer(a, c)
	paths.answer(a, c)
	access.answer(a, c)
	return h.Reporter.Answer(a)
}

func answerTo(c delegation.Claims, state delegationv1.Answer_State, reason delegationv1.Answer_Reason, msg string) *delegationv1.Answer {
	return &delegationv1.Answer{
		RequestId:           c.RequestID,
		State:               state,
		Reason:              reason,
		Message:             msg,
		Purpose:             c.Purpose.Proto(),
		Object:              c.ObjectRef.Proto(),
		OwnersGeneration:    c.OwnersGeneration,
		PlacementGeneration: c.PlacementGeneration,
	}
}

func (h *Handlers) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

// unverifiedRequestID reads the request id from a record's payload without
// verifying it, so a refusal can name the request. Nothing else of an
// unverified record is believed, and an id that is not a request id is
// none.
func unverifiedRequestID(record string) string {
	var c struct {
		RequestID string `json:"holos_request_id"`
	}
	if !unverifiedPayload(record, &c) || delegation.ValidRequestID(c.RequestID) != nil {
		return ""
	}
	return c.RequestID
}

// unverifiedPayload reads a record's payload into out without verifying it, and
// reports whether it could.
func unverifiedPayload(record string, out any) bool {
	parts := strings.Split(record, ".")
	if len(parts) != 3 {
		return false
	}
	b, err := base64.RawURLEncoding.DecodeString(parts[1])
	return err == nil && json.Unmarshal(b, out) == nil
}
