// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package enroll enrolls the site from the provisioning Secret that the
// Holos console's one-time install URL serves.
//
// The agent calls Prepare before it runs Machine Room, and Supervise beside
// it while Machine Room runs.
//
// Prepare returns once Machine Room can start. With no identity in the
// configuration directory, it waits without limit for the Secret
// holos-agent-provisioning, checks its token's expiry and that the token's
// enroll address answers, and writes the token to provisioning.jwt, from
// which Machine Room enrolls. With an identity and a Secret holding a token
// the site has not used, it moves the identity aside, the site's NATS key,
// its autonomous agents and Machine Room's data included, and enrolls with
// the token: that is the remedy for a revoked, expired or half enrolled
// site. If the uplink has not accepted the new identity by the token's
// expiry, or MaxEnrollTime after the agent wrote the token if sooner, the
// identity moved aside is put back, and the token is not tried again.
//
// Supervise finishes an enrollment: once the site's own credentials
// connect to the uplink, it deletes the Secret, provisioning.jwt and the
// identity moved aside, and records the token as used. It says
// ProvisioningFailed if the token expires before Machine Room enrolled. It
// returns ErrRestart when the agent must start again: a new token arrived
// whose enroll address answers, or a previous identity is to be put back.
//
// Once the site enrolled, Supervise probes the uplink each ProbeInterval:
// it connects as the site, with the site's own credentials, and closes the
// connection. That sets UplinkConnected, and the site's identity's expiry
// sets IdentityValid.
//
// # Conditions
//
// The Enroller sets the conditions Enrolled, UplinkConnected and
// IdentityValid of its status.Writer, which logs them and writes them to
// the ConfigMap holos-agent-status.
//
// # The volume
//
// The agent keeps its own record, enrollment.json, beside Machine Room's
// files. Its enrolling field is the id of the token in provisioning.jwt
// while the uplink has not confirmed the enrollment, and its used field the
// ids of the tokens the site enrolled with. The agent moves an old identity
// aside before it records a new token as enrolling, so an identity in the
// directory while enrolling is set is one Machine Room enrolled with that
// token. That is what the agent finds when Machine Room, having enrolled,
// starts its own process again with syscall.Exec: it runs the identity, and
// does not enroll again with the token still in the Secret.
//
// The identity moved aside is in .holos-agent-previous of the
// configuration directory, and Machine Room's data in .holos-agent-previous
// of the data directory. Only the last identity the uplink confirmed is
// kept there.
//
// # Renewal
//
// The site's identity expires, and the console renews it before: it writes a
// renewal token to the site's bucket, which package renew keeps in
// renewal.jwt with Offer. An owner may also apply one as the Secret, for a
// site that was off past its expiry. Prepare enrolls with it as with a new
// token, but sets aside only what a renewal replaces: the site keeps its NATS
// key and its name, so the console answers with the same agent or broker, and
// its data. If the uplink has not accepted the new identity in time, the one
// set aside is put back, as for any enrollment, IdentityValid says
// RenewalFailed, and the console, which still sees the old expiry, writes
// another token.
package enroll

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/sirupsen/logrus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/status"
	"github.com/holos-run/agent/internal/uplink"
)

// The intervals an Enroller uses when its own are not set.
const (
	DefaultPollInterval  = 10 * time.Second
	DefaultLogInterval   = status.DefaultLogInterval
	DefaultProbeInterval = time.Minute
)

// MaxEnrollTime bounds an enrollment over an identity moved aside: if the
// uplink has not accepted the new identity this long after the agent wrote
// the token, or by the token's expiry if sooner, the agent puts the previous
// identity back. A token whose expiry is far off, or a new identity the
// uplink refuses, cannot keep a working site down longer.
const MaxEnrollTime = 15 * time.Minute

// ErrRestart is what Supervise returns when the agent must start again,
// as a new process, so Prepare decides with what Machine Room runs.
var ErrRestart = errors.New("the agent must start again")

// Enroller enrolls the site in one namespace.
type Enroller struct {
	// ConfigDir is Machine Room's configuration directory.
	ConfigDir string
	// DataDir is Machine Room's data directory, layout.DataDir if empty.
	DataDir string
	// Namespace is the site's namespace, which holds the Secret.
	Namespace string
	// SecretName is the name of the provisioning Secret. The package's
	// SecretName, the project agent's, if empty.
	SecretName string
	// Client reads and deletes the Secret.
	Client kubernetes.Interface
	// Log is where the Enroller logs.
	Log *logrus.Entry
	// Status holds the conditions the Enroller sets. If nil, the Enroller
	// makes one that only logs, with its LogInterval and Now. The Enroller
	// sets Reporting only if Status holds it.
	Status *status.Writer

	// PollInterval is how often to read the Secret and look at the
	// directory. DefaultPollInterval if not positive.
	PollInterval time.Duration
	// LogInterval is how often the Status the Enroller makes logs again a
	// condition that has not changed. DefaultLogInterval if not positive.
	LogInterval time.Duration
	// ProbeInterval is how often to probe the uplink once the site
	// enrolled. DefaultProbeInterval if not positive.
	ProbeInterval time.Duration

	// Now returns the time. time.Now if nil.
	Now func() time.Time
	// Dial checks an enroll address. uplink.Dial if nil.
	Dial func(ctx context.Context, address string) error
	// Check connects to the uplink as the site. uplink.Check if nil.
	Check func(ctx context.Context, configDir string) error

	noted  string
	probed time.Time
	// natsExpiry is when the site's NATS user JWT expires, as last read.
	natsExpiry time.Time
	// failures and violations count the failed probes, and the
	// authorization violations, in a row.
	failures, violations int
}

// Prepare returns nil once Machine Room can start: the configuration
// directory holds an identity the agent keeps, or a provisioning token it
// wrote from the Secret. It waits without limit, and returns the context's
// error if the context ends first.
func (e *Enroller) Prepare(ctx context.Context) error {
	if err := e.vol().sweep(); err != nil {
		return fmt.Errorf("clean up the configuration directory: %w", err)
	}
	for {
		done, err := e.prepare(ctx)
		if err != nil || done {
			return err
		}
		if err := e.sleep(ctx); err != nil {
			return err
		}
	}
}

func (e *Enroller) prepare(ctx context.Context) (bool, error) {
	e.status().Touch()
	v := e.vol()
	st, err := v.readState()
	if err != nil {
		return false, err
	}
	identity, err := v.hasIdentity()
	if err != nil {
		return false, err
	}
	backup, err := v.hasBackup()
	if err != nil {
		return false, err
	}

	// An enrollment over an identity that did not finish in time, or a
	// restore that stopped half way: put the identity back. The failed
	// identity's configuration goes first, then the record, so a restore
	// stopped half way never leaves the previous identity recorded as
	// enrolled with the failed token.
	if backup && ((!identity && st.Enrolling == "") || (st.Enrolling != "" && e.givenUp(st))) {
		id := st.Enrolling
		if err := removeAll(v.path(layout.ConfigFile)); err != nil {
			return false, err
		}
		renewing := st.Renewing
		st.markFailed(e.now())
		if err := v.writeState(st); err != nil {
			return false, err
		}
		if err := v.restore(); err != nil {
			return false, fmt.Errorf("put the previous identity back: %w", err)
		}
		if renewing {
			e.Log.Warnf("Renewal with token %s did not finish in time; put back the identity the site had before", orNone(id))
		} else {
			e.report(status.False, status.ProvisioningFailed,
				fmt.Sprintf("enrollment with token %s did not finish in time; put back the identity the site had before", orNone(id)))
		}
		identity, backup = true, false
	}

	tok, tokErr := e.nextToken(ctx, st)
	apiErr := tokErr != nil && !errors.Is(tokErr, errInvalidToken)

	if identity {
		e.checkIdentity()
	} else {
		e.notEnrolled()
	}
	if identity {
		// An identity the uplink confirmed, or put back, supersedes any
		// older one left aside.
		if backup && st.Enrolling == "" {
			if err := v.dropBackup(); err != nil {
				return false, err
			}
			backup = false
		}
		if apiErr {
			// The Secret can wait: a later token is Supervise's.
			e.Log.Warnf("Could not read the provisioning Secret; starting with the identity in %s: %v", e.ConfigDir, tokErr)
			e.reportIdentity(st)
			return true, nil
		}
		if !e.isNew(st, tok, tokErr) {
			if st.Enrolling == "" {
				if err := removeAll(v.path(layout.TokenFile)); err != nil {
					return false, err
				}
				e.Log.Infof("Starting with the identity in %s", e.ConfigDir)
			} else {
				e.Log.Infof("Starting with the identity in %s, enrolled with token %s; the uplink has not confirmed it yet", e.ConfigDir, st.Enrolling)
			}
			e.reportIdentity(st)
			return true, nil
		}
		if tok.Expired(e.now()) {
			e.note(tok.SecretVersion, status.ProvisioningTokenExpired,
				fmt.Sprintf("token %s in the Secret %s expired at %s; keeping the site's identity", tok.ID, e.secretName(), stamp(tok.Expires)))
			e.reportIdentity(st)
			return true, nil
		}
		// Only an identity the uplink confirmed is worth keeping.
		keep := !backup && st.Enrolling == ""
		if tok.Renewal && !keep {
			// There is no confirmed identity to renew.
			e.reportIdentity(st)
			return true, nil
		}
		e.Log.Infof("%s holds token %s, which the site has not used: enrolling again with it", e.source(tok), tok.ID)
		return e.enroll(ctx, st, tok, keep)
	}

	switch {
	case apiErr:
		e.Log.Warnf("Could not read the provisioning Secret, will try again: %v", tokErr)
		return false, nil
	case tok == nil:
		e.report(status.False, status.ProvisioningTokenMissing,
			fmt.Sprintf("waiting for the Secret %s in namespace %s", e.secretName(), e.Namespace))
		return false, nil
	case tokErr != nil:
		e.report(status.False, status.ProvisioningTokenInvalid, tokErr.Error())
		return false, nil
	case st.IsSpent(tok.ID):
		e.report(status.False, status.ProvisioningTokenInvalid,
			fmt.Sprintf("the site enrolled, or gave up enrolling, with token %s already, and a token is tried once", tok.ID))
		return false, nil
	case tok.Renewal && tok.ID != st.Enrolling:
		e.report(status.False, status.ProvisioningTokenInvalid,
			fmt.Sprintf("token %s renews a site, and this one has no identity to renew: its volume is new, or lost its NATS key", tok.ID))
		return false, nil
	case tok.Expired(e.now()) && tok.ID == st.Enrolling:
		e.report(status.False, status.ProvisioningFailed,
			fmt.Sprintf("token %s expired at %s before enrollment with it finished", tok.ID, stamp(tok.Expires)))
		return false, nil
	case tok.Expired(e.now()):
		e.report(status.False, status.ProvisioningTokenExpired,
			fmt.Sprintf("token %s in the Secret %s expired at %s", tok.ID, e.secretName(), stamp(tok.Expires)))
		return false, nil
	}
	return e.enroll(ctx, st, tok, false)
}

// enroll checks tok's enroll addresses, and writes tok for Machine Room to
// enroll with. A token other than the one being enrolled first moves the
// identity aside, if keep, or else discards what is in the directory.
func (e *Enroller) enroll(ctx context.Context, st State, tok *Token, keep bool) (bool, error) {
	reached, err := e.reach(ctx, tok)
	if err != nil {
		e.report(status.False, uplink.ReasonOf(err), err.Error())
		return false, nil
	}

	v := e.vol()
	if tok.ID != st.Enrolling {
		switch {
		case keep && tok.Renewal:
			if err := v.setAsideToRenew(); err != nil {
				return false, fmt.Errorf("set aside the identity to renew: %w", err)
			}
		case keep:
			if err := v.moveAside(); err != nil {
				return false, fmt.Errorf("move the site's identity aside: %w", err)
			}
		default:
			if err := v.discard(); err != nil {
				return false, fmt.Errorf("discard what an earlier enrollment left: %w", err)
			}
		}
		e.notEnrolled()
		st.Enrolling, st.Started, st.Renewing = tok.ID, e.now(), tok.Renewal
		if err := v.writeState(st); err != nil {
			return false, err
		}
	}
	if err := writeFileAtomic(v.path(layout.TokenFile), []byte(tok.JWT)); err != nil {
		return false, err
	}
	e.Log.Infof("Enrolling with token %s through %s; it expires at %s", tok.ID, uplink.Redact(reached), stamp(tok.Expires))
	e.reportIdentity(st)
	return true, nil
}

// reach returns the first of tok's enroll addresses that answers, or the
// error of the first that did not.
func (e *Enroller) reach(ctx context.Context, tok *Token) (string, error) {
	var first error
	for _, a := range tok.Addresses {
		err := e.dial(ctx, a)
		if err == nil {
			return a, nil
		}
		if first == nil {
			first = err
		}
	}
	return "", first
}

// givenUp reports whether an enrollment over an identity moved aside is to
// be undone: the token can enroll no more, or MaxEnrollTime passed since
// the agent wrote it.
func (e *Enroller) givenUp(st State) bool {
	if e.pendingFailed() {
		return true
	}
	return !st.Started.IsZero() && !e.now().Before(st.Started.Add(MaxEnrollTime))
}

// pendingFailed reports whether the token being enrolled can enroll no
// more: provisioning.jwt is gone, does not parse, or expired.
func (e *Enroller) pendingFailed() bool {
	b, err := os.ReadFile(e.vol().path(layout.TokenFile))
	if err != nil {
		return true
	}
	c, err := parseJWT(string(b))
	if err != nil || c.ExpiresAt == nil {
		return true
	}
	return !e.now().Before(c.ExpiresAt.Time)
}

// isNew reports whether tok is a token to enroll with over an identity:
// one that parses, that the site has not used or given up, and that is not
// the token being enrolled.
func (e *Enroller) isNew(st State, tok *Token, tokErr error) bool {
	return tok != nil && tokErr == nil && !st.IsSpent(tok.ID) && tok.ID != st.Enrolling
}

// Supervise runs beside Machine Room until the context ends, and returns
// nil then. It returns early with ErrRestart when the agent must start
// again, or with an error writing the configuration directory.
func (e *Enroller) Supervise(ctx context.Context) error {
	for {
		if err := e.supervise(ctx); err != nil {
			return err
		}
		if err := e.sleep(ctx); err != nil {
			return nil
		}
	}
}

func (e *Enroller) supervise(ctx context.Context) error {
	e.status().Touch()
	v := e.vol()
	st, err := v.readState()
	if err != nil {
		return err
	}
	identity, err := v.hasIdentity()
	if err != nil {
		return err
	}
	tok, tokErr := e.nextToken(ctx, st)
	switch {
	case tokErr != nil && !errors.Is(tokErr, errInvalidToken):
		e.Log.Warnf("Could not read the provisioning Secret, will try again: %v", tokErr)
		return nil
	case tokErr != nil:
		e.note(tok.SecretVersion, status.ProvisioningTokenInvalid, tokErr.Error())
	case e.isNew(st, tok, tokErr) && tok.Expired(e.now()):
		e.note(tok.SecretVersion, status.ProvisioningTokenExpired,
			fmt.Sprintf("token %s in the Secret %s expired at %s; not enrolling with it", tok.ID, e.secretName(), stamp(tok.Expires)))
	case e.isNew(st, tok, tokErr) && tok.Renewal && (st.Enrolling != "" || !identity):
		// A renewal waits until the identity to renew is confirmed.
	case e.isNew(st, tok, tokErr):
		// A new token whose enroll address does not answer leaves the site
		// as it is.
		if _, err := e.reach(ctx, tok); err != nil {
			e.note(tok.SecretVersion, uplink.ReasonOf(err), fmt.Sprintf("not enrolling with token %s: %v", tok.ID, err))
			return nil
		}
		e.Log.Infof("%s holds a new token %s: starting again to enroll with it", e.source(tok), tok.ID)
		return ErrRestart
	}

	if identity {
		e.checkIdentity()
		if e.status().Get(status.UplinkConnected).Reason == status.NotEnrolled {
			e.status().Set(status.Condition{Type: status.UplinkConnected, Status: status.Unknown, Reason: status.Starting,
				Message: "the agent has not probed the uplink yet"})
		}
		// The usage reporter may have set Reporting already: only a
		// Reporting still NotEnrolled becomes Starting.
		e.status().SetIf(status.NotEnrolled, status.Condition{Type: status.Reporting, Status: status.Unknown,
			Reason: status.Starting, Message: "the agent has not sent a usage report yet"})
	}
	switch {
	case st.Enrolling != "" && identity:
		err := e.check(ctx)
		e.reportUplink(err, false)
		if err == nil {
			// The check is the first probe.
			e.probed = e.now()
			return e.finish(ctx, st, tok)
		}
		e.report(status.False, e.uplinkReason(err, false), "enrolled, but the site's connection to the uplink failed: "+err.Error())
		return e.giveUp(st, "the uplink did not accept the new identity in time")
	case st.Enrolling != "" && e.pendingFailed():
		e.report(status.False, status.ProvisioningFailed,
			fmt.Sprintf("token %s expired before enrollment with it finished", st.Enrolling))
		return e.giveUp(st, "")
	case st.Enrolling != "":
		return e.giveUp(st, "enrollment did not finish in time")
	case tok != nil && tokErr == nil && !tok.file && st.IsUsed(tok.ID) && identity:
		e.Log.Infof("The Secret %s holds token %s, which the site used already: deleting the Secret", e.secretName(), tok.ID)
		e.deleteSecret(ctx, tok)
	}
	if st.Enrolling == "" && identity {
		e.reportIdentity(st)
		e.probe(ctx)
	}
	return nil
}

// probe connects to the uplink as the site, if ProbeInterval passed since
// it last did, and sets UplinkConnected from what happened.
func (e *Enroller) probe(ctx context.Context) {
	now := e.now()
	if !e.probed.IsZero() && now.Sub(e.probed) < positive(e.ProbeInterval, DefaultProbeInterval) {
		return
	}
	e.probed = now
	e.reportUplink(e.check(ctx), true)
}

// How many failed probes in a row make UplinkConnected False, so one
// dropped connection does not. Credentials the uplink accepted before take
// more authorization violations in a row to be called Revoked.
const (
	failuresBeforeFalse     = 2
	violationsBeforeRevoked = 3
)

// reportUplink sets UplinkConnected from the error of a connection to the
// uplink as the site. accepted says whether the uplink accepted the site's
// credentials before. Until enough probes fail in a row, the condition
// keeps its status and reason, and its message says so.
func (e *Enroller) reportUplink(err error, accepted bool) {
	if err == nil {
		e.failures, e.violations = 0, 0
		e.status().Set(status.Condition{Type: status.UplinkConnected, Status: status.True, Reason: status.Connected,
			Message: "the site connected to the uplink with its own credentials"})
		return
	}
	e.failures++
	if uplink.IsAuthorizationViolation(err) {
		e.violations++
	} else {
		e.violations = 0
	}
	r := e.uplinkReason(err, accepted)
	n, need := e.failures, failuresBeforeFalse
	if r == status.Revoked && uplink.ReasonOf(err) != status.Revoked {
		n, need = e.violations, violationsBeforeRevoked
	}
	if n < need {
		prev := e.status().Get(status.UplinkConnected)
		e.status().Set(status.Condition{Type: prev.Type, Status: prev.Status, Reason: prev.Reason,
			Message: fmt.Sprintf("%d probe(s) of the uplink failed in a row, of %d before the agent says %s: %v", n, need, r, err)})
		return
	}
	c := status.Condition{Type: status.UplinkConnected, Status: status.False, Reason: r, Message: err.Error()}
	if r == status.IdentityUnreadable {
		c.Status = status.Unknown
	}
	e.status().Set(c)
}

// uplinkReason returns the reason of a failed connection to the uplink as
// the site. The uplink refuses a new connection with an authorization
// violation whether it never accepted the credentials, revoked them, or
// they expired, so the agent tells them apart by what it knows: a NATS user
// JWT that expired is IdentityExpired, and credentials the uplink accepted
// before are Revoked.
func (e *Enroller) uplinkReason(err error, accepted bool) status.Reason {
	r := uplink.ReasonOf(err)
	if r != status.UplinkUnauthorized || !uplink.IsAuthorizationViolation(err) {
		return r
	}
	switch {
	case !e.natsExpiry.IsZero() && !e.now().Before(e.natsExpiry):
		return status.IdentityExpired
	case accepted:
		return status.Revoked
	}
	return r
}

// notEnrolled sets UplinkConnected, Reporting and IdentityValid for a site
// with no identity.
func (e *Enroller) notEnrolled() {
	for _, t := range []status.ConditionType{status.UplinkConnected, status.Reporting, status.IdentityValid} {
		if t == status.Reporting && !e.status().Has(t) {
			continue
		}
		e.status().Set(status.Condition{Type: t, Status: status.Unknown, Reason: status.NotEnrolled,
			Message: "the site has not enrolled; Enrolled says why"})
	}
}

// checkIdentity sets IdentityValid from the expiry of the site's identity.
func (e *Enroller) checkIdentity() {
	c := status.Condition{Type: status.IdentityValid}
	exp, err := IdentityExpiry(e.ConfigDir)
	// The state says whether the last renewal failed; a state that cannot be
	// read is Supervise's to report.
	st, _ := e.vol().readState()
	if natsExp, err := NATSUserExpiry(e.ConfigDir); err == nil {
		e.natsExpiry = natsExp
	}
	now := e.now()
	switch {
	case err != nil:
		c.Status, c.Reason, c.Message = status.Unknown, status.IdentityUnreadable, err.Error()
	case exp.IsZero():
		c.Status, c.Reason, c.Message = status.True, status.Valid, "the site's identity does not expire"
	case !now.Before(exp):
		c.Status, c.Reason, c.Message = status.False, status.IdentityExpired, "the site's identity expired at "+stamp(exp)
	case !st.RenewalFailed.IsZero():
		c.Status, c.Reason, c.Message = status.True, status.RenewalFailed,
			fmt.Sprintf("the site's identity expires at %s, and its renewal at %s failed; the site runs on the identity it had", stamp(exp), stamp(st.RenewalFailed))
	case exp.Sub(now) < status.ExpiringWithin:
		c.Status, c.Reason, c.Message = status.True, status.IdentityExpiring, "the site's identity expires at "+stamp(exp)
	default:
		c.Status, c.Reason, c.Message = status.True, status.Valid, "the site's identity is valid until "+stamp(exp)
	}
	e.status().Set(c)
}

// reportIdentity sets Enrolled for a site that has an identity: True if
// the uplink accepted it, and Enrolling while it has not.
func (e *Enroller) reportIdentity(st State) {
	if st.Enrolling != "" {
		e.report(status.False, status.Enrolling,
			fmt.Sprintf("Machine Room is enrolling with token %s; the uplink has not accepted the site yet", st.Enrolling))
		return
	}
	id := "an earlier token"
	if n := len(st.Used); n > 0 {
		id = "token " + st.Used[n-1]
	}
	e.report(status.True, status.Provisioned, fmt.Sprintf("enrolled with %s, and the uplink accepted the site", id))
}

// giveUp returns ErrRestart, so Prepare puts the previous identity back, if
// there is one and the enrollment over it has given up.
func (e *Enroller) giveUp(st State, why string) error {
	backup, err := e.vol().hasBackup()
	if err != nil || !backup || !e.givenUp(st) {
		return err
	}
	if why != "" {
		if st.Renewing {
			e.Log.Warnf("Renewal with token %s failed: %s", st.Enrolling, why)
		} else {
			e.report(status.False, status.ProvisioningFailed, fmt.Sprintf("token %s: %s", st.Enrolling, why))
		}
	}
	e.Log.Info("Starting again to put back the identity the site had before")
	return ErrRestart
}

// finish records the enrolling token as used, once the site reached the
// uplink with the credentials it enrolled with.
func (e *Enroller) finish(ctx context.Context, st State, tok *Token) error {
	v := e.vol()
	id := st.Enrolling
	// The previous identity goes first: with it gone, nothing undoes the
	// new one.
	if err := v.dropBackup(); err != nil {
		return err
	}
	if tok != nil && tok.ID == id && !tok.file {
		e.deleteSecret(ctx, tok)
	}
	if err := removeAll(v.path(layout.RenewalFile)); err != nil {
		return err
	}
	if err := removeAll(v.path(layout.TokenFile)); err != nil {
		return err
	}
	st.markUsed(id)
	if err := v.writeState(st); err != nil {
		return err
	}
	e.reportIdentity(st)
	return nil
}

// deleteSecret deletes the Secret tok came from, as it was read, and not
// one applied or changed since.
func (e *Enroller) deleteSecret(ctx context.Context, tok *Token) {
	opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &tok.SecretUID, ResourceVersion: &tok.SecretVersion}}
	err := e.Client.CoreV1().Secrets(e.Namespace).Delete(ctx, e.secretName(), opts)
	switch {
	case err == nil, apierrors.IsNotFound(err):
	case apierrors.IsConflict(err):
		e.Log.Infof("Not deleting the Secret %s: it changed since the agent read it", e.secretName())
	default:
		e.Log.Warnf("Could not delete the Secret %s, will try again: %v", e.secretName(), err)
	}
}

// note logs, once for each version of the Secret and reason, why the agent
// does not enroll with the Secret's token while it runs.
func (e *Enroller) note(version string, r status.Reason, msg string) {
	key := version + "/" + string(r)
	if key == e.noted {
		return
	}
	e.noted = key
	e.Log.WithField("reason", r).Warnf("%s: %s. Remedy: %s", r, msg, e.status().Remedy(r))
}

// report sets the Enrolled condition, which the Status logs with its
// remedy.
func (e *Enroller) report(s status.ConditionStatus, r status.Reason, msg string) {
	e.status().Set(status.Condition{Type: status.Enrolled, Status: s, Reason: r, Message: msg})
}

// Condition returns the Enrolled condition the Enroller last reported.
func (e *Enroller) Condition() status.Condition { return e.status().Get(status.Enrolled) }

// status returns the Enroller's Status, which it makes if it has none.
func (e *Enroller) status() *status.Writer {
	if e.Status == nil {
		e.Status = status.NewWriter(nil, e.Namespace, e.Log)
		e.Status.LogInterval = e.LogInterval
		e.Status.Now = e.Now
	}
	return e.Status
}

func (e *Enroller) vol() volume {
	data := e.DataDir
	if data == "" {
		data = layout.DataDir
	}
	return volume{config: e.ConfigDir, data: data}
}

// secretName returns the name of the provisioning Secret.
func (e *Enroller) secretName() string {
	if e.SecretName != "" {
		return e.SecretName
	}
	return SecretName
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339) }

func orNone(id string) string {
	if id == "" {
		return "(none recorded)"
	}
	return id
}

func (e *Enroller) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now()
}

func (e *Enroller) dial(ctx context.Context, address string) error {
	if e.Dial != nil {
		return e.Dial(ctx, address)
	}
	return uplink.Dial(ctx, address)
}

func (e *Enroller) check(ctx context.Context) error {
	if e.Check != nil {
		return e.Check(ctx, e.ConfigDir)
	}
	return uplink.Check(ctx, e.ConfigDir)
}

func (e *Enroller) sleep(ctx context.Context) error {
	t := time.NewTimer(positive(e.PollInterval, DefaultPollInterval))
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func positive(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}
