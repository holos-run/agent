// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package enroll

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"time"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/layout"
)

// ErrNotDue is why a renewal directive is left alone: the site renewed
// already, or tried its token. The bucket is copied whole at every start, so
// a site reads old directives as a matter of course.
var ErrNotDue = errors.New("the site does not need this renewal")

// Offer keeps the renewal token of the directive d in configDir, for the
// Enroller to enroll again with, and returns its ID. It returns an error that
// wraps ErrNotDue when the identity in configDir expires later than the one d
// is for, or the site tried the token before, and another when d holds no
// token the site can use at now. A token kept already is kept.
func Offer(configDir string, d *consolev1.IdentityRenewalDirective, now time.Time) (string, error) {
	t := &Token{JWT: strings.TrimSpace(d.GetProvisioningJwt())}
	if err := t.parse(); err != nil {
		return "", err
	}
	if !t.Renewal {
		return "", fmt.Errorf("token %s is not a renewal token", t.ID)
	}
	if !d.GetIdentityExpireTime().IsValid() {
		return "", fmt.Errorf("the directive of token %s names no identity_expire_time", t.ID)
	}
	exp, err := IdentityExpiry(configDir)
	if err != nil {
		return "", err
	}
	// The site reports its expiry in whole seconds.
	if want := d.GetIdentityExpireTime().AsTime(); exp.IsZero() || exp.Truncate(time.Second).After(want) {
		return "", fmt.Errorf("%w: token %s renews an identity that expires at %s, and the site's does at %s", ErrNotDue, t.ID, stamp(want), stamp(exp))
	}
	v := volume{config: configDir}
	st, err := v.readState()
	if err != nil {
		return "", err
	}
	if st.IsSpent(t.ID) || st.Enrolling == t.ID {
		return "", fmt.Errorf("%w: it tried token %s already", ErrNotDue, t.ID)
	}
	if t.Expired(now) {
		return "", fmt.Errorf("renewal token %s expired at %s", t.ID, stamp(t.Expires))
	}
	if b, err := os.ReadFile(v.path(layout.RenewalFile)); err == nil && string(b) == t.JWT {
		return t.ID, nil
	}
	return t.ID, writeFileAtomic(v.path(layout.RenewalFile), []byte(t.JWT))
}

// nextToken returns the token to look at: the Secret's when the site has not
// used it, else the renewal token Offer kept, else what the Secret holds, as
// getToken returns it.
func (e *Enroller) nextToken(ctx context.Context, st State) (*Token, error) {
	tok, err := e.getToken(ctx)
	if err != nil && !errors.Is(err, errInvalidToken) || e.isNew(st, tok, err) {
		return tok, err
	}
	r, rerr := e.renewalToken(st)
	if rerr != nil {
		e.Log.Warnf("Could not read the renewal token, leaving it: %v", rerr)
	}
	if r != nil {
		return r, nil
	}
	return tok, err
}

// renewalToken returns the renewal token Offer kept, or nil. One the site
// tried, or that expired or does not parse, is removed.
func (e *Enroller) renewalToken(st State) (*Token, error) {
	name := e.vol().path(layout.RenewalFile)
	b, err := os.ReadFile(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	t := &Token{JWT: strings.TrimSpace(string(b)), file: true}
	if err := t.parse(); err != nil || !t.Renewal || st.IsSpent(t.ID) || (t.Expired(e.now()) && t.ID != st.Enrolling) {
		return nil, removeAll(name)
	}
	return t, nil
}

// source names where t came from, for the log.
func (e *Enroller) source(t *Token) string {
	if t.file {
		return "The site's bucket"
	}
	return "The Secret " + e.secretName()
}
