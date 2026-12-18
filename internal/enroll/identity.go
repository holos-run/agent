// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package enroll

import (
	"fmt"
	"path/filepath"
	"time"

	"github.com/choria-io/tokens"
	natsjwt "github.com/nats-io/jwt/v2"

	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/uplink"
)

// IdentityExpiry returns when the site's identity in configDir expires:
// the earliest of its server JWT's expiry, the expiry of that JWT's issuer,
// and the expiry of its NATS user JWT, read as NATSUserExpiry does. It returns the zero time if none of
// them expires.
func IdentityExpiry(configDir string) (time.Time, error) {
	c, err := tokens.ParseServerTokenFileUnverified(filepath.Join(configDir, layout.JWTFile))
	if err != nil {
		return time.Time{}, fmt.Errorf("read the site's server JWT: %w", err)
	}
	exp := c.ExpireTime()

	natsExp, err := NATSUserExpiry(configDir)
	if err != nil {
		return time.Time{}, err
	}
	if !natsExp.IsZero() && (exp.IsZero() || natsExp.Before(exp)) {
		exp = natsExp
	}
	return exp, nil
}

// NATSUserExpiry returns when the site's NATS user JWT expires, the one the
// uplink checks, or the zero time if it does not expire. The JWT is in the
// configuration file, or in the credentials file its uplink URL names.
func NATSUserExpiry(configDir string) (time.Time, error) {
	raw, err := uplink.UserJWT(configDir)
	if err != nil {
		return time.Time{}, err
	}
	uc, err := natsjwt.DecodeUserClaims(raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("read the site's NATS user JWT: %w", err)
	}
	if uc.Expires <= 0 {
		return time.Time{}, nil
	}
	return time.Unix(uc.Expires, 0), nil
}
