// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package enroll

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/choria-io/tokens"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// The provisioning Secret the console's install URL serves to a project
// agent, and its keys. A broker's Secret has the same keys under another
// name: see Enroller.SecretName.
const (
	SecretName = "holos-agent-provisioning"
	// TokenKey holds the provisioning JWT.
	TokenKey = "token"
	// TokenIDKey holds the console's id of the token, which is the JWT's
	// jti. The agent takes the id from the JWT and refuses a Secret whose
	// token-id differs.
	TokenIDKey = "token-id"
)

// Token is a provisioning token from the provisioning Secret.
type Token struct {
	// ID is the console's id of the token: the JWT's jti.
	ID string
	// JWT is the provisioning JWT.
	JWT string
	// Expires is when the JWT expires.
	Expires time.Time
	// Addresses are the enroll addresses in the JWT, such as
	// wss://enroll.holos.build:443.
	Addresses []string
	// Renewal is true for a token that renews the site's identity: the site
	// enrolls again with the NATS key and the name it has, as the same agent
	// or broker. The console signs it, and says so in the JWT's extension
	// renewal.
	Renewal bool
	// file is true for a token from layout.RenewalFile, not from the Secret.
	file bool
	// SecretUID and SecretVersion are the uid and resourceVersion of the
	// Secret it came from, so the agent deletes that Secret and not one
	// applied since.
	SecretUID     types.UID
	SecretVersion string
}

// Expired reports whether t has expired at now.
func (t *Token) Expired(now time.Time) bool {
	return !now.Before(t.Expires)
}

// errInvalidToken marks a Secret that holds no token the agent can use.
var errInvalidToken = errors.New("invalid provisioning token")

// getToken returns the token in the provisioning Secret, nil if there is no
// Secret, or an error. An error that wraps errInvalidToken says the Secret
// holds no usable token; its *Token still carries the Secret's uid and
// resourceVersion.
func (e *Enroller) getToken(ctx context.Context) (*Token, error) {
	s, err := e.Client.CoreV1().Secrets(e.Namespace).Get(ctx, e.secretName(), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get the Secret %s/%s: %w", e.Namespace, e.secretName(), err)
	}
	return tokenFromSecret(s)
}

// tokenFromSecret reads the token of a provisioning Secret, named in its
// errors by its own name.
func tokenFromSecret(s *corev1.Secret) (*Token, error) {
	name := s.Name
	t := &Token{
		JWT:           strings.TrimSpace(string(s.Data[TokenKey])),
		SecretUID:     s.UID,
		SecretVersion: s.ResourceVersion,
	}
	if t.JWT == "" {
		return t, fmt.Errorf("%w: the Secret %s has no %s", errInvalidToken, name, TokenKey)
	}
	if err := t.parse(); err != nil {
		return t, fmt.Errorf("%w: the Secret %s: %w", errInvalidToken, name, err)
	}
	if id := strings.TrimSpace(string(s.Data[TokenIDKey])); id != "" && id != t.ID {
		return t, fmt.Errorf("%w: the Secret %s has %s %q, but its token's id is %q", errInvalidToken, name, TokenIDKey, id, t.ID)
	}
	return t, nil
}

// parse reads the expiry and the enroll addresses of t's JWT. It does not
// verify the JWT's signature: Machine Room does not before it enrolls, and
// the enroll service does.
func (t *Token) parse() error {
	c, err := parseJWT(t.JWT)
	if err != nil {
		return err
	}
	if c.ID == "" {
		return errors.New("the provisioning token has no id (jti)")
	}
	if c.ExpiresAt == nil {
		return errors.New("the provisioning token has no expiry (exp)")
	}
	t.ID = c.ID
	t.Expires = c.ExpiresAt.Time
	renewal, _ := c.Extensions["renewal"].(string)
	t.Renewal = renewal == "true"
	for a := range strings.SplitSeq(c.URLs, ",") {
		if a = strings.TrimSpace(a); a != "" {
			t.Addresses = append(t.Addresses, a)
		}
	}
	if len(t.Addresses) == 0 {
		return errors.New("the provisioning token names no enroll address")
	}
	return nil
}

func parseJWT(jwt string) (*tokens.ProvisioningClaims, error) {
	c, err := tokens.ParseProvisionTokenUnverified(jwt)
	if err != nil {
		return nil, fmt.Errorf("the provisioning token does not parse: %w", err)
	}
	return c, nil
}
