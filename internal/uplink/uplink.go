// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package uplink checks that the site reaches Holos: that the enroll
// address of a provisioning token answers, and that the site's own
// credentials connect to the uplink it enrolled with.
//
// Each check makes one short connection and closes it. A failed check
// returns an *Error, whose Reason says what failed in a way a person can act
// on: no route, a TLS certificate from a CA the agent does not trust,
// credentials the uplink refuses, or a connection limit.
package uplink

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/status"
)

// The keys of Machine Room's configuration file that the checks read.
// Enrollment writes them.
const (
	// SourceHostKey is the uplink's URL. Its query may name the site's NATS
	// credentials file, as credentials=<path>.
	SourceHostKey = "machine_room.source.host"
	// NatsJWTKey is the site's NATS user JWT.
	NatsJWTKey = "machine_room.source.nats_jwt"
	// AgentIDKey is the console's id of the site's agent.
	AgentIDKey = "plugin.holos.agent_id"
)

// DefaultTimeout bounds one check when its context has no deadline.
const DefaultTimeout = 10 * time.Second

// rootCAs is the pool the checks verify TLS certificates with. Nil is the
// system's, which reads SSL_CERT_DIR. Tests set it.
var rootCAs *x509.CertPool

// Error is a failed check.
type Error struct {
	Reason status.Reason
	Err    error
}

func (e *Error) Error() string { return fmt.Sprintf("%s: %v", e.Reason, e.Err) }
func (e *Error) Unwrap() error { return e.Err }

// ReasonOf returns the reason of err if it is or wraps an *Error, and
// UplinkUnreachable otherwise.
func ReasonOf(err error) status.Reason {
	if e, ok := errors.AsType[*Error](err); ok {
		return e.Reason
	}
	return status.UplinkUnreachable
}

// Config is Machine Room's configuration file: key=value lines, and
// comments that start with #.
type Config map[string]string

// ReadConfig reads the configuration file name.
func ReadConfig(name string) (Config, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	c := Config{}
	s := bufio.NewScanner(f)
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		c[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	if err := s.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	return c, nil
}

// AgentID returns the console's id of the site's agent, or "" if
// enrollment did not set one.
func (c Config) AgentID() string { return c[AgentIDKey] }

// Check connects to the uplink named in the configuration file in
// configDir, as the site, and closes the connection. It returns nil if the
// uplink accepted the site.
func Check(ctx context.Context, configDir string) error {
	cfg, err := ReadConfig(filepath.Join(configDir, layout.ConfigFile))
	if err != nil {
		return fmt.Errorf("read the enrolled configuration: %w", err)
	}
	raw := cfg[SourceHostKey]
	if raw == "" {
		return fmt.Errorf("the enrolled configuration has no %s", SourceHostKey)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%s does not parse as a URL", SourceHostKey)
	}
	creds := u.Query().Get("credentials")
	u.RawQuery = ""

	opts := []nats.Option{
		nats.Name("holos-agent uplink check"),
		nats.Timeout(timeout(ctx)),
		nats.NoReconnect(),
	}
	if rootCAs != nil {
		opts = append(opts, nats.Secure(&tls.Config{RootCAs: rootCAs, MinVersion: tls.VersionTLS12}))
	}
	switch jwt := cfg[NatsJWTKey]; {
	case jwt != "":
		seed, err := os.ReadFile(filepath.Join(configDir, layout.NKeyFile))
		if err != nil {
			return fmt.Errorf("read the site's NATS key: %w", err)
		}
		opts = append(opts, nats.UserJWTAndSeed(jwt, strings.TrimSpace(string(seed))))
	case creds != "":
		opts = append(opts, nats.UserCredentials(creds))
	default:
		// A connection with no credentials says nothing of the site's.
		return fmt.Errorf("the enrolled configuration has no %s and %s names no credentials", NatsJWTKey, SourceHostKey)
	}

	nc, err := nats.Connect(u.String(), opts...)
	if err != nil {
		return &Error{Reason: classify(err), Err: fmt.Errorf("connect to the uplink %s: %w", Redact(u.String()), err)}
	}
	// Ask the uplink to answer once, so a refusal it sends after the
	// handshake is seen too.
	err = nc.FlushTimeout(timeout(ctx))
	if err == nil {
		err = nc.LastError()
	}
	nc.Close()
	if err != nil {
		return &Error{Reason: classify(err), Err: fmt.Errorf("the uplink %s: %w", Redact(u.String()), err)}
	}
	return nil
}

// Dial checks that address, a broker URL of a provisioning token such as
// wss://enroll.holos.build:443, answers. For a URL whose scheme is TLS from
// the start (wss, https, tls) it makes a TLS handshake that verifies the
// server's certificate; for any other, such as nats, whose TLS starts
// after the server speaks, a TCP connection.
func Dial(ctx context.Context, address string) error {
	host, port, useTLS, err := hostPort(address)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout(ctx))
	defer cancel()
	addr := net.JoinHostPort(host, port)
	var conn net.Conn
	if useTLS {
		d := tls.Dialer{Config: &tls.Config{ServerName: host, RootCAs: rootCAs, MinVersion: tls.VersionTLS12}}
		conn, err = d.DialContext(ctx, "tcp", addr)
	} else {
		var d net.Dialer
		conn, err = d.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return &Error{Reason: classify(err), Err: fmt.Errorf("connect to %s: %w", Redact(address), err)}
	}
	return conn.Close()
}

// Redact returns a URL with no password and no query, which may name a
// credentials file, for an error or a log. A value that is not a URL is
// replaced whole.
func Redact(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<not a URL>"
	}
	if u.User != nil {
		u.User = url.User(u.User.Username())
	}
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

// hostPort returns the host and port of a broker URL, and whether TLS
// starts with the connection.
func hostPort(address string) (host, port string, useTLS bool, err error) {
	u, err := url.Parse(address)
	if err != nil || u.Host == "" {
		// Choria takes host:port with no scheme as nats.
		u, err = url.Parse("nats://" + address)
		if err != nil || u.Host == "" {
			return "", "", false, fmt.Errorf("the address %s is not a URL or host:port", Redact(address))
		}
	}
	defaults := map[string]string{"wss": "443", "https": "443", "tls": "4222", "ws": "80", "http": "80", "nats": "4222"}
	scheme := strings.ToLower(u.Scheme)
	def, ok := defaults[scheme]
	if !ok {
		return "", "", false, fmt.Errorf("the address %s has the scheme %q, which the agent does not know", Redact(address), u.Scheme)
	}
	if u.Hostname() == "" {
		return "", "", false, fmt.Errorf("the address %s names no host", Redact(address))
	}
	port = u.Port()
	if port == "" {
		port = def
	}
	return u.Hostname(), port, scheme == "wss" || scheme == "https" || scheme == "tls", nil
}

// classify returns the reason of a failed connection.
func classify(err error) status.Reason {
	if _, ok := errors.AsType[x509.UnknownAuthorityError](err); ok {
		return status.CAUntrusted
	}
	if _, ok := errors.AsType[x509.SystemRootsError](err); ok {
		return status.CAUntrusted
	}
	if _, ok := errors.AsType[x509.HostnameError](err); ok {
		return status.CertificateInvalid
	}
	if _, ok := errors.AsType[x509.CertificateInvalidError](err); ok {
		return status.CertificateInvalid
	}
	switch {
	case errors.Is(err, nats.ErrAuthorization), errors.Is(err, nats.ErrAuthExpired),
		errors.Is(err, nats.ErrAuthRevoked), errors.Is(err, nats.ErrAccountAuthExpired):
		return status.UplinkUnauthorized
	case errors.Is(err, nats.ErrMaxConnectionsExceeded), errors.Is(err, nats.ErrMaxAccountConnectionsExceeded):
		return status.UplinkConnectionLimit
	}
	// nats.go returns some of the server's refusals during the handshake as
	// plain errors that carry the server's words.
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "authorization violation"), strings.Contains(msg, "authentication expired"),
		strings.Contains(msg, "authentication revoked"):
		return status.UplinkUnauthorized
	case strings.Contains(msg, "maximum connections exceeded"), strings.Contains(msg, "maximum account active connections"):
		return status.UplinkConnectionLimit
	}
	return status.UplinkUnreachable
}

// timeout returns the time left before ctx's deadline, or DefaultTimeout.
func timeout(ctx context.Context) time.Duration {
	if d, ok := ctx.Deadline(); ok {
		if left := time.Until(d); left > 0 {
			return left
		}
		return time.Millisecond
	}
	return DefaultTimeout
}
