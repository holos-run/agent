// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package uplink

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"

	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/status"
)

// fakeUplink is a NATS server in operator mode, as the hub's uplink is, with
// one account.
type fakeUplink struct {
	srv      *server.Server
	operator nkeys.KeyPair
	account  nkeys.KeyPair
	resolver *server.MemAccResolver
}

// newUplink starts a fake uplink. A positive maxConns limits the account's
// connections.
func newUplink(t *testing.T, maxConns int64) *fakeUplink {
	t.Helper()
	operator := must(t, nkeys.CreateOperator)
	opub := must(t, operator.PublicKey)
	oc := jwt.NewOperatorClaims(opub)
	if _, err := oc.Encode(operator); err != nil {
		t.Fatal(err)
	}

	account := must(t, nkeys.CreateAccount)
	apub := must(t, account.PublicKey)
	ac := jwt.NewAccountClaims(apub)
	if maxConns > 0 {
		ac.Limits.Conn = maxConns
	}
	ajwt, err := ac.Encode(operator)
	if err != nil {
		t.Fatal(err)
	}
	resolver := &server.MemAccResolver{}
	if err := resolver.Store(apub, ajwt); err != nil {
		t.Fatal(err)
	}

	srv, err := server.NewServer(&server.Options{
		Host:             "127.0.0.1",
		Port:             server.RANDOM_PORT,
		NoLog:            true,
		NoSigs:           true,
		TrustedOperators: []*jwt.OperatorClaims{oc},
		AccountResolver:  resolver,
	})
	if err != nil {
		t.Fatal(err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("the fake uplink did not start")
	}
	t.Cleanup(srv.Shutdown)
	return &fakeUplink{srv: srv, operator: operator, account: account, resolver: resolver}
}

// update signs the account's claims again, as change makes them, and
// pushes them to the uplink, as the console pushes a project's account.
func (u *fakeUplink) update(t *testing.T, change func(*jwt.AccountClaims)) {
	t.Helper()
	ac := jwt.NewAccountClaims(must(t, u.account.PublicKey))
	change(ac)
	ajwt, err := ac.Encode(u.operator)
	if err != nil {
		t.Fatal(err)
	}
	if err := u.resolver.Store(ac.Subject, ajwt); err != nil {
		t.Fatal(err)
	}
	acc, err := u.srv.LookupAccount(ac.Subject)
	if err != nil {
		t.Fatal(err)
	}
	u.srv.UpdateAccountClaims(acc, ac)
}

// userKey returns the public key of the site's NATS user in dir.
func userKey(t *testing.T, dir string) string {
	t.Helper()
	cfg, err := ReadConfig(filepath.Join(dir, layout.ConfigFile))
	if err != nil {
		t.Fatal(err)
	}
	uc, err := jwt.DecodeUserClaims(cfg[NatsJWTKey])
	if err != nil {
		t.Fatal(err)
	}
	return uc.Subject
}

// site returns a configuration directory of a site enrolled with the
// uplink at url, whose user the account signs if signed.
func (u *fakeUplink) site(t *testing.T, url string, signer nkeys.KeyPair) string {
	t.Helper()
	user := must(t, nkeys.CreateUser)
	uc := jwt.NewUserClaims(must(t, user.PublicKey))
	ujwt, err := uc.Encode(signer)
	if err != nil {
		t.Fatal(err)
	}
	seed := must(t, user.Seed)
	dir := t.TempDir()
	conf := fmt.Sprintf("# written by provisioning\nidentity=tax-team\n%s=%s?credentials=%s\n%s=%s\n%s=agent-1\n",
		SourceHostKey, url, filepath.Join(dir, "nats.creds"), NatsJWTKey, ujwt, AgentIDKey)
	write(t, filepath.Join(dir, layout.ConfigFile), conf)
	write(t, filepath.Join(dir, layout.NKeyFile), string(seed))
	return dir
}

func (u *fakeUplink) url() string { return u.srv.ClientURL() }

func TestCheck(t *testing.T) {
	u := newUplink(t, 0)
	dir := u.site(t, u.url(), u.account)
	if err := Check(t.Context(), dir); err != nil {
		t.Fatal(err)
	}
}

func TestCheckUnauthorized(t *testing.T) {
	u := newUplink(t, 0)
	other := must(t, nkeys.CreateAccount)
	dir := u.site(t, u.url(), other)
	wantReason(t, Check(t.Context(), dir), status.UplinkUnauthorized)
}

func TestCheckConnectionLimit(t *testing.T) {
	u := newUplink(t, 1)
	dir := u.site(t, u.url(), u.account)
	if err := Check(t.Context(), dir); err != nil {
		t.Fatal(err)
	}

	// Another site of the account holds its one connection.
	other := u.site(t, u.url(), u.account)
	cfg, err := ReadConfig(filepath.Join(other, layout.ConfigFile))
	if err != nil {
		t.Fatal(err)
	}
	seed, err := os.ReadFile(filepath.Join(other, layout.NKeyFile))
	if err != nil {
		t.Fatal(err)
	}
	nc, err := nats.Connect(u.url(), nats.UserJWTAndSeed(cfg[NatsJWTKey], string(seed)))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	wantReason(t, Check(t.Context(), dir), status.ConnectionLimit)
}

// TestCheckRevoked: the console revokes an agent by revoking its NATS user
// in the project's account. A new connection of the user is refused as an
// authorization violation, as one the uplink never accepted is: the
// Enroller tells them apart.
func TestCheckRevoked(t *testing.T) {
	u := newUplink(t, 0)
	dir := u.site(t, u.url(), u.account)
	if err := Check(t.Context(), dir); err != nil {
		t.Fatal(err)
	}
	key := userKey(t, dir)
	u.update(t, func(ac *jwt.AccountClaims) { ac.RevokeAt(key, time.Now().Add(time.Hour)) })
	wantReason(t, Check(t.Context(), dir), status.UplinkUnauthorized)
}

// TestCheckDeletedProject: the console disables a deleted project's
// account with a connection limit of 0.
func TestCheckDeletedProject(t *testing.T) {
	u := newUplink(t, 0)
	dir := u.site(t, u.url(), u.account)
	u.update(t, func(ac *jwt.AccountClaims) { ac.Limits.Conn = 0 })
	wantReason(t, Check(t.Context(), dir), status.ConnectionLimit)
}

// TestClassify: what the server says to a connection that is open when the
// revocation or the expiry reaches it.
func TestClassify(t *testing.T) {
	tests := map[error]status.Reason{
		nats.ErrAuthRevoked:                                       status.Revoked,
		nats.ErrAuthExpired:                                       status.IdentityExpired,
		nats.ErrAuthorization:                                     status.UplinkUnauthorized,
		nats.ErrMaxAccountConnectionsExceeded:                     status.ConnectionLimit,
		errors.New("nats: user authentication revoked"):           status.Revoked,
		errors.New("nats: User Authentication Expired"):           status.IdentityExpired,
		errors.New("nats: account authentication expired"):        status.UplinkUnauthorized,
		errors.New("maximum account active connections exceeded"): status.ConnectionLimit,
		errors.New("dial tcp: no route to host"):                  status.UplinkUnreachable,
	}
	for err, want := range tests {
		if got := classify(err); got != want {
			t.Errorf("classify(%v) = %s, want %s", err, got, want)
		}
	}
}

func TestCheckUnreachable(t *testing.T) {
	u := newUplink(t, 0)
	dir := u.site(t, "nats://"+closedAddr(t), u.account)
	wantReason(t, Check(t.Context(), dir), status.UplinkUnreachable)
}

func TestCheckCAUntrusted(t *testing.T) {
	ts := tlsServer(t)
	u := newUplink(t, 0)
	dir := u.site(t, "wss://"+ts.Listener.Addr().String(), u.account)
	wantReason(t, Check(t.Context(), dir), status.CAUntrusted)
}

func TestCheckNotEnrolled(t *testing.T) {
	dir := t.TempDir()
	if err := Check(t.Context(), dir); err == nil {
		t.Fatal("checked a site with no configuration")
	}
	write(t, filepath.Join(dir, layout.ConfigFile), "identity=x\n")
	if err := Check(t.Context(), dir); err == nil || !strings.Contains(err.Error(), SourceHostKey) {
		t.Fatalf("got %v, want an error naming %s", err, SourceHostKey)
	}
}

// TestCheckUnreadable: the site's own files that cannot be read are not an
// uplink that does not answer.
func TestCheckUnreadable(t *testing.T) {
	wantReason(t, Check(t.Context(), t.TempDir()), status.IdentityUnreadable)

	u := newUplink(t, 0)
	dir := u.site(t, u.url(), u.account)
	if err := os.Remove(filepath.Join(dir, layout.NKeyFile)); err != nil {
		t.Fatal(err)
	}
	wantReason(t, Check(t.Context(), dir), status.IdentityUnreadable)

	creds := t.TempDir()
	write(t, filepath.Join(creds, layout.ConfigFile), SourceHostKey+"="+u.url()+"?credentials="+filepath.Join(creds, "missing.creds")+"\n")
	wantReason(t, Check(t.Context(), creds), status.IdentityUnreadable)
	if _, err := UserJWT(creds); err == nil {
		t.Fatal("read a user JWT from a credentials file that is not there")
	}
}

func TestCheckRefusesAnonymous(t *testing.T) {
	u := newUplink(t, 0)
	dir := t.TempDir()
	write(t, filepath.Join(dir, layout.ConfigFile), SourceHostKey+"="+u.url()+"\n")
	if err := Check(t.Context(), dir); err == nil || !strings.Contains(err.Error(), "no credentials") {
		t.Fatalf("got %v, want a refusal to connect with no credentials", err)
	}
}

func TestDialCertificateInvalid(t *testing.T) {
	ts := tlsServer(t)
	rootCAs = ts.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	defer func() { rootCAs = nil }()
	// The test server's certificate is for example.com and 127.0.0.1, not
	// localhost.
	_, port, err := net.SplitHostPort(ts.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	wantReason(t, Dial(t.Context(), "wss://localhost:"+port), status.CertificateInvalid)
}

func TestRedact(t *testing.T) {
	tests := map[string]string{
		"wss://u:443?credentials=/var/lib/holos-agent/nats.creds": "wss://u:443",
		"nats://user:secret@broker:4222":                          "nats://user@broker:4222",
		"%":                                                       "<not a URL>",
	}
	for in, want := range tests {
		if got := Redact(in); got != want {
			t.Errorf("Redact(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestDial(t *testing.T) {
	ts := tlsServer(t)
	addr := ts.Listener.Addr().String()

	wantReason(t, Dial(t.Context(), "wss://"+addr), status.CAUntrusted)
	wantReason(t, Dial(t.Context(), "wss://"+closedAddr(t)), status.UplinkUnreachable)
	wantReason(t, Dial(t.Context(), "wss://enroll.invalid:443"), status.UplinkUnreachable)

	// A nats URL is a TCP connection: the server's TLS starts later.
	if err := Dial(t.Context(), "nats://"+addr); err != nil {
		t.Fatal(err)
	}
	if err := Dial(t.Context(), addr); err != nil {
		t.Fatal(err)
	}

	rootCAs = ts.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	defer func() { rootCAs = nil }()
	if err := Dial(t.Context(), "wss://"+addr); err != nil {
		t.Fatal(err)
	}
}

func TestDialTimeout(t *testing.T) {
	// A listener that never accepts makes the TLS handshake wait.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	wantReason(t, Dial(ctx, "wss://"+l.Addr().String()), status.UplinkUnreachable)
}

func TestHostPort(t *testing.T) {
	tests := []struct {
		in         string
		host, port string
		tls, err   bool
	}{
		{in: "wss://enroll.holos.build:443", host: "enroll.holos.build", port: "443", tls: true},
		{in: "wss://enroll.holos.build", host: "enroll.holos.build", port: "443", tls: true},
		{in: "tls://broker:4443", host: "broker", port: "4443", tls: true},
		{in: "nats://broker", host: "broker", port: "4222"},
		{in: "broker:4222", host: "broker", port: "4222"},
		{in: "ftp://broker", err: true},
		{in: "://", err: true},
	}
	for _, tt := range tests {
		host, port, useTLS, err := hostPort(tt.in)
		if (err != nil) != tt.err || host != tt.host || port != tt.port || useTLS != tt.tls {
			t.Errorf("hostPort(%q) = %q, %q, %v, %v", tt.in, host, port, useTLS, err)
		}
	}
}

func TestReadConfig(t *testing.T) {
	name := filepath.Join(t.TempDir(), layout.ConfigFile)
	write(t, name, "# comment\n\nplugin.holos.agent_id = agent-1\nnot a setting\nmachine_room.source.host=wss://u:443?credentials=/x\n"+
		"plugin.holos.organization=acme\nplugin.holos.project=tax\n")
	cfg, err := ReadConfig(name)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AgentID() != "agent-1" || cfg[SourceHostKey] != "wss://u:443?credentials=/x" ||
		cfg.Organization() != "acme" || cfg.Project() != "tax" || len(cfg) != 4 {
		t.Fatalf("got %v", cfg)
	}
}

func TestReasonOf(t *testing.T) {
	err := fmt.Errorf("wrapped: %w", &Error{Reason: status.CAUntrusted, Err: errors.New("x")})
	if got := ReasonOf(err); got != status.CAUntrusted {
		t.Fatalf("got %s", got)
	}
	if got := ReasonOf(errors.New("other")); got != status.UplinkUnreachable {
		t.Fatalf("got %s", got)
	}
}

func wantReason(t *testing.T, err error, want status.Reason) {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("got %v, want an *Error with reason %s", err, want)
	}
	if e.Reason != want {
		t.Fatalf("got reason %s (%v), want %s", e.Reason, err, want)
	}
}

// tlsServer starts a TLS server whose certificate no system CA signs.
func tlsServer(t *testing.T) *httptest.Server {
	t.Helper()
	ts := httptest.NewUnstartedServer(http.NotFoundHandler())
	ts.Config.ErrorLog = log.New(io.Discard, "", 0)
	ts.StartTLS()
	t.Cleanup(ts.Close)
	return ts
}

// closedAddr returns an address nothing listens on.
func closedAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func must[T any](t *testing.T, f func() (T, error)) T {
	t.Helper()
	v, err := f()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func write(t *testing.T, name, content string) {
	t.Helper()
	if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}
