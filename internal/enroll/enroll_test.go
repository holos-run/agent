// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package enroll

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/choria-io/tokens"
	"github.com/golang-jwt/jwt/v5"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/status"
	"github.com/holos-run/agent/internal/uplink"
)

const namespace = "tax-team"

// start is the fake time of each test.
var start = time.Date(2026, 12, 18, 6, 0, 0, 0, time.UTC)

var secretsResource = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}

// hub is a fake hub: its enroll addresses and its uplink answer as the test
// says.
type hub struct {
	mu       sync.Mutex
	dialErr  error
	checkErr error
	dialed   []string
	checks   int
}

func (h *hub) dial(_ context.Context, address string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.dialed = append(h.dialed, address)
	return h.dialErr
}

func (h *hub) check(_ context.Context, _ string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.checks++
	return h.checkErr
}

// fixture is one agent's volume, its namespace on a fake API server, a fake
// hub and a fake clock.
type fixture struct {
	t       *testing.T
	dir     string
	data    string
	client  *fake.Clientset
	hub     *hub
	now     time.Time
	version int
	getErr  error
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{t: t, dir: t.TempDir(), data: t.TempDir(), client: fake.NewClientset(), hub: &hub{}, now: start}
	// The fake API enforces a delete's preconditions, as the API server
	// does, and fails a get when the test says.
	f.client.PrependReactor("delete", "secrets", func(a k8stesting.Action) (bool, runtime.Object, error) {
		d := a.(k8stesting.DeleteAction)
		p := d.GetDeleteOptions().Preconditions
		if p == nil {
			return false, nil, nil
		}
		obj, err := f.client.Tracker().Get(secretsResource, d.GetNamespace(), d.GetName())
		if err != nil {
			return true, nil, err
		}
		s := obj.(*corev1.Secret)
		if (p.UID != nil && *p.UID != s.UID) || (p.ResourceVersion != nil && *p.ResourceVersion != s.ResourceVersion) {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, d.GetName(), errors.New("precondition failed"))
		}
		return false, nil, nil
	})
	f.client.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		if f.getErr != nil {
			return true, nil, f.getErr
		}
		return false, nil, nil
	})
	return f
}

// enroller returns a new Enroller, as a new process of the agent makes.
func (f *fixture) enroller() (*Enroller, *test.Hook) {
	log, hook := test.NewNullLogger()
	return &Enroller{
		ConfigDir:    f.dir,
		DataDir:      f.data,
		Namespace:    namespace,
		Client:       f.client,
		Log:          logrus.NewEntry(log),
		PollInterval: 5 * time.Millisecond,
		LogInterval:  time.Hour,
		Now:          func() time.Time { return f.now },
		Dial:         f.hub.dial,
		Check:        f.hub.check,
	}, hook
}

// token returns a provisioning JWT of the id that expires after validity
// from the fixture's start, with the enroll address of the hub.
func token(t *testing.T, id string, validity time.Duration) string {
	t.Helper()
	c, err := tokens.NewProvisioningClaims(false, true, "cht", "", "", []string{"wss://enroll.example:443"}, "", "", "", "", "test", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	c.ID = id
	c.IssuedAt = jwt.NewNumericDate(start.Add(-time.Minute))
	c.ExpiresAt = jwt.NewNumericDate(start.Add(validity))
	if validity == 0 {
		c.ExpiresAt = nil
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	s, err := tokens.SignToken(c, key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// apply applies the provisioning Secret of a token, as the install URL's
// Secret is applied, replacing any earlier one.
func (f *fixture) apply(id, jwt string) {
	f.t.Helper()
	ctx := context.Background()
	secrets := f.client.CoreV1().Secrets(namespace)
	_ = secrets.Delete(ctx, SecretName, metav1.DeleteOptions{})
	f.version++
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: SecretName, Namespace: namespace, UID: types.UID("uid-" + id), ResourceVersion: strconv.Itoa(f.version)},
		Data:       map[string][]byte{TokenKey: []byte(jwt), TokenIDKey: []byte(id)},
	}
	if _, err := secrets.Create(ctx, s, metav1.CreateOptions{}); err != nil {
		f.t.Fatal(err)
	}
}

// update changes the Secret in place, as kubectl apply of another token
// with the same name does.
func (f *fixture) update(id, jwt string) {
	f.t.Helper()
	ctx := context.Background()
	secrets := f.client.CoreV1().Secrets(namespace)
	s, err := secrets.Get(ctx, SecretName, metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	f.version++
	s.ResourceVersion = strconv.Itoa(f.version)
	s.Data = map[string][]byte{TokenKey: []byte(jwt), TokenIDKey: []byte(id)}
	if _, err := secrets.Update(ctx, s, metav1.UpdateOptions{}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) secretID() string {
	f.t.Helper()
	f.getErr = nil
	s, err := f.client.CoreV1().Secrets(namespace).Get(context.Background(), SecretName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return ""
	}
	if err != nil {
		f.t.Fatal(err)
	}
	return string(s.Data[TokenIDKey])
}

// enrolled writes the files Machine Room writes when it enrolls and runs,
// with a NATS key of the given content, and its data.
func (f *fixture) enrolled(nkey string) {
	f.t.Helper()
	for name, content := range map[string]string{
		layout.NKeyFile:   nkey,
		layout.SeedFile:   "seed",
		layout.JWTFile:    "server jwt",
		layout.CredsFile:  "creds",
		layout.CAFile:     "ca",
		layout.ConfigFile: "machine_room.source.host=wss://uplink.example:443\n",
	} {
		f.write(name, content)
	}
	if err := os.MkdirAll(filepath.Join(f.dir, layout.MachinesDir), 0o700); err != nil {
		f.t.Fatal(err)
	}
	f.write(filepath.Join(layout.MachinesDir, "m.yaml"), nkey)
	if err := os.MkdirAll(filepath.Join(f.data, "jetstream"), 0o700); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.data, "jetstream", "store"), []byte(nkey), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) write(name, content string) {
	f.t.Helper()
	if err := os.WriteFile(filepath.Join(f.dir, name), []byte(content), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) read(name string) string {
	f.t.Helper()
	return readFile(f.t, filepath.Join(f.dir, name))
}

func (f *fixture) readData(name string) string {
	f.t.Helper()
	return readFile(f.t, filepath.Join(f.data, name))
}

func readFile(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(name)
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(bytes.TrimSpace(b))
}

func (f *fixture) state() State {
	f.t.Helper()
	s, err := volume{config: f.dir}.readState()
	if err != nil {
		f.t.Fatal(err)
	}
	return s
}

func (f *fixture) setState(s State) {
	f.t.Helper()
	if err := (volume{config: f.dir}).writeState(s); err != nil {
		f.t.Fatal(err)
	}
}

// prepare runs one pass of Prepare and returns whether Machine Room may
// start.
func (f *fixture) prepare(e *Enroller) bool {
	f.t.Helper()
	if err := e.vol().sweep(); err != nil {
		f.t.Fatal(err)
	}
	done, err := e.prepare(context.Background())
	if err != nil {
		f.t.Fatal(err)
	}
	return done
}

func (f *fixture) supervise(e *Enroller) error {
	f.t.Helper()
	return e.supervise(context.Background())
}

func (f *fixture) mustSupervise(e *Enroller) {
	f.t.Helper()
	if err := f.supervise(e); err != nil {
		f.t.Fatal(err)
	}
}

func wantReason(t *testing.T, e *Enroller, s status.ConditionStatus, r status.Reason) {
	t.Helper()
	if c := e.Condition(); c.Status != s || c.Reason != r {
		t.Fatalf("Enrolled is %s %s (%s), want %s %s", c.Status, c.Reason, c.Message, s, r)
	}
}

func noted(hook *test.Hook, r status.Reason) int {
	n := 0
	for _, entry := range hook.AllEntries() {
		if entry.Data["reason"] == r {
			n++
		}
	}
	return n
}

func TestPrepareWaitsForTheSecret(t *testing.T) {
	f := newFixture(t)
	e, hook := f.enroller()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- e.Prepare(ctx) }()
	select {
	case err := <-done:
		t.Fatalf("Prepare returned %v with no Secret", err)
	case <-time.After(100 * time.Millisecond):
	}

	jwt := token(t, "tok-1", time.Hour)
	f.apply("tok-1", jwt)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := f.read(layout.TokenFile); got != jwt {
		t.Fatalf("provisioning.jwt is %q, want the Secret's token", got)
	}
	if got := f.state(); got.Enrolling != "tok-1" || len(got.Used) != 0 {
		t.Fatalf("state is %+v, want enrolling tok-1", got)
	}
	if !slices.Equal(f.hub.dialed, []string{"wss://enroll.example:443"}) {
		t.Fatalf("dialed %v", f.hub.dialed)
	}
	if n := noted(hook, status.ProvisioningTokenMissing); n != 1 {
		t.Fatalf("logged ProvisioningTokenMissing %d times, want once within the log interval", n)
	}
}

func TestPrepareCanceled(t *testing.T) {
	f := newFixture(t)
	e, _ := f.enroller()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := e.Prepare(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want %v", err, context.DeadlineExceeded)
	}
	wantReason(t, e, status.False, status.ProvisioningTokenMissing)
}

func TestPrepareRefusesTokens(t *testing.T) {
	tests := []struct {
		name   string
		id     string
		jwt    func(t *testing.T) string
		state  State
		dial   error
		reason status.Reason
	}{
		{
			name:   "expired",
			id:     "tok-1",
			jwt:    func(t *testing.T) string { return token(t, "tok-1", -time.Second) },
			reason: status.ProvisioningTokenExpired,
		},
		{
			name:   "expired while enrolling",
			id:     "tok-1",
			jwt:    func(t *testing.T) string { return token(t, "tok-1", -time.Second) },
			state:  State{Enrolling: "tok-1"},
			reason: status.ProvisioningFailed,
		},
		{
			name:   "not a JWT",
			id:     "tok-1",
			jwt:    func(*testing.T) string { return "not a token" },
			reason: status.ProvisioningTokenInvalid,
		},
		{
			name:   "no jti",
			jwt:    func(t *testing.T) string { return token(t, "", time.Hour) },
			reason: status.ProvisioningTokenInvalid,
		},
		{
			name:   "no exp",
			id:     "tok-1",
			jwt:    func(t *testing.T) string { return token(t, "tok-1", 0) },
			reason: status.ProvisioningTokenInvalid,
		},
		{
			name:   "token-id is not the jti",
			id:     "tok-2",
			jwt:    func(t *testing.T) string { return token(t, "tok-1", time.Hour) },
			reason: status.ProvisioningTokenInvalid,
		},
		{
			name:   "used",
			id:     "tok-1",
			jwt:    func(t *testing.T) string { return token(t, "tok-1", time.Hour) },
			state:  State{Used: []string{"tok-1"}},
			reason: status.ProvisioningTokenInvalid,
		},
		{
			name:   "enroll address unreachable",
			id:     "tok-1",
			jwt:    func(t *testing.T) string { return token(t, "tok-1", time.Hour) },
			dial:   &uplink.Error{Reason: status.UplinkUnreachable, Err: errors.New("no route to host")},
			reason: status.UplinkUnreachable,
		},
		{
			name:   "enroll address behind an untrusted CA",
			id:     "tok-1",
			jwt:    func(t *testing.T) string { return token(t, "tok-1", time.Hour) },
			dial:   &uplink.Error{Reason: status.CAUntrusted, Err: errors.New("x509: certificate signed by unknown authority")},
			reason: status.CAUntrusted,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.setState(tt.state)
			f.hub.dialErr = tt.dial
			f.apply(tt.id, tt.jwt(t))
			e, _ := f.enroller()
			if f.prepare(e) {
				t.Fatal("Prepare would start Machine Room")
			}
			wantReason(t, e, status.False, tt.reason)
			if got := f.read(layout.TokenFile); got != "" {
				t.Fatalf("wrote provisioning.jwt %q", got)
			}
		})
	}
}

// TestPrepareReplacedToken: an expired token is replaced by a new one, which
// the agent enrolls with.
func TestPrepareReplacedToken(t *testing.T) {
	f := newFixture(t)
	f.apply("tok-1", token(t, "tok-1", -time.Second))
	e, _ := f.enroller()
	if f.prepare(e) {
		t.Fatal("enrolled with an expired token")
	}
	jwt := token(t, "tok-2", time.Hour)
	f.apply("tok-2", jwt)
	if !f.prepare(e) {
		t.Fatalf("did not enroll with a new token: %+v", e.Condition())
	}
	if f.read(layout.TokenFile) != jwt || f.state().Enrolling != "tok-2" {
		t.Fatalf("enrolled with %q, state %+v", f.read(layout.TokenFile), f.state())
	}
}

// TestPrepareAPIError: an identity runs while the API does not answer; a
// site with none waits.
func TestPrepareAPIError(t *testing.T) {
	f := newFixture(t)
	f.getErr = apierrors.NewServiceUnavailable("down")
	e, _ := f.enroller()
	if f.prepare(e) {
		t.Fatal("started with no identity and no Secret")
	}
	f.enrolled("key-1")
	f.getErr = apierrors.NewServiceUnavailable("down")
	if !f.prepare(e) {
		t.Fatal("held the identity down while the API did not answer")
	}
}

// TestEnrollAcrossExec follows one enrollment through Machine Room's
// syscall.Exec, as three processes of the agent.
func TestEnrollAcrossExec(t *testing.T) {
	f := newFixture(t)
	jwt := token(t, "tok-1", time.Hour)
	f.apply("tok-1", jwt)

	// The first process writes the token and starts Machine Room, which
	// makes a NATS key and enrolls.
	first, _ := f.enroller()
	if !f.prepare(first) {
		t.Fatal("the first process did not enroll")
	}
	f.enrolled("key-1")

	// Machine Room starts the process again. The identity is the one
	// enrolled with tok-1, which the Secret still holds: run it.
	second, _ := f.enroller()
	if !f.prepare(second) {
		t.Fatal("the second process did not start")
	}
	if f.read(layout.NKeyFile) != "key-1" || f.read(layout.TokenFile) != jwt {
		t.Fatal("the second process discarded the identity it enrolled")
	}

	// Until the uplink answers, the enrollment is not finished.
	f.hub.checkErr = &uplink.Error{Reason: status.UplinkUnreachable, Err: errors.New("i/o timeout")}
	f.mustSupervise(second)
	wantReason(t, second, status.False, status.UplinkUnreachable)
	if f.secretID() != "tok-1" || f.state().Enrolling != "tok-1" {
		t.Fatal("finished before the uplink answered")
	}

	// Then it is.
	f.hub.checkErr = nil
	f.mustSupervise(second)
	wantReason(t, second, status.True, status.Provisioned)
	if id := f.secretID(); id != "" {
		t.Fatalf("the Secret holds %s, want it deleted", id)
	}
	if f.read(layout.TokenFile) != "" {
		t.Fatal("provisioning.jwt is left")
	}
	if got := f.state(); got.Enrolling != "" || !slices.Equal(got.Used, []string{"tok-1"}) {
		t.Fatalf("state is %+v, want tok-1 used", got)
	}

	// A later start runs the identity, and probes the uplink once each
	// ProbeInterval.
	checks := f.hub.checks
	third, _ := f.enroller()
	if !f.prepare(third) || f.read(layout.NKeyFile) != "key-1" {
		t.Fatal("the third process did not run the identity")
	}
	wantReason(t, third, status.True, status.Provisioned)
	f.mustSupervise(third)
	f.mustSupervise(third)
	if f.hub.checks != checks+1 {
		t.Fatalf("probed the uplink %d times, want once", f.hub.checks-checks)
	}
	f.now = f.now.Add(DefaultProbeInterval)
	f.mustSupervise(third)
	if f.hub.checks != checks+2 {
		t.Fatalf("probed the uplink %d times, want twice", f.hub.checks-checks)
	}
}

// TestFinishInterrupted: the process stopped after it deleted the Secret but
// before it recorded the token as used. The next one finishes.
func TestFinishInterrupted(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	f.setState(State{Enrolling: "tok-1"})
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not start")
	}
	f.mustSupervise(e)
	if got := f.state(); got.Enrolling != "" || !got.IsUsed("tok-1") {
		t.Fatalf("state is %+v", got)
	}
}

// TestSecretChangedInPlace: the Secret was updated with another token after
// the agent read it. The agent deletes only the Secret it read, and
// enrolls with the new token next.
func TestSecretChangedInPlace(t *testing.T) {
	f := newFixture(t)
	f.apply("tok-1", token(t, "tok-1", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	f.enrolled("key-1")
	read, err := e.getToken(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	f.update("tok-2", token(t, "tok-2", time.Hour))

	if err := e.finish(t.Context(), f.state(), read); err != nil {
		t.Fatal(err)
	}
	if id := f.secretID(); id != "tok-2" {
		t.Fatalf("the Secret holds %q, want the new token kept", id)
	}
	if err := f.supervise(e); !errors.Is(err, ErrRestart) {
		t.Fatalf("got %v, want a restart for the new token", err)
	}
}

// TestReenrollOverIdentity: a new token over an enrolled site moves its
// identity and data aside and enrolls with the token; the uplink's answer
// deletes them.
func TestReenrollOverIdentity(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	f.setState(State{Used: []string{"tok-1"}})

	// The running agent sees the new token and starts again.
	running, _ := f.enroller()
	f.mustSupervise(running)
	jwt := token(t, "tok-2", time.Hour)
	f.apply("tok-2", jwt)
	if err := f.supervise(running); !errors.Is(err, ErrRestart) {
		t.Fatalf("got %v, want a restart", err)
	}

	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatalf("did not enroll: %+v", e.Condition())
	}
	for _, name := range layout.Reset {
		if _, err := os.Stat(filepath.Join(f.dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s was not moved aside: %v", name, err)
		}
	}
	if f.read(filepath.Join(backupName, layout.NKeyFile)) != "key-1" ||
		f.read(filepath.Join(backupName, layout.MachinesDir, "m.yaml")) != "key-1" ||
		f.readData(filepath.Join(backupName, "jetstream", "store")) != "key-1" {
		t.Fatal("the identity and data are not in the backup")
	}
	if f.readData(filepath.Join("jetstream", "store")) != "" {
		t.Fatal("the data was not moved aside")
	}
	if f.read(layout.TokenFile) != jwt {
		t.Fatal("did not write the new token")
	}
	if got := f.state(); got.Enrolling != "tok-2" || !slices.Equal(got.Used, []string{"tok-1"}) {
		t.Fatalf("state is %+v", got)
	}

	// Machine Room enrolls with a new key and starts again: the new
	// identity is kept, and the uplink's answer drops the old one.
	f.enrolled("key-2")
	after, _ := f.enroller()
	if !f.prepare(after) || f.read(layout.NKeyFile) != "key-2" {
		t.Fatal("discarded the new identity")
	}
	f.mustSupervise(after)
	if got := f.state(); !slices.Equal(got.Used, []string{"tok-1", "tok-2"}) {
		t.Fatalf("state is %+v", got)
	}
	for _, dir := range []string{f.dir, f.data} {
		if _, err := os.Stat(filepath.Join(dir, backupName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("the backup in %s is left: %v", dir, err)
		}
	}
}

// TestReenrollRestoredOnFailure: the new token expires before Machine Room
// enrolled with it. The identity moved aside is put back.
func TestReenrollRestoredOnFailure(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	f.setState(State{Used: []string{"tok-1"}})
	f.apply("tok-2", token(t, "tok-2", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	// Machine Room makes a new key, which the hub refuses.
	f.write(layout.NKeyFile, "key-2")
	f.write(layout.SeedFile, "seed-2")
	f.mustSupervise(e)

	f.now = start.Add(time.Hour)
	if err := f.supervise(e); !errors.Is(err, ErrRestart) {
		t.Fatalf("got %v, want a restart to put the identity back", err)
	}
	wantReason(t, e, status.False, status.ProvisioningFailed)

	restarted, _ := f.enroller()
	if !f.prepare(restarted) {
		t.Fatal("did not start with the identity put back")
	}
	if f.read(layout.NKeyFile) != "key-1" || f.read(layout.SeedFile) != "seed" ||
		f.read(filepath.Join(layout.MachinesDir, "m.yaml")) != "key-1" ||
		f.readData(filepath.Join("jetstream", "store")) != "key-1" {
		t.Fatal("the previous identity is not back")
	}
	if got := f.state(); got.Enrolling != "" || got.IsUsed("tok-2") {
		t.Fatalf("state is %+v", got)
	}
	if f.read(layout.TokenFile) != "" {
		t.Fatal("left the failed token")
	}
	f.mustSupervise(restarted)
}

// TestRestoreInterrupted: a restore that stopped half way runs again.
func TestRestoreInterrupted(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	f.apply("tok-2", token(t, "tok-2", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	f.write(layout.NKeyFile, "key-2")
	f.now = start.Add(time.Hour)
	// The seed and the NATS key went back before the agent stopped.
	for _, name := range []string{layout.SeedFile, layout.NKeyFile} {
		if err := os.Rename(filepath.Join(f.dir, backupName, name), filepath.Join(f.dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	restarted, _ := f.enroller()
	if !f.prepare(restarted) || f.read(layout.NKeyFile) != "key-1" || f.read(layout.JWTFile) != "server jwt" {
		t.Fatal("the previous identity is not back")
	}
}

// TestMoveAsideInterrupted: a move aside that was not committed goes back.
func TestMoveAsideInterrupted(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	partial := filepath.Join(f.dir, partialName)
	if err := os.MkdirAll(partial, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{layout.ConfigFile, layout.NKeyFile} {
		if err := os.Rename(filepath.Join(f.dir, name), filepath.Join(partial, name)); err != nil {
			t.Fatal(err)
		}
	}
	f.write("."+layout.TokenFile+".123", "partial")
	e, _ := f.enroller()
	if !f.prepare(e) || f.read(layout.NKeyFile) != "key-1" {
		t.Fatal("the identity did not go back")
	}
	for _, name := range []string{partialName, "." + layout.TokenFile + ".123"} {
		if _, err := os.Stat(filepath.Join(f.dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s is left", name)
		}
	}
}

// TestReenrollWaitsForTheEnrollAddress: a site whose new token's enroll
// address does not answer keeps running its identity.
func TestReenrollWaitsForTheEnrollAddress(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	f.setState(State{Used: []string{"tok-1"}})
	f.apply("tok-2", token(t, "tok-2", time.Hour))
	f.hub.dialErr = &uplink.Error{Reason: status.CAUntrusted, Err: errors.New("unknown authority")}
	e, hook := f.enroller()
	for range 3 {
		f.mustSupervise(e)
	}
	if n := noted(hook, status.CAUntrusted); n != 1 {
		t.Fatalf("logged CAUntrusted %d times, want once", n)
	}
	if f.read(layout.NKeyFile) != "key-1" {
		t.Fatal("changed the identity")
	}
	f.hub.dialErr = nil
	if err := f.supervise(e); !errors.Is(err, ErrRestart) {
		t.Fatalf("got %v, want a restart once the address answers", err)
	}
}

// TestIdentityKeepsExpiredToken: an expired token does not move a working
// identity aside, and does not make the agent start again.
func TestIdentityKeepsExpiredToken(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	f.apply("tok-2", token(t, "tok-2", -time.Second))
	e, hook := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not start")
	}
	wantReason(t, e, status.True, status.Provisioned)
	if f.read(layout.NKeyFile) != "key-1" || f.read(layout.TokenFile) != "" {
		t.Fatal("changed the identity")
	}
	f.mustSupervise(e)
	f.mustSupervise(e)
	if n := noted(hook, status.ProvisioningTokenExpired); n != 1 {
		t.Fatalf("logged ProvisioningTokenExpired %d times, want once for the Secret", n)
	}
}

// TestUsedSecretDeleted: a Secret applied again after its token enrolled
// the site is deleted.
func TestUsedSecretDeleted(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	f.setState(State{Used: []string{"tok-1"}})
	f.apply("tok-1", token(t, "tok-1", time.Hour))
	f.write(layout.TokenFile, "stale")
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not start")
	}
	if f.read(layout.TokenFile) != "" {
		t.Fatal("left a stale provisioning.jwt")
	}
	f.mustSupervise(e)
	if f.secretID() != "" {
		t.Fatalf("the Secret holds %q", f.secretID())
	}
}

// TestProvisioningFailed: the first token expires while Machine Room has not
// enrolled. A new token is the remedy.
func TestProvisioningFailed(t *testing.T) {
	f := newFixture(t)
	f.apply("tok-1", token(t, "tok-1", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	f.write(layout.NKeyFile, "key-1") // Machine Room's key, which the hub refused

	f.mustSupervise(e)
	if c := e.Condition(); c.Reason == status.ProvisioningFailed {
		t.Fatal("failed before the token expired")
	}
	f.now = start.Add(time.Hour)
	f.mustSupervise(e)
	wantReason(t, e, status.False, status.ProvisioningFailed)

	// The pod restarts: the expired token is still the one enrolling.
	restarted, _ := f.enroller()
	if f.prepare(restarted) {
		t.Fatal("enrolled with an expired token")
	}
	wantReason(t, restarted, status.False, status.ProvisioningFailed)

	// A new token: the half enrolled site gets a new key.
	f.apply("tok-2", token(t, "tok-2", 2*time.Hour))
	if err := f.supervise(e); !errors.Is(err, ErrRestart) {
		t.Fatalf("got %v, want a restart", err)
	}
	if !f.prepare(restarted) {
		t.Fatalf("did not enroll with the new token: %+v", restarted.Condition())
	}
	if f.read(layout.NKeyFile) != "" || f.state().Enrolling != "tok-2" {
		t.Fatal("kept the refused key")
	}
}

// TestPodRestartMidEnrollment: the pod restarts before Machine Room
// enrolled. The same token keeps the key Machine Room made for it.
func TestPodRestartMidEnrollment(t *testing.T) {
	f := newFixture(t)
	f.apply("tok-1", token(t, "tok-1", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	f.write(layout.NKeyFile, "key-1")
	f.write(layout.SeedFile, "seed")

	restarted, _ := f.enroller()
	if !f.prepare(restarted) {
		t.Fatal("did not enroll again")
	}
	if f.read(layout.NKeyFile) != "key-1" {
		t.Fatal("discarded the key of the token being enrolled")
	}
}

func TestStateKeepsRecentUsed(t *testing.T) {
	var s State
	for i := range maxUsed + 5 {
		s.Enrolling = fmt.Sprint(i)
		s.markUsed(s.Enrolling)
	}
	if len(s.Used) != maxUsed || s.Used[0] != "5" || s.Enrolling != "" {
		t.Fatalf("got %+v", s)
	}
}

// TestStaleBackupDropped: a backup left beside an identity the uplink
// confirmed is dropped before a new token moves that identity aside.
func TestStaleBackupDropped(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	if err := os.MkdirAll(filepath.Join(f.dir, backupName), 0o700); err != nil {
		t.Fatal(err)
	}
	f.write(filepath.Join(backupName, layout.NKeyFile), "key-0")
	f.setState(State{Used: []string{"tok-1"}})
	f.apply("tok-2", token(t, "tok-2", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	if got := f.read(filepath.Join(backupName, layout.NKeyFile)); got != "key-1" {
		t.Fatalf("the backup holds %q, want the confirmed identity's key", got)
	}
}

// reenrolled returns a fixture whose site, enrolled with tok-1 as key-1,
// has moved its identity aside to enroll with tok-2, valid for validity.
func reenrolled(t *testing.T, validity time.Duration) (*fixture, *Enroller) {
	t.Helper()
	f := newFixture(t)
	f.enrolled("key-1")
	f.setState(State{Used: []string{"tok-1"}})
	f.apply("tok-2", token(t, "tok-2", validity))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	if f.read(filepath.Join(backupName, layout.NKeyFile)) != "key-1" || f.state().Enrolling != "tok-2" {
		t.Fatal("did not move the identity aside")
	}
	return f, e
}

func (f *fixture) wantRestored() {
	f.t.Helper()
	if f.read(layout.NKeyFile) != "key-1" || f.read(layout.SeedFile) != "seed" ||
		f.readData(filepath.Join("jetstream", "store")) != "key-1" {
		f.t.Fatalf("the previous identity is not back: key %q seed %q data %q",
			f.read(layout.NKeyFile), f.read(layout.SeedFile), f.readData(filepath.Join("jetstream", "store")))
	}
	if got := f.state(); got.Enrolling != "" || got.IsUsed("tok-2") || !slices.Equal(got.Failed, []string{"tok-2"}) || !got.Started.IsZero() {
		f.t.Fatalf("state is %+v", got)
	}
	for _, dir := range []string{f.dir, f.data} {
		if _, err := os.Stat(filepath.Join(dir, backupName)); !errors.Is(err, os.ErrNotExist) {
			f.t.Fatalf("the backup in %s is left: %v", dir, err)
		}
	}
}

// TestRestoreStoppedAfterConfig: a restore stopped once the configuration
// was back, before the backup was removed. The previous identity runs, and
// is never taken as enrolled with the failed token.
func TestRestoreStoppedAfterConfig(t *testing.T) {
	f, e := reenrolled(t, time.Hour)
	f.enrolled("key-2")
	f.hub.checkErr = &uplink.Error{Reason: status.UplinkUnauthorized, Err: errors.New("authorization violation")}
	f.now = start.Add(time.Hour)
	if err := f.supervise(e); !errors.Is(err, ErrRestart) {
		t.Fatalf("got %v, want a restart", err)
	}

	// The next process stops after the configuration is back.
	v := e.vol()
	st := f.state()
	if err := removeAll(v.path(layout.ConfigFile)); err != nil {
		t.Fatal(err)
	}
	st.markFailed(f.now)
	if err := v.writeState(st); err != nil {
		t.Fatal(err)
	}
	if err := v.restore(); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(v.path(backupName), 0o700); err != nil {
		t.Fatal(err)
	}

	f.hub.checkErr = nil
	checks := f.hub.checks
	restarted, _ := f.enroller()
	if !f.prepare(restarted) {
		t.Fatal("did not start")
	}
	f.mustSupervise(restarted)
	f.wantRestored()
	// One probe of the identity put back, which finishes nothing.
	if f.hub.checks != checks+1 {
		t.Fatalf("checked the uplink %d times, want one probe", f.hub.checks-checks)
	}
}

// TestMoveAsideStoppedBetweenDirs: the data was moved aside, but the agent
// stopped before the configuration's move committed it. The data goes back,
// and the next enrollment moves both aside, deleting neither.
func TestMoveAsideStoppedBetweenDirs(t *testing.T) {
	f := newFixture(t)
	f.enrolled("key-1")
	f.setState(State{Used: []string{"tok-1"}})
	if err := moveToBackup(f.data, []string{"jetstream"}); err != nil {
		t.Fatal(err)
	}
	f.apply("tok-2", token(t, "tok-2", time.Hour))
	e, _ := f.enroller()
	if !f.prepare(e) {
		t.Fatal("did not enroll")
	}
	if f.read(filepath.Join(backupName, layout.NKeyFile)) != "key-1" ||
		f.readData(filepath.Join(backupName, "jetstream", "store")) != "key-1" {
		t.Fatal("the identity and its data are not both aside")
	}
}

// TestEnrollTimeCapped: a token whose expiry is far off, over a working
// identity, gives up after MaxEnrollTime, whether Machine Room never
// enrolled or the uplink refuses what it enrolled.
func TestEnrollTimeCapped(t *testing.T) {
	t.Run("not enrolled", func(t *testing.T) {
		f, e := reenrolled(t, 24*time.Hour)
		f.now = start.Add(MaxEnrollTime - time.Second)
		f.mustSupervise(e)
		f.now = start.Add(MaxEnrollTime)
		if err := f.supervise(e); !errors.Is(err, ErrRestart) {
			t.Fatalf("got %v, want a restart", err)
		}
		restarted, _ := f.enroller()
		if !f.prepare(restarted) {
			t.Fatal("did not start")
		}
		f.wantRestored()
	})
	t.Run("refused by the uplink", func(t *testing.T) {
		f, e := reenrolled(t, 24*time.Hour)
		f.enrolled("key-2")
		f.hub.checkErr = &uplink.Error{Reason: status.UplinkUnauthorized, Err: errors.New("authorization violation")}
		f.mustSupervise(e)
		f.now = start.Add(MaxEnrollTime)
		if err := f.supervise(e); !errors.Is(err, ErrRestart) {
			t.Fatalf("got %v, want a restart", err)
		}
		wantReason(t, e, status.False, status.ProvisioningFailed)
		// The pod restarts instead: Prepare gives up too.
		restarted, _ := f.enroller()
		if !f.prepare(restarted) {
			t.Fatal("did not start")
		}
		f.wantRestored()
	})
}
