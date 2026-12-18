// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"filippo.io/edwards25519"
	machineroom "github.com/choria-io/machine-room"
	"github.com/choria-io/tokens"
	"github.com/golang-jwt/jwt/v5"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/holos-run/agent/internal/enroll"
	"github.com/holos-run/agent/internal/facts"
	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/siteid"
	"github.com/holos-run/agent/internal/status"
)

// TestMachineSigningKey checks the derivation the comment on
// machineSigningKey gives: the first counter whose digest is a canonical,
// not small order point.
func TestMachineSigningKey(t *testing.T) {
	for n := 0; ; n++ {
		sum := sha256.Sum256(fmt.Appendf(nil, "holos-agent: no product signing key %d", n))
		p, err := new(edwards25519.Point).SetBytes(sum[:])
		if err != nil || !bytes.Equal(p.Bytes(), sum[:]) {
			continue
		}
		if new(edwards25519.Point).MultByCofactor(p).Equal(edwards25519.NewIdentityPoint()) == 1 {
			continue
		}
		if n != 4 {
			t.Errorf("the counter is %d, want 4 as the comment says", n)
		}
		if got := hex.EncodeToString(sum[:]); got != machineSigningKey {
			t.Errorf("derived %s, want %s", got, machineSigningKey)
		}
		return
	}
}

func TestCheckConfigDir(t *testing.T) {
	tests := []struct {
		dir string
		ok  bool
	}{
		{dir: "/var/lib/holos-agent", ok: true},
		{dir: "/tmp/TestX123/001", ok: true},
		{dir: ""},
		{dir: "/var/lib/holos agent"},
		{dir: "/var/lib/holos\tagent"},
		{dir: "/var/lib/{{.Name}}"},
		{dir: `/var/lib/"agent"`},
		{dir: `/var/lib/agent\`},
		{dir: "/var/lib/#agent"},
	}
	for _, tt := range tests {
		err := checkConfigDir(tt.dir)
		if (err == nil) != tt.ok {
			t.Errorf("checkConfigDir(%q) = %v, want ok %v", tt.dir, err, tt.ok)
		}
	}
}

// build builds holos-agent into a temporary directory and returns its path.
func build(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "holos-agent")
	out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput()
	if err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

// output collects the lines a process writes.
type output struct {
	mu    sync.Mutex
	lines []string
}

func (o *output) add(line string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.lines = append(o.lines, line)
}

func (o *output) contains(s string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, l := range o.lines {
		if strings.Contains(l, s) {
			return true
		}
	}
	return false
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return strings.Join(o.lines, "\n")
}

// fakeAPI is a Kubernetes API server that serves the provisioning Secret of
// one namespace, or none, and its status ConfigMap, whose status.json it
// records each apply of.
type fakeAPI struct {
	mu      sync.Mutex
	secret  *corev1.Secret
	applied []string
}

// lastStatus returns the status the agent last applied.
func (a *fakeAPI) lastStatus() (status.Status, string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var s status.Status
	if len(a.applied) == 0 {
		return s, ""
	}
	_ = json.Unmarshal([]byte(a.applied[len(a.applied)-1]), &s)
	return s, a.applied[len(a.applied)-1]
}

func (a *fakeAPI) set(s *corev1.Secret) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.secret = s
}

func (a *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/tax-team/secrets/"+enroll.SecretName && a.secret != nil {
		_ = json.NewEncoder(w).Encode(a.secret)
		return
	}
	cm := corev1.ConfigMap{
		TypeMeta:   metav1.TypeMeta{Kind: "ConfigMap", APIVersion: "v1"},
		ObjectMeta: metav1.ObjectMeta{Name: status.ConfigMapName, Namespace: "tax-team", UID: "uid-cm"},
	}
	if r.URL.Path == "/api/v1/namespaces/tax-team/configmaps/"+status.ConfigMapName {
		switch {
		case r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(cm)
			return
		case r.Method == http.MethodPatch && r.Header.Get("Content-Type") == "application/apply-patch+yaml" &&
			r.URL.Query().Get("fieldManager") == status.FieldManager:
			var applied corev1.ConfigMap
			if err := json.NewDecoder(r.Body).Decode(&applied); err == nil && applied.UID == cm.UID {
				a.applied = append(a.applied, applied.Data[status.Key])
				cm.Data = applied.Data
				_ = json.NewEncoder(w).Encode(cm)
				return
			}
		}
	}
	w.WriteHeader(http.StatusNotFound)
	_ = json.NewEncoder(w).Encode(metav1.Status{
		TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
		Status:   metav1.StatusFailure,
		Reason:   metav1.StatusReasonNotFound,
		Code:     http.StatusNotFound,
	})
}

// kubeconfig writes a kubeconfig of the server at url and returns its path.
func kubeconfig(t *testing.T, url string) string {
	t.Helper()
	name := filepath.Join(t.TempDir(), "kubeconfig")
	cfg := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: fake
  cluster:
    server: %s
contexts:
- name: fake
  context:
    cluster: fake
    user: fake
users:
- name: fake
  user:
    token: fake
current-context: fake
`, url)
	if err := os.WriteFile(name, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return name
}

// expiredToken returns a provisioning JWT that expired an hour ago.
func expiredToken(t *testing.T) string {
	t.Helper()
	c, err := tokens.NewProvisioningClaims(false, true, "", "", "", []string{"wss://enroll.example:443"}, "", "", "", "", "test", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	c.ID = "tok-1"
	c.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-time.Hour))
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

// TestStartsAndWaitsForToken starts the binary with an empty configuration
// directory, as a first boot does, against a fake Kubernetes API. It must
// say it waits for the provisioning Secret, keep running, say an expired
// token in the Secret is expired, and exit cleanly on SIGTERM.
func TestStartsAndWaitsForToken(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := build(t)
	configDir := t.TempDir()
	api := &fakeAPI{}
	srv := httptest.NewServer(api)
	defer srv.Close()

	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Env = []string{
		configDirEnv + "=" + configDir,
		"KUBECONFIG=" + kubeconfig(t, srv.URL),
		pollIntervalEnv + "=200ms",
		facts.NamespaceEnv + "=tax-team",
		facts.OrganizationEnv + "=acme",
		facts.ProjectEnv + "=tax",
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	// One goroutine reads the output and then waits for the process, since
	// Wait closes the pipe. It never touches t.
	var out output
	var waitErr error
	exited := make(chan struct{})
	go func() {
		s := bufio.NewScanner(stderr)
		for s.Scan() {
			out.add(s.Text())
		}
		waitErr = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-exited
	})

	waitFor := func(want string) {
		t.Helper()
		deadline := time.After(30 * time.Second)
		for !out.contains(want) {
			select {
			case <-exited:
				t.Fatalf("holos-agent exited (%v) before it logged %q:\n%s", waitErr, want, &out)
			case <-deadline:
				t.Fatalf("holos-agent did not log %q:\n%s", want, &out)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	waitFor("reason=ProvisioningTokenMissing")
	waitForStatus := func(want status.Reason) {
		t.Helper()
		deadline := time.After(30 * time.Second)
		for {
			s, raw := api.lastStatus()
			if c, _ := s.Get(status.Enrolled); c.Reason == want {
				if s.LastProbeTime.IsZero() {
					t.Fatalf("the status has no lastProbeTime: %s", raw)
				}
				return
			}
			select {
			case <-deadline:
				t.Fatalf("holos-agent did not write Enrolled %s, last %s:\n%s", want, raw, &out)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	waitForStatus(status.ProvisioningTokenMissing)

	// It keeps waiting.
	select {
	case <-exited:
		t.Fatalf("holos-agent exited (%v) while it waited for a token:\n%s", waitErr, &out)
	case <-time.After(3 * time.Second):
	}

	api.set(&corev1.Secret{
		TypeMeta:   metav1.TypeMeta{Kind: "Secret", APIVersion: "v1"},
		ObjectMeta: metav1.ObjectMeta{Name: enroll.SecretName, Namespace: "tax-team", UID: "uid-1"},
		Data: map[string][]byte{
			enroll.TokenKey:   []byte(expiredToken(t)),
			enroll.TokenIDKey: []byte("tok-1"),
		},
	})
	waitFor("reason=ProvisioningTokenExpired")
	waitForStatus(status.ProvisioningTokenExpired)

	site, err := facts.Read(configDir)
	if err != nil {
		t.Fatal(err)
	}
	if site.Namespace != "tax-team" || site.DeliveryMode != facts.OverTheAir {
		t.Fatalf("unexpected facts: %+v", site)
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-exited:
		if waitErr != nil {
			t.Fatalf("holos-agent did not exit cleanly on SIGTERM: %v\n%s", waitErr, &out)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("holos-agent did not exit on SIGTERM:\n%s", &out)
	}
	t.Log(out.String())

	// Nothing but the facts and the status was written while it waited.
	entries, err := os.ReadDir(configDir)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if want := []string{facts.FileName, layout.StatusFile}; !slices.Equal(names, want) {
		t.Fatalf("want only %v in the configuration directory, got %v", want, names)
	}
}

// runtimeOptions are Machine Room's options of a configuration directory.
type runtimeOptions struct {
	machineroom.RuntimeOptions
	dir string
}

func (o runtimeOptions) ConfigurationDirectory() string { return o.dir }

// TestFactsReadEnrollment: the facts report the organization and project
// the enrolled configuration file names, unless the environment set them.
func TestFactsReadEnrollment(t *testing.T) {
	dir := t.TempDir()
	opts := runtimeOptions{dir: dir}
	if err := facts.Write(dir, facts.Site{Namespace: "tax-team", Project: "books", DeliveryMode: facts.OverTheAir}); err != nil {
		t.Fatal(err)
	}

	// Before enrollment there is no configuration file.
	m, err := additionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m["organization"] != "" || m["project"] != "books" {
		t.Fatalf("before enrollment got organization %q and project %q, want \"\" and books", m["organization"], m["project"])
	}

	conf := "plugin.holos.agent_id=0f8b2c1e-1d2a-4b3c-8d4e-5f6a7b8c9d0e\nplugin.holos.organization=acme\nplugin.holos.project=tax\n"
	if err := os.WriteFile(filepath.Join(dir, layout.ConfigFile), []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err = additionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m["organization"] != "acme" || m["project"] != "books" {
		t.Fatalf("got organization %q and project %q, want acme from enrollment and books from the environment", m["organization"], m["project"])
	}
}

// TestFactsSiteIdentity: before enrollment the facts report the identity the
// agent keeps, and no agent; once enrolled, the identity and the agent the
// configuration file names.
func TestFactsSiteIdentity(t *testing.T) {
	dir := t.TempDir()
	opts := runtimeOptions{dir: dir}
	if err := facts.Write(dir, facts.Site{Namespace: "tax-team", DeliveryMode: facts.OverTheAir}); err != nil {
		t.Fatal(err)
	}
	m, err := additionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m[facts.SiteIdentityKey]; ok {
		t.Fatalf("reported an identity the agent has not made: %v", m)
	}

	id, _, err := siteid.Ensure(dir)
	if err != nil {
		t.Fatal(err)
	}
	m, err = additionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m[facts.AgentIDKey]; ok || m[facts.SiteIdentityKey] != id {
		t.Fatalf("before enrollment got %v, want %s %q and no %s", m, facts.SiteIdentityKey, id, facts.AgentIDKey)
	}

	agent := "0f8b2c1e-1d2a-4b3c-8d4e-5f6a7b8c9d0e"
	conf := "identity=" + id + "\nplugin.holos.agent_id=" + agent + "\n"
	if err := os.WriteFile(filepath.Join(dir, layout.ConfigFile), []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err = additionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m[facts.AgentIDKey] != agent || m[facts.SiteIdentityKey] != id {
		t.Fatalf("once enrolled got %v, want agent %s as %s", m, agent, id)
	}

	// A site enrolled before the agent kept an identity runs as the one
	// its configuration names.
	conf = "identity=holos-agent-0\nplugin.holos.agent_id=" + agent + "\n"
	if err := os.WriteFile(filepath.Join(dir, layout.ConfigFile), []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err = additionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m[facts.SiteIdentityKey] != "holos-agent-0" {
		t.Fatalf("got %s %v, want the enrolled holos-agent-0", facts.SiteIdentityKey, m[facts.SiteIdentityKey])
	}
}

// TestReadyCountsReconnects: ready hooks the logger Machine Room hands it,
// and the count reaches the status and, from the status file, the facts.
func TestReadyCountsReconnects(t *testing.T) {
	dir := t.TempDir()
	if err := facts.Write(dir, facts.Site{Namespace: "tax-team", DeliveryMode: facts.OverTheAir}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, layout.ConfigFile), []byte("machine_room.source.host=wss://uplink.example:443?credentials=/x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	opts := runtimeOptions{dir: dir}

	m, err := additionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m[facts.UplinkReconnectsKey]; ok {
		t.Fatal("reported reconnects before Machine Room ran")
	}

	log, _ := test.NewNullLogger()
	log.SetLevel(logrus.WarnLevel)
	conditions := status.NewWriter(nil, "tax-team", logrus.NewEntry(log))
	conditions.File = filepath.Join(dir, layout.StatusFile)
	f := ready(conditions)
	f(t.Context(), opts, logrus.NewEntry(log))
	f(t.Context(), opts, logrus.NewEntry(log)) // a second call adds no second hook
	log.WithField("stream", "SUBMIT").Warn("NATS client reconnected after a previous disconnection, connected to wss://uplink.example:443")
	if err := conditions.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}

	m, err = additionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := m[facts.UplinkReconnectsKey]; got != int64(1) {
		t.Fatalf("the fact %s is %v, want 1", facts.UplinkReconnectsKey, got)
	}
}
