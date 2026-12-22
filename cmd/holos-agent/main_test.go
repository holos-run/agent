// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"crypto/ed25519"
	"crypto/rand"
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

	"github.com/choria-io/tokens"
	"github.com/golang-jwt/jwt/v5"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/holos-run/agent/internal/enroll"
	"github.com/holos-run/agent/internal/facts"
	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/status"
)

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
		publishRuleEnv + "=message.nope",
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
	// A publishRule that is not valid is said at the start, and does not
	// keep the agent from enrolling.
	waitFor("undefined field 'nope'")
	if s, raw := api.lastStatus(); s.DeniedMessages == nil || *s.DeniedMessages != 0 {
		t.Errorf("the status does not say 0 denied messages: %s", raw)
	}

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
