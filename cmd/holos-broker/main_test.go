// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/holos-run/agent/internal/broker"
	"github.com/holos-run/agent/internal/facts"
	"github.com/holos-run/agent/internal/status"
)

const (
	namespace     = "holos-broker"
	kubeSystemUID = types.UID("0b6f1c62-4a0e-4c43-9d1f-2b8f8f0d6a11")
)

// build builds holos-broker into a temporary directory and returns its
// path.
func build(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "holos-broker")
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

// fakeAPI is a Kubernetes API server that serves the kube-system
// namespace once forbidden is false, no provisioning Secret, and the
// broker's status ConfigMap, whose status.json it records each apply of.
type fakeAPI struct {
	mu        sync.Mutex
	forbidden bool
	applied   []string
	// secretReads counts the reads of the broker's Secret.
	secretReads int
}

// lastStatus returns the status the broker last applied.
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

func (a *fakeAPI) allow() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.forbidden = false
}

func (a *fakeAPI) reads() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.secretReads
}

func (a *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	fail := func(code int, reason metav1.StatusReason) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(metav1.Status{
			TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"},
			Status:   metav1.StatusFailure,
			Reason:   reason,
			Code:     int32(code),
		})
	}
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/kube-system":
		if a.forbidden {
			fail(http.StatusForbidden, metav1.StatusReasonForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(corev1.Namespace{
			TypeMeta:   metav1.TypeMeta{Kind: "Namespace", APIVersion: "v1"},
			ObjectMeta: metav1.ObjectMeta{Name: "kube-system", UID: kubeSystemUID},
		})
		return
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/"+namespace+"/secrets/"+broker.SecretName:
		a.secretReads++
	case r.URL.Path == "/api/v1/namespaces/"+namespace+"/configmaps/"+broker.StatusConfigMap:
		cm := corev1.ConfigMap{
			TypeMeta:   metav1.TypeMeta{Kind: "ConfigMap", APIVersion: "v1"},
			ObjectMeta: metav1.ObjectMeta{Name: broker.StatusConfigMap, Namespace: namespace, UID: "uid-cm"},
		}
		switch {
		case r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(cm)
			return
		case r.Method == http.MethodPatch && r.Header.Get("Content-Type") == "application/apply-patch+yaml" &&
			r.URL.Query().Get("fieldManager") == broker.Name:
			var applied corev1.ConfigMap
			if err := json.NewDecoder(r.Body).Decode(&applied); err == nil && applied.UID == cm.UID {
				a.applied = append(a.applied, applied.Data[status.Key])
				cm.Data = applied.Data
				_ = json.NewEncoder(w).Encode(cm)
				return
			}
		}
	}
	fail(http.StatusNotFound, metav1.StatusReasonNotFound)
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

// TestStartsAndWaitsForSecret starts the binary with an empty
// configuration directory, as a first boot does, against a fake
// Kubernetes API that first forbids reading kube-system. The broker must
// say it cannot read its cluster's identity, read it once it may, report
// it in its facts, then wait for the Secret holos-broker-provisioning
// without limit and say so in its log and in holos-broker-status, in its
// own words and conditions, and exit cleanly on SIGTERM.
func TestStartsAndWaitsForSecret(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := build(t)
	configDir := t.TempDir()
	api := &fakeAPI{forbidden: true}
	srv := httptest.NewServer(api)
	defer srv.Close()

	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Env = []string{
		configDirEnv + "=" + configDir,
		"KUBECONFIG=" + kubeconfig(t, srv.URL),
		pollIntervalEnv + "=200ms",
		namespaceEnv + "=" + namespace,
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
				t.Fatalf("holos-broker exited (%v) before it logged %q:\n%s", waitErr, want, &out)
			case <-deadline:
				t.Fatalf("holos-broker did not log %q:\n%s", want, &out)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
	waitForStatus := func(want status.Reason) status.Status {
		t.Helper()
		deadline := time.After(30 * time.Second)
		for {
			s, raw := api.lastStatus()
			if c, _ := s.Get(status.Enrolled); c.Reason == want {
				return s
			}
			select {
			case <-exited:
				t.Fatalf("holos-broker exited (%v) before its status said %s; last %s:\n%s", waitErr, want, raw, &out)
			case <-deadline:
				t.Fatalf("holos-broker's status did not say %s; last %s:\n%s", want, raw, &out)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}

	waitFor("reason=" + string(broker.ClusterIdentityUnknown))
	s := waitForStatus(broker.ClusterIdentityUnknown)
	if c, _ := s.Get(status.Enrolled); !strings.Contains(c.Message, "ClusterRole holos-broker") {
		t.Errorf("Enrolled does not name the remedy: %s", c.Message)
	}
	if api.reads() != 0 {
		t.Error("the broker read its Secret before it knew its cluster's identity")
	}

	api.allow()
	waitFor("Cluster identity, the UID of the namespace kube-system, is " + string(kubeSystemUID))
	waitFor("reason=ProvisioningTokenMissing")
	s = waitForStatus(status.ProvisioningTokenMissing)

	c, _ := s.Get(status.Enrolled)
	for _, want := range []string{"waiting for the Secret " + broker.SecretName + " in namespace " + namespace, "broker token", "without limit"} {
		if !strings.Contains(c.Message, want) {
			t.Errorf("Enrolled does not say %q: %s", want, c.Message)
		}
	}
	var types []status.ConditionType
	for _, c := range s.Conditions {
		types = append(types, c.Type)
	}
	if want := []status.ConditionType{status.Enrolled, status.UplinkConnected, status.IdentityValid, broker.Records, broker.ImagePinned, broker.Publishing, broker.Reported, broker.GitProjectsReported, broker.ProjectObjectsReported, broker.UsageReported}; fmt.Sprint(types) != fmt.Sprint(want) {
		t.Errorf("conditions %v, want %v", types, want)
	}
	if strings.Contains(fmt.Sprint(s), "holos-agent") {
		t.Errorf("the broker's status names the agent: %+v", s)
	}

	site, err := facts.Read(configDir)
	if err != nil {
		t.Fatal(err)
	}
	if site.KubeSystemUID != string(kubeSystemUID) || site.Namespace != namespace || site.DeliveryMode != "" {
		t.Errorf("facts %+v, want the kube-system UID, the namespace and no delivery mode", site)
	}

	// It keeps waiting.
	n := api.reads()
	time.Sleep(time.Second)
	if api.reads() <= n {
		t.Error("the broker stopped reading its Secret")
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-exited:
		if waitErr != nil {
			t.Fatalf("holos-broker exited with %v:\n%s", waitErr, &out)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("holos-broker did not stop on SIGTERM:\n%s", &out)
	}
}
