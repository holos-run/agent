// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

const digest = "ghcr.io/holos-run/agent@sha256:0000000000000000000000000000000000000000000000000000000000000000"

// render runs scripts/render-manifest, as the release does.
func render(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("../render-manifest", digest).Output()
	if err != nil {
		t.Fatalf("render-manifest: %v", err)
	}
	return string(out)
}

var (
	agent  = files["holos-agent.yaml"]
	stacks = files["holos-agent-stacks-rbac.yaml"]
)

func TestRelease(t *testing.T) {
	if err := check(strings.NewReader(render(t)), agent); err != nil {
		t.Fatalf("the rendered manifest fails its check:\n%v", err)
	}
	if err := checkFile("../../deploy/holos-agent-stacks-rbac.yaml", stacks); err != nil {
		t.Fatalf("holos-agent-stacks-rbac.yaml fails its check:\n%v", err)
	}
}

func TestStacksRefuses(t *testing.T) {
	b, err := os.ReadFile("../../deploy/holos-agent-stacks-rbac.yaml")
	if err != nil {
		t.Fatal(err)
	}
	base := string(b)
	tests := []struct {
		name string
		edit func(string) string
		want string
	}{
		{
			name: "stacks role writes",
			edit: replace(`verbs: ["get", "list", "watch"]`, `verbs: ["get", "list", "watch", "update"]`),
			want: "get, list and watch on stacks.api.holos.run alone",
		},
		{
			name: "binds admin",
			edit: replace("  kind: Role\n  name: holos-agent-stacks", "  kind: ClusterRole\n  name: admin"),
			want: "must bind the Role holos-agent-stacks",
		},
		{
			name: "agent objects",
			edit: add("---\napiVersion: v1\nkind: ServiceAccount\nmetadata:\n  name: holos-agent\n"),
			want: "not one of the objects of this file",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := check(strings.NewReader(tt.edit(base)), stacks)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("want an error with %q, got %v", tt.want, err)
			}
		})
	}
}

func TestTemplateIsNotPinned(t *testing.T) {
	b, err := os.ReadFile("../../deploy/holos-agent.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := check(strings.NewReader(string(b)), agent); err == nil || !strings.Contains(err.Error(), "not pinned by digest") {
		t.Fatalf("want an error for the template's placeholder image, got %v", err)
	}
}

func TestRenderRefusesTag(t *testing.T) {
	if err := exec.Command("../render-manifest", "ghcr.io/holos-run/agent:0.1.0").Run(); err == nil {
		t.Fatal("render-manifest accepted an image that is not pinned by digest")
	}
}

func TestRefuses(t *testing.T) {
	base := render(t)
	tests := []struct {
		name string
		edit func(string) string
		want string
	}{
		{
			name: "ClusterRole",
			edit: add("---\napiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata:\n  name: x\n"),
			want: "cluster-scoped",
		},
		{
			name: "Namespace",
			edit: add("---\napiVersion: v1\nkind: Namespace\nmetadata:\n  name: x\n"),
			want: "cluster-scoped",
		},
		{
			name: "namespace field",
			edit: add("---\napiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: x\n  namespace: y\n"),
			want: "sets metadata.namespace",
		},
		{
			name: "other kind",
			edit: add("---\napiVersion: v1\nkind: Service\nmetadata:\n  name: x\n"),
			want: "not one of the objects of this file",
		},
		{
			name: "second StatefulSet",
			edit: func(s string) string { return s + s[strings.Index(s, "---\napiVersion: apps/v1"):] },
			want: "want one StatefulSet holos-agent, found 2",
		},
		{
			name: "root allowed",
			edit: replace("runAsNonRoot: true", "runAsNonRoot: false"),
			want: "runAsNonRoot",
		},
		{
			name: "writable root filesystem",
			edit: replace("readOnlyRootFilesystem: true", "readOnlyRootFilesystem: false"),
			want: "readOnlyRootFilesystem",
		},
		{
			name: "privilege escalation",
			edit: replace("allowPrivilegeEscalation: false", "allowPrivilegeEscalation: true"),
			want: "allowPrivilegeEscalation",
		},
		{
			name: "capabilities kept",
			edit: replace(`drop: ["ALL"]`, `drop: ["NET_RAW"]`),
			want: "drop ALL capabilities",
		},
		{
			name: "privileged",
			edit: replace("allowPrivilegeEscalation: false", "allowPrivilegeEscalation: false\n            privileged: true"),
			want: "privileged",
		},
		{
			name: "host network",
			edit: replace("      serviceAccountName: holos-agent", "      hostNetwork: true\n      serviceAccountName: holos-agent"),
			want: "host's network",
		},
		{
			name: "hostPath",
			edit: replace("        - name: tmp\n          emptyDir: {}", "        - name: tmp\n          hostPath:\n            path: /tmp"),
			want: "hostPath",
		},
		{
			name: "no token",
			edit: replace("automountServiceAccountToken: true", "automountServiceAccountToken: false"),
			want: "automountServiceAccountToken",
		},
		{
			name: "cluster-admin",
			edit: replace("  kind: ClusterRole\n  name: admin", "  kind: ClusterRole\n  name: cluster-admin"),
			want: "must bind the ClusterRole admin",
		},
		{
			name: "second subject",
			edit: replace("roleRef:\n  apiGroup: rbac.authorization.k8s.io\n  kind: ClusterRole\n  name: admin\nsubjects:\n", "roleRef:\n  apiGroup: rbac.authorization.k8s.io\n  kind: ClusterRole\n  name: admin\nsubjects:\n  - kind: ServiceAccount\n    name: default\n"),
			want: "ServiceAccount holos-agent of its own namespace alone",
		},
		{
			name: "subject in another namespace",
			edit: replace("  name: admin\nsubjects:\n  - kind: ServiceAccount\n    name: holos-agent\n", "  name: admin\nsubjects:\n  - kind: ServiceAccount\n    name: holos-agent\n    namespace: kube-system\n"),
			want: "ServiceAccount holos-agent of its own namespace alone",
		},
		{
			name: "status data",
			edit: replace("  name: holos-agent-status\n  labels:\n    app.kubernetes.io/name: holos-agent\n    app.kubernetes.io/part-of: holos\n", "  name: holos-agent-status\n  labels:\n    app.kubernetes.io/name: holos-agent\n    app.kubernetes.io/part-of: holos\ndata:\n  status.json: '{}'\n"),
			want: "must hold no data",
		},
		{
			name: "no network policy",
			edit: func(s string) string {
				start := strings.Index(s, "apiVersion: networking.k8s.io/v1")
				end := strings.Index(s, "apiVersion: apps/v1")
				return s[:start] + s[end:]
			},
			want: "want one NetworkPolicy holos-agent, found 0",
		},
		{
			name: "ingress",
			edit: replace("  egress:\n", "  ingress:\n    - {}\n  egress:\n"),
			want: "must allow no ingress",
		},
		{
			name: "egress port",
			edit: replace("          port: 6443", "          port: 80"),
			want: "allows TCP/80",
		},
		{
			name: "egress every port",
			edit: replace("  egress:\n", "  egress:\n    - to:\n        - ipBlock:\n            cidr: 0.0.0.0/0\n"),
			want: "allows every port",
		},
		{
			name: "selects another pod",
			edit: replace("  podSelector:\n    matchLabels:\n      app.kubernetes.io/name: holos-agent", "  podSelector:\n    matchLabels:\n      app.kubernetes.io/name: other"),
			want: "does not select the agent's pod",
		},
		{
			name: "volume kept",
			edit: func(s string) string { return strings.Replace(s, "whenDeleted: Delete", "whenDeleted: Retain", 1) },
			want: "whenDeleted",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := check(strings.NewReader(tt.edit(base)), agent)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("want an error with %q, got %v", tt.want, err)
			}
		})
	}
}

// replace returns an edit that replaces old, which must be in the manifest,
// with new.
func replace(old, new string) func(string) string {
	return func(s string) string {
		if !strings.Contains(s, old) {
			panic("the manifest does not hold " + old)
		}
		return strings.Replace(s, old, new, 1)
	}
}

func add(doc string) func(string) string {
	return func(s string) string { return s + doc }
}
