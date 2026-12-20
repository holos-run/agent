// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

const brokerDigest = "ghcr.io/holos-run/holos-broker@sha256:0000000000000000000000000000000000000000000000000000000000000000"

// renderBroker runs scripts/render-manifest for the broker, as the release
// does.
func renderBroker(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("../render-manifest", brokerDigest, brokerFile).Output()
	if err != nil {
		t.Fatalf("render-manifest: %v", err)
	}
	return string(out)
}

func TestBrokerRelease(t *testing.T) {
	if err := checkBroker(strings.NewReader(renderBroker(t))); err != nil {
		t.Fatalf("the rendered broker manifest fails its check:\n%v", err)
	}
}

func TestBrokerTemplateIsNotPinned(t *testing.T) {
	b, err := os.ReadFile("../../deploy/holos-broker.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkBroker(strings.NewReader(string(b))); err == nil || !strings.Contains(err.Error(), "not pinned by digest") {
		t.Fatalf("want an error for the template's placeholder image, got %v", err)
	}
}

// TestAgentRefusesBrokerObjects: the project agent's check is unchanged by
// the broker's, and still refuses each cluster-scoped kind the broker's
// file may hold.
func TestAgentRefusesBrokerObjects(t *testing.T) {
	for _, kind := range []string{"Namespace", "ClusterRole", "ClusterRoleBinding"} {
		doc := "---\napiVersion: v1\nkind: " + kind + "\nmetadata:\n  name: holos-broker\n"
		err := check(strings.NewReader(render(t)+doc), agent)
		if err == nil || !strings.Contains(err.Error(), "cluster-scoped, which a namespace owner cannot make") {
			t.Errorf("the agent's check took a %s: %v", kind, err)
		}
	}
}

func TestBrokerRefuses(t *testing.T) {
	base := renderBroker(t)
	tests := []struct {
		name string
		edit func(string) string
		want string
	}{
		{
			name: "another cluster-scoped kind",
			edit: add("---\napiVersion: admissionregistration.k8s.io/v1\nkind: ValidatingWebhookConfiguration\nmetadata:\n  name: holos-broker\n"),
			want: "not one of the objects of this file",
		},
		{
			name: "another ClusterRole",
			edit: add("---\napiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata:\n  name: x\n"),
			want: "not one of the objects of this file",
		},
		{
			name: "cluster role reads every namespace",
			edit: replace(`    resources: ["namespaces"]
    resourceNames: ["kube-system"]
`, `    resources: ["namespaces"]
`),
			want: "must grant exactly get on namespaces kube-system",
		},
		{
			name: "cluster role reads secrets",
			edit: replace(`    resources: ["namespaces"]`, `    resources: ["namespaces", "secrets"]`),
			want: "must grant exactly",
		},
		{
			name: "cluster role aggregates",
			edit: replace("kind: ClusterRole\nmetadata:\n  name: holos-broker\n", "kind: ClusterRole\nmetadata:\n  name: holos-broker\naggregationRule:\n  clusterRoleSelectors:\n    - matchLabels:\n        x: y\n"),
			want: "must not aggregate",
		},
		{
			name: "role writes every secret",
			edit: replace(`    resourceNames: ["holos-broker-provisioning"]
`, ""),
			want: "must grant exactly get and delete on secrets holos-broker-provisioning",
		},
		{
			name: "role creates",
			edit: replace(`verbs: ["get", "patch"]`, `verbs: ["get", "patch", "create"]`),
			want: "must grant exactly",
		},
		{
			name: "binds cluster-admin",
			edit: replace("  kind: ClusterRole\n  name: holos-broker\nsubjects:", "  kind: ClusterRole\n  name: cluster-admin\nsubjects:"),
			want: "must bind the ClusterRole holos-broker",
		},
		{
			name: "binds another subject",
			edit: replace("  kind: ClusterRole\n  name: holos-broker\nsubjects:\n  - kind: ServiceAccount\n    name: holos-broker\n    namespace: holos-broker\n",
				"  kind: ClusterRole\n  name: holos-broker\nsubjects:\n  - kind: ServiceAccount\n    name: holos-broker\n    namespace: default\n"),
			want: "ServiceAccount holos-broker of the namespace holos-broker alone",
		},
		{
			name: "object in another namespace",
			edit: replace("  name: holos-broker-status\n  namespace: holos-broker\n", "  name: holos-broker-status\n  namespace: default\n"),
			want: "must set metadata.namespace to holos-broker",
		},
		{
			name: "cluster-scoped with a namespace",
			edit: replace("kind: ClusterRole\nmetadata:\n  name: holos-broker\n", "kind: ClusterRole\nmetadata:\n  name: holos-broker\n  namespace: holos-broker\n"),
			want: "cluster-scoped, and sets metadata.namespace",
		},
		{
			name: "two replicas",
			edit: replace("  replicas: 1\n", "  replicas: 2\n"),
			want: "must set replicas: 1",
		},
		{
			name: "root allowed",
			edit: replace("runAsNonRoot: true", "runAsNonRoot: false"),
			want: "runAsNonRoot",
		},
		{
			name: "agent's ServiceAccount",
			edit: replace("      serviceAccountName: holos-broker", "      serviceAccountName: holos-agent"),
			want: "must run as the ServiceAccount holos-broker",
		},
		{
			name: "status data",
			edit: replace("  name: holos-broker-status\n  namespace: holos-broker\n  labels:\n    app.kubernetes.io/name: holos-broker\n    app.kubernetes.io/part-of: holos\n",
				"  name: holos-broker-status\n  namespace: holos-broker\n  labels:\n    app.kubernetes.io/name: holos-broker\n    app.kubernetes.io/part-of: holos\ndata:\n  status.json: '{}'\n"),
			want: "must hold no data",
		},
		{
			name: "egress port",
			edit: replace("          port: 6443", "          port: 80"),
			want: "allows TCP/80",
		},
		{
			name: "selects another pod",
			edit: replace("  podSelector:\n    matchLabels:\n      app.kubernetes.io/name: holos-broker", "  podSelector:\n    matchLabels:\n      app.kubernetes.io/name: other"),
			want: "does not select the broker's pod",
		},
		{
			name: "privileged namespace",
			edit: replace("pod-security.kubernetes.io/enforce: restricted", "pod-security.kubernetes.io/enforce: privileged"),
			want: "must label pod-security.kubernetes.io/enforce: restricted",
		},
		{
			name: "no Namespace",
			edit: func(s string) string {
				start := strings.Index(s, "apiVersion: v1\nkind: Namespace")
				end := strings.Index(s, "apiVersion: v1\nkind: ServiceAccount")
				return s[:start] + s[end:]
			},
			want: "want one Namespace holos-broker, found 0",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkBroker(strings.NewReader(tt.edit(base)))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("want an error with %q, got %v", tt.want, err)
			}
		})
	}
}
