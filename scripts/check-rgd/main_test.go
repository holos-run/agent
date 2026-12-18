// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os/exec"
	"strings"
	"testing"
)

const digest = "ghcr.io/holos-run/agent@sha256:0000000000000000000000000000000000000000000000000000000000000000"

// render runs scripts/render-manifest, as the release does.
func render(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("../render-manifest", append([]string{digest}, args...)...).Output()
	if err != nil {
		t.Fatalf("render-manifest %v: %v", args, err)
	}
	return string(out)
}

func TestRelease(t *testing.T) {
	if err := check(render(t), render(t, "holos-agent-rgd.yaml")); err != nil {
		t.Fatalf("the rendered definition fails its check:\n%v", err)
	}
}

func TestRefuses(t *testing.T) {
	manifest := render(t)
	rgd := render(t, "holos-agent-rgd.yaml")
	tests := []struct {
		name     string
		manifest func(string) string
		rgd      func(string) string
		want     string
	}{
		{
			name:     "drifted manifest",
			manifest: replace("              memory: 512Mi", "              memory: 1Gi"),
			want:     "an instance with the default spec: resource statefulSet renders",
		},
		{
			name: "drifted env",
			rgd:  replace("'value': '/var/lib/holos-agent'", "'value': '/var/lib/other'"),
			want: "an instance with the default spec: resource statefulSet renders",
		},
		{
			name: "spec ignored",
			rgd:  replace("'value': schema.spec.deliveryMode", "'value': 'OverTheAir'"),
			want: "an instance with every field set: resource statefulSet renders",
		},
		{
			name: "CA elsewhere",
			rgd:  replace("{'name': 'ca', 'mountPath': '/etc/holos-agent/ca', 'readOnly': true}", "{'name': 'ca', 'mountPath': '/etc/ssl/certs', 'readOnly': true}"),
			want: "an instance with every field set: resource statefulSet renders",
		},
		{
			name: "image from the instance",
			rgd: func(s string) string {
				return strings.Replace(s, "image: "+digest, "image: ${schema.spec.deliveryMode}", 1)
			},
			want: "spec.template.spec.containers.0.image holds an expression",
		},
		{
			name: "interpolation",
			rgd:  replace("            namespace: ${schema.metadata.namespace}", "            namespace: ns-${schema.metadata.namespace}"),
			want: "an expression must be the whole value",
		},
		{
			name: "another spec field",
			rgd:  replace("      publishRule: string", "      image: string\n      publishRule: string"),
			want: "schema.spec has the fields",
		},
		{
			name: "any name",
			rgd:  replace("        name: enum=holos-agent", "        name: maxLength=63"),
			want: "schema.metadata.validation.name",
		},
		{
			name: "includeWhen",
			rgd:  replace("    - id: networkPolicy\n", "    - id: networkPolicy\n      includeWhen:\n        - ${schema.spec.caBundle == ''}\n"),
			want: "want id and template alone",
		},
		{
			name: "plain-only Role",
			rgd: replace("    - id: statefulSet\n", `    - id: stacksRole
      template:
        apiVersion: rbac.authorization.k8s.io/v1
        kind: Role
        metadata:
          name: holos-agent-stacks
    - id: statefulSet
`),
			want: "want 5 resources, found 6",
		},
		{
			name: "namespace",
			rgd:  replace("          name: holos-agent-status\n", "          name: holos-agent-status\n          namespace: kube-system\n"),
			want: "sets metadata.namespace",
		},
		{
			name: "Ready spoofed",
			rgd:  replace("['Running', 'Ready', 'InstanceManaged', 'GraphResolved', 'ResourcesReady']", "['Running']"),
			want: "status spoofed and malformed: the conditions are",
		},
		{
			name: "status trusted while stopped",
			rgd:  replace("status: running ? c.status : 'Unknown'", "status: c.status"),
			want: "status not running: the conditions are",
		},
		{
			name: "duplicates kept",
			rgd:  replace("!valid.exists(j, d, j < i && d.type == c.type)", "true"),
			want: "status spoofed and malformed: the conditions are",
		},
		{
			name: "default delivery mode",
			rgd:  replace("default=OverTheAir enum", "default=ChangeTicket enum"),
			want: "schema.spec.deliveryMode is",
		},
		{
			name: "publish rule unbounded",
			rgd:  replace(`publishRule: string | default="" maxLength=4096`, `publishRule: string | default=""`),
			want: "schema.spec.publishRule is",
		},
		{
			name: "plain-only object",
			manifest: func(s string) string {
				return s + "---\napiVersion: rbac.authorization.k8s.io/v1\nkind: Role\nmetadata:\n  name: holos-agent-stacks\n"
			},
			want: "the manifest holds 6 objects, want 5",
		},
		{
			name: "wrong kind",
			rgd:  replace("    kind: HolosAgent\n", "    kind: ConsoleAgent\n"),
			want: "schema.kind is ConsoleAgent",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, r := manifest, rgd
			if tt.manifest != nil {
				m = tt.manifest(m)
			}
			if tt.rgd != nil {
				r = tt.rgd(r)
			}
			err := check(m, r)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("want an error with %q, got %v", tt.want, err)
			}
		})
	}
}

// replace returns an edit that replaces old, which must be in the file, with
// new.
func replace(old, new string) func(string) string {
	return func(s string) string {
		if !strings.Contains(s, old) {
			panic("the file does not hold " + old)
		}
		return strings.Replace(s, old, new, 1)
	}
}
