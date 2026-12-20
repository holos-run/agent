// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package facts

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestFromEnv(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		want    Site
		wantErr string
	}{
		{
			name: "all set",
			env: map[string]string{
				NamespaceEnv:    "tax-team",
				OrganizationEnv: "acme",
				ProjectEnv:      "tax",
				DeliveryModeEnv: "ChangeTicket",
			},
			want: Site{
				Namespace:    "tax-team",
				Organization: "acme",
				Project:      "tax",
				AgentVersion: "v0.1.0",
				DeliveryMode: ChangeTicket,
			},
		},
		{
			name: "only the namespace",
			env:  map[string]string{NamespaceEnv: "tax-team"},
			want: Site{
				Namespace:    "tax-team",
				AgentVersion: "v0.1.0",
				DeliveryMode: OverTheAir,
			},
		},
		{
			name:    "no namespace",
			env:     map[string]string{OrganizationEnv: "acme"},
			wantErr: "namespace is empty",
		},
		{
			name: "unknown delivery mode",
			env: map[string]string{
				NamespaceEnv:    "tax-team",
				DeliveryModeEnv: "overtheair",
			},
			wantErr: `delivery mode is "overtheair"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := FromEnv(AgentEnv, env(tt.env), "v0.1.0")
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want an error with %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestEnrolled(t *testing.T) {
	tests := []struct {
		name string
		env  Site
		want Site
	}{
		{
			name: "from enrollment",
			env:  Site{Namespace: "tax-team"},
			want: Site{Namespace: "tax-team", Organization: "acme", Project: "tax"},
		},
		{
			name: "the environment overrides",
			env:  Site{Namespace: "tax-team", Organization: "other", Project: "books"},
			want: Site{Namespace: "tax-team", Organization: "other", Project: "books"},
		},
		{
			name: "the environment overrides only the project",
			env:  Site{Namespace: "tax-team", Project: "books"},
			want: Site{Namespace: "tax-team", Organization: "acme", Project: "books"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.env.Enrolled("acme", "tax"); got != tt.want {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
		})
	}
	// Before enrollment there is neither, and the facts stay as they are.
	if got := (Site{Namespace: "tax-team"}).Enrolled("", ""); got != (Site{Namespace: "tax-team"}) {
		t.Fatalf("before enrollment got %+v", got)
	}
}

func TestMap(t *testing.T) {
	s := Site{
		Namespace:    "tax-team",
		Organization: "acme",
		Project:      "tax",
		AgentVersion: "v0.1.0",
		DeliveryMode: OverTheAir,
	}
	want := map[string]any{
		"namespace":     "tax-team",
		"organization":  "acme",
		"project":       "tax",
		"agent_version": "v0.1.0",
		"delivery_mode": "OverTheAir",
	}
	if got := s.Map(); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestWriteRead(t *testing.T) {
	dir := t.TempDir()
	want := Site{
		Namespace:    "tax-team",
		Organization: "acme",
		Project:      "tax",
		AgentVersion: "v0.1.0",
		DeliveryMode: ChangeTicket,
	}
	if err := Write(dir, want); err != nil {
		t.Fatal(err)
	}
	got, err := Read(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}

	// Write leaves only the facts file behind.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != FileName {
		t.Fatalf("want only %s in the directory, got %v", FileName, entries)
	}
}

func TestReadErrors(t *testing.T) {
	tests := []struct {
		name    string
		content string // empty means no file
		wantErr string
	}{
		{name: "no file", wantErr: "no such file"},
		{name: "not JSON", content: "namespace: tax-team", wantErr: "invalid character"},
		{name: "invalid", content: `{"namespace": "", "delivery_mode": "OverTheAir"}`, wantErr: "namespace is empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			if tt.content != "" {
				if err := os.WriteFile(filepath.Join(dir, FileName), []byte(tt.content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			_, err := Read(dir)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("want an error with %q, got %v", tt.wantErr, err)
			}
		})
	}
}

// TestFromEnvWithoutDeliveryMode checks the facts of a program whose
// environment names no delivery mode, as a broker's: the site has none,
// and its map reports none, but reports the kube-system UID once set.
func TestFromEnvWithoutDeliveryMode(t *testing.T) {
	brokerEnv := Env{Namespace: "HOLOS_BROKER_NAMESPACE"}
	s, err := FromEnv(brokerEnv, env(map[string]string{
		"HOLOS_BROKER_NAMESPACE": "holos-broker",
		DeliveryModeEnv:          "ChangeTicket",
	}), "v0.6.0")
	if err != nil {
		t.Fatal(err)
	}
	want := Site{Namespace: "holos-broker", AgentVersion: "v0.6.0"}
	if s != want {
		t.Fatalf("got %+v, want %+v", s, want)
	}
	m := s.Map()
	if _, ok := m["delivery_mode"]; ok {
		t.Errorf("the map reports a delivery mode: %v", m)
	}
	if _, ok := m[KubeSystemUIDKey]; ok {
		t.Errorf("the map reports a kube-system UID before one is set: %v", m)
	}
	s.KubeSystemUID = "0b6f1c62-4a0e-4c43-9d1f-2b8f8f0d6a11"
	if got := s.Map()[KubeSystemUIDKey]; got != s.KubeSystemUID {
		t.Errorf("%s = %v, want %s", KubeSystemUIDKey, got, s.KubeSystemUID)
	}
	dir := t.TempDir()
	if err := Write(dir, s); err != nil {
		t.Fatal(err)
	}
	got, err := Read(dir)
	if err != nil || got != s {
		t.Fatalf("Read = %+v, %v; want %+v", got, err, s)
	}

	if _, err := FromEnv(Env{}, env(nil), "v0.6.0"); err == nil {
		t.Error("an environment that names no namespace variable passed")
	}
}
