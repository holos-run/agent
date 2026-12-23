// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/sirupsen/logrus"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
)

// TestHandlers registers the handlers of claims and owner changes only
// when the cluster's values of them are set, and refuses a value it cannot
// read.
func TestHandlers(t *testing.T) {
	all := map[string]string{
		clusterEnv:           "organizations/acme/clusters/dev-east",
		issuerEnv:            "https://console.example.com",
		writesBackendEnv:     "https://k8s-delegated-writes.example.svc",
		firstWriteBackendEnv: "https://k8s-delegated-first-write.example.svc",
	}
	with := func(over map[string]string) func(string) string {
		return func(k string) string {
			if v, ok := over[k]; ok {
				return v
			}
			return all[k]
		}
	}
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	log := logrus.NewEntry(logrus.New())

	h, err := handlers(with(nil), fake.NewClientset(), dyn, "holos-broker", log)
	if err != nil || h == nil {
		t.Fatalf("all values set: %v, %v", h, err)
	}
	if !h.ConstrainedImpersonation || h.Audience != all[clusterEnv] || h.Issuer != all[issuerEnv] || h.Namespace != "holos-broker" {
		t.Fatalf("handlers %+v", h)
	}

	h, err = handlers(with(map[string]string{constrainedImpersonationEnv: "false"}), fake.NewClientset(), dyn, "holos-broker", log)
	if err != nil || h.ConstrainedImpersonation {
		t.Fatalf("constrained impersonation off: %v, %v", h, err)
	}

	if h.SitesNamespace != "" {
		t.Fatalf("a sites namespace %q, where none is set", h.SitesNamespace)
	}
	h, err = handlers(with(map[string]string{sitesNamespaceEnv: "istio-ingress"}), fake.NewClientset(), dyn, "holos-broker", log)
	if err != nil || h.SitesNamespace != "istio-ingress" {
		t.Fatalf("a sites namespace: %+v, %v", h, err)
	}

	for _, k := range []string{clusterEnv, issuerEnv, writesBackendEnv, firstWriteBackendEnv} {
		h, err := handlers(with(map[string]string{k: ""}), fake.NewClientset(), dyn, "holos-broker", log)
		if err != nil || h != nil {
			t.Fatalf("without %s: %v, %v; want no handlers", k, h, err)
		}
	}

	if _, err := handlers(with(map[string]string{constrainedImpersonationEnv: "sometimes"}), fake.NewClientset(), dyn, "holos-broker", log); err == nil {
		t.Fatal("read a constrained impersonation value that is not a bool")
	}
	if _, err := handlers(with(map[string]string{firstWriteBackendEnv: "http://plain.example.svc"}), fake.NewClientset(), dyn, "holos-broker", log); err == nil {
		t.Fatal("took a Backend that is not https")
	}
}
