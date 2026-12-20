// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// The broker's file and the fixed names of its objects.
const (
	brokerFile       = "holos-broker.yaml"
	brokerName       = "holos-broker"
	brokerNamespace  = "holos-broker"
	brokerStatusName = "holos-broker-status"
	// brokerPlacementsName is the ConfigMap the broker keeps what it holds
	// of each placement in.
	brokerPlacementsName = "holos-broker-placements"
)

// brokerObjects are the objects holos-broker.yaml must hold, by kind and
// name. The Namespace, the ClusterRole and the ClusterRoleBinding are the
// only cluster-scoped objects it may hold; every other is in the broker's
// namespace and names it.
var brokerObjects = []string{
	"Namespace/" + brokerNamespace,
	"ServiceAccount/" + brokerName,
	"Role/" + brokerName,
	"RoleBinding/" + brokerName,
	"ClusterRole/" + brokerName,
	"ClusterRoleBinding/" + brokerName,
	"ConfigMap/" + brokerStatusName,
	"ConfigMap/" + brokerPlacementsName,
	"NetworkPolicy/" + brokerName,
	"StatefulSet/" + brokerName,
}

// brokerClusterScoped are the cluster-scoped kinds of brokerObjects.
var brokerClusterScoped = map[string]bool{
	"Namespace":          true,
	"ClusterRole":        true,
	"ClusterRoleBinding": true,
}

// The broker's rights, exactly. The Role lets it read and delete its
// provisioning Secret, write its status and keep what it holds of each
// placement in its own namespace; the
// ClusterRole lets it read the namespace kube-system, whose UID names the
// cluster. Each names the objects it covers. A later release that needs
// more rights changes these with the manifest.
var (
	brokerRoleRules = []policyRule{
		{APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{"holos-broker-provisioning"}, Verbs: []string{"get", "delete"}},
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{brokerStatusName}, Verbs: []string{"get", "patch"}},
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{brokerPlacementsName}, Verbs: []string{"get", "patch"}},
	}
	brokerClusterRoleRules = []policyRule{
		{APIGroups: []string{""}, Resources: []string{"namespaces"}, ResourceNames: []string{"kube-system"}, Verbs: []string{"get"}},
	}
)

func checkBrokerFile(name string) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return checkBroker(f)
}

// checkBroker returns every problem it finds in holos-broker.yaml, joined.
// It holds the broker to the same pod, image and network rules as the
// project agent, to one replica, and to exactly the rights the broker's
// rules above name.
func checkBroker(r io.Reader) error {
	dec := yaml.NewDecoder(r)
	var errs []error
	seen := map[string]int{}
	var podLabels, policySelector map[string]string
	for i := 0; ; i++ {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("document %d: %w", i, err)
		}
		var m meta
		if err := doc.Decode(&m); err != nil {
			return fmt.Errorf("document %d: %w", i, err)
		}
		if m.Kind == "" && m.Metadata.Name == "" {
			continue
		}
		key := m.Kind + "/" + m.Metadata.Name
		what := fmt.Sprintf("%s %q", m.Kind, m.Metadata.Name)
		seen[key]++
		if !slices.Contains(brokerObjects, key) {
			errs = append(errs, fmt.Errorf("%s: not one of the objects of this file", what))
			continue
		}
		switch {
		case brokerClusterScoped[m.Kind] && m.Metadata.Namespace != nil:
			errs = append(errs, fmt.Errorf("%s: cluster-scoped, and sets metadata.namespace", what))
		case !brokerClusterScoped[m.Kind] && (m.Metadata.Namespace == nil || *m.Metadata.Namespace != brokerNamespace):
			errs = append(errs, fmt.Errorf("%s: must set metadata.namespace to %s", what, brokerNamespace))
		}
		switch m.Kind {
		case "Namespace":
			var n struct {
				Metadata struct {
					Labels map[string]string `yaml:"labels"`
				} `yaml:"metadata"`
			}
			if err := doc.Decode(&n); err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			if got := n.Metadata.Labels["pod-security.kubernetes.io/enforce"]; got != "restricted" {
				errs = append(errs, fmt.Errorf("%s: must label pod-security.kubernetes.io/enforce: restricted, not %q", what, got))
			}
		case "StatefulSet":
			var s statefulSet
			var replicas struct {
				Spec struct {
					Replicas *int `yaml:"replicas"`
				} `yaml:"spec"`
			}
			if err := doc.Decode(&s); err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			if err := doc.Decode(&replicas); err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			errs = append(errs, checkStatefulSet(&s, what, brokerName)...)
			if n := replicas.Spec.Replicas; n == nil || *n != 1 {
				errs = append(errs, fmt.Errorf("%s: must set replicas: 1; one broker runs on a cluster, with one identity", what))
			}
			podLabels = s.Spec.Template.Metadata.Labels
		case "RoleBinding":
			errs = append(errs, checkRoleBinding(&doc, what, "Role", brokerName, brokerName, brokerNamespace)...)
		case "ClusterRoleBinding":
			errs = append(errs, checkRoleBinding(&doc, what, "ClusterRole", brokerName, brokerName, brokerNamespace)...)
		case "Role":
			errs = append(errs, checkRules(&doc, what, brokerRoleRules)...)
		case "ClusterRole":
			errs = append(errs, checkRules(&doc, what, brokerClusterRoleRules)...)
		case "ConfigMap":
			var c configMap
			if err := doc.Decode(&c); err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			if c.Data != nil || c.BinaryData != nil {
				errs = append(errs, fmt.Errorf("%s: must hold no data, which the broker writes", what))
			}
		case "NetworkPolicy":
			var n networkPolicy
			if err := doc.Decode(&n); err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			errs = append(errs, checkNetworkPolicy(&n, what)...)
			policySelector = n.Spec.PodSelector.MatchLabels
		}
	}
	for _, key := range brokerObjects {
		if seen[key] != 1 {
			errs = append(errs, fmt.Errorf("want one %s, found %d", strings.Replace(key, "/", " ", 1), seen[key]))
		}
	}
	if len(policySelector) == 0 || !selects(policySelector, podLabels) {
		errs = append(errs, fmt.Errorf("NetworkPolicy %q: its podSelector %v does not select the broker's pod, labelled %v", brokerName, policySelector, podLabels))
	}
	return errors.Join(errs...)
}

// checkRules checks that the Role or ClusterRole in doc grants exactly the
// rules want, in order, and holds no aggregation rule.
func checkRules(doc *yaml.Node, what string, want []policyRule) []error {
	var r struct {
		Rules           []policyRule `yaml:"rules"`
		AggregationRule any          `yaml:"aggregationRule"`
	}
	if err := doc.Decode(&r); err != nil {
		return []error{fmt.Errorf("%s: %w", what, err)}
	}
	if r.AggregationRule != nil {
		return []error{fmt.Errorf("%s: must not aggregate other roles", what)}
	}
	ok := len(r.Rules) == len(want)
	for i := 0; ok && i < len(want); i++ {
		got := r.Rules[i]
		ok = slices.Equal(got.APIGroups, want[i].APIGroups) &&
			slices.Equal(got.Resources, want[i].Resources) &&
			slices.Equal(got.ResourceNames, want[i].ResourceNames) &&
			slices.Equal(got.Verbs, want[i].Verbs) &&
			len(got.NonResourceURLs) == 0
	}
	if !ok {
		return []error{fmt.Errorf("%s: must grant exactly %s", what, describeRules(want))}
	}
	return nil
}

func describeRules(rules []policyRule) string {
	var parts []string
	for _, r := range rules {
		parts = append(parts, fmt.Sprintf("%s on %s %s", strings.Join(r.Verbs, " and "), r.Resources[0], strings.Join(r.ResourceNames, ", ")))
	}
	return strings.Join(parts, "; ")
}
