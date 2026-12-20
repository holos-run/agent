// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Command check-manifest checks the release's plain YAML: the rendered
// holos-agent.yaml, holos-agent-stacks-rbac.yaml and holos-broker.yaml.
//
// A product engineer
// applies them with only the rights of their own namespace, and a bank's
// reviewer reads them before they do, so each must hold exactly its objects,
// each namespaced, none setting a namespace, the images pinned by digest,
// the agent's rights no more than admin in the namespace and reading Stacks,
// and its network no more than docs/rbac-and-egress.md states.
//
// A platform engineer applies holos-broker.yaml with the rights of a
// cluster admin, so it may hold the cluster-scoped kinds it names, and no
// others: see checkBroker. The project agent's files never may.
//
//	go run ./scripts/check-manifest holos-agent.yaml holos-agent-stacks-rbac.yaml holos-broker.yaml
//
// Which objects a file must hold follows from its name.
package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// The fixed names of the agent's objects.
const (
	agentName  = "holos-agent"
	statusName = "holos-agent-status"
	stacksName = "holos-agent-stacks"
)

// files are the objects each file must hold, by kind and name, by the
// file's name. Each object is namespaced.
var files = map[string][]string{
	"holos-agent.yaml": {
		"ServiceAccount/" + agentName,
		"RoleBinding/" + agentName,
		"ConfigMap/" + statusName,
		"NetworkPolicy/" + agentName,
		"StatefulSet/" + agentName,
	},
	"holos-agent-stacks-rbac.yaml": {
		"Role/" + stacksName,
		"RoleBinding/" + stacksName,
	},
}

// clusterScoped are kinds a namespace owner cannot make. They are named, so
// the error says why.
var clusterScoped = map[string]bool{
	"ClusterRole":                    true,
	"ClusterRoleBinding":             true,
	"Namespace":                      true,
	"CustomResourceDefinition":       true,
	"MutatingWebhookConfiguration":   true,
	"ValidatingWebhookConfiguration": true,
	"PersistentVolume":               true,
	"StorageClass":                   true,
	"PriorityClass":                  true,
	"APIService":                     true,
}

// egressPorts are the only ports the NetworkPolicy may allow out.
var egressPorts = map[string]bool{
	"UDP/53":   true,
	"TCP/53":   true,
	"TCP/443":  true,
	"TCP/6443": true,
}

var pinned = regexp.MustCompile(`^[a-z0-9.:/_-]+@sha256:[0-9a-f]{64}$`)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: check-manifest <holos-agent.yaml|holos-agent-stacks-rbac.yaml|holos-broker.yaml>...")
		os.Exit(2)
	}
	failed := false
	for _, name := range os.Args[1:] {
		var err error
		if filepath.Base(name) == brokerFile {
			err = checkBrokerFile(name)
		} else {
			want, ok := files[filepath.Base(name)]
			if !ok {
				fmt.Fprintf(os.Stderr, "check-manifest: %s: want holos-agent.yaml, holos-agent-stacks-rbac.yaml or holos-broker.yaml\n", name)
				os.Exit(2)
			}
			err = checkFile(name, want)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "check-manifest: %s:\n%v\n", name, err)
			failed = true
		}
	}
	if failed {
		os.Exit(1)
	}
}

func checkFile(name string, want []string) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return check(f, want)
}

// meta is the part of every object the check reads.
type meta struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name      string  `yaml:"name"`
		Namespace *string `yaml:"namespace"`
	} `yaml:"metadata"`
}

type statefulSet struct {
	Spec struct {
		Template struct {
			Metadata struct {
				Labels map[string]string `yaml:"labels"`
			} `yaml:"metadata"`
			Spec podSpec `yaml:"spec"`
		} `yaml:"template"`
		PersistentVolumeClaimRetentionPolicy struct {
			WhenDeleted string `yaml:"whenDeleted"`
		} `yaml:"persistentVolumeClaimRetentionPolicy"`
	} `yaml:"spec"`
}

type podSpec struct {
	ServiceAccountName           string `yaml:"serviceAccountName"`
	AutomountServiceAccountToken *bool  `yaml:"automountServiceAccountToken"`
	HostNetwork                  bool   `yaml:"hostNetwork"`
	HostPID                      bool   `yaml:"hostPID"`
	HostIPC                      bool   `yaml:"hostIPC"`
	SecurityContext              struct {
		RunAsNonRoot *bool `yaml:"runAsNonRoot"`
	} `yaml:"securityContext"`
	Volumes []struct {
		Name     string `yaml:"name"`
		HostPath any    `yaml:"hostPath"`
	} `yaml:"volumes"`
	Containers     []container `yaml:"containers"`
	InitContainers []container `yaml:"initContainers"`
}

type container struct {
	Name            string `yaml:"name"`
	Image           string `yaml:"image"`
	SecurityContext struct {
		RunAsNonRoot             *bool `yaml:"runAsNonRoot"`
		Privileged               *bool `yaml:"privileged"`
		AllowPrivilegeEscalation *bool `yaml:"allowPrivilegeEscalation"`
		ReadOnlyRootFilesystem   *bool `yaml:"readOnlyRootFilesystem"`
		Capabilities             struct {
			Add  []string `yaml:"add"`
			Drop []string `yaml:"drop"`
		} `yaml:"capabilities"`
	} `yaml:"securityContext"`
}

type roleBinding struct {
	RoleRef struct {
		APIGroup string `yaml:"apiGroup"`
		Kind     string `yaml:"kind"`
		Name     string `yaml:"name"`
	} `yaml:"roleRef"`
	Subjects []struct {
		Kind      string `yaml:"kind"`
		Name      string `yaml:"name"`
		Namespace string `yaml:"namespace"`
	} `yaml:"subjects"`
}

type policyRule struct {
	APIGroups       []string `yaml:"apiGroups"`
	Resources       []string `yaml:"resources"`
	Verbs           []string `yaml:"verbs"`
	ResourceNames   []string `yaml:"resourceNames"`
	NonResourceURLs []string `yaml:"nonResourceURLs"`
}

type role struct {
	Rules []policyRule `yaml:"rules"`
}

type configMap struct {
	Data       map[string]string `yaml:"data"`
	BinaryData map[string]string `yaml:"binaryData"`
}

type networkPolicy struct {
	Spec struct {
		PodSelector struct {
			MatchLabels      map[string]string `yaml:"matchLabels"`
			MatchExpressions []any             `yaml:"matchExpressions"`
		} `yaml:"podSelector"`
		PolicyTypes []string `yaml:"policyTypes"`
		Ingress     []any    `yaml:"ingress"`
		Egress      []struct {
			To    []any `yaml:"to"`
			Ports []struct {
				Protocol string `yaml:"protocol"`
				Port     any    `yaml:"port"`
				EndPort  *int   `yaml:"endPort"`
			} `yaml:"ports"`
		} `yaml:"egress"`
	} `yaml:"spec"`
}

// check returns every problem it finds in the documents of r, which must hold
// the objects want, joined.
func check(r io.Reader, want []string) error {
	dec := yaml.NewDecoder(r)
	var errs []error
	seen := map[string]int{}
	var podLabels map[string]string
	var policySelector map[string]string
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
		switch {
		case clusterScoped[m.Kind]:
			errs = append(errs, fmt.Errorf("%s: cluster-scoped, which a namespace owner cannot make", what))
		case !slices.Contains(want, key):
			errs = append(errs, fmt.Errorf("%s: not one of the objects of this file", what))
		}
		if m.Metadata.Namespace != nil {
			errs = append(errs, fmt.Errorf("%s: sets metadata.namespace; kubectl apply -n must decide it", what))
		}
		switch key {
		case "StatefulSet/" + agentName:
			var s statefulSet
			if err := doc.Decode(&s); err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			errs = append(errs, checkStatefulSet(&s, what, agentName)...)
			podLabels = s.Spec.Template.Metadata.Labels
		case "RoleBinding/" + agentName:
			errs = append(errs, checkRoleBinding(&doc, what, "ClusterRole", "admin", agentName, "")...)
		case "RoleBinding/" + stacksName:
			errs = append(errs, checkRoleBinding(&doc, what, "Role", stacksName, agentName, "")...)
		case "Role/" + stacksName:
			var r role
			if err := doc.Decode(&r); err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			stacks := policyRule{
				APIGroups: []string{"api.holos.run"},
				Resources: []string{"stacks"},
				Verbs:     []string{"get", "list", "watch"},
			}
			if len(r.Rules) != 1 || !equalRule(r.Rules[0], stacks) {
				errs = append(errs, fmt.Errorf("%s: must grant get, list and watch on stacks.api.holos.run alone", what))
			}
		case "ConfigMap/" + statusName:
			var c configMap
			if err := doc.Decode(&c); err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			// Applying it again must leave what the agent wrote.
			if c.Data != nil || c.BinaryData != nil {
				errs = append(errs, fmt.Errorf("%s: must hold no data, which the agent writes", what))
			}
		case "NetworkPolicy/" + agentName:
			var n networkPolicy
			if err := doc.Decode(&n); err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			errs = append(errs, checkNetworkPolicy(&n, what)...)
			policySelector = n.Spec.PodSelector.MatchLabels
		}
	}
	for _, key := range want {
		if seen[key] != 1 {
			errs = append(errs, fmt.Errorf("want one %s, found %d", strings.Replace(key, "/", " ", 1), seen[key]))
		}
	}
	if slices.Contains(want, "StatefulSet/"+agentName) && (len(policySelector) == 0 || !selects(policySelector, podLabels)) {
		errs = append(errs, fmt.Errorf("NetworkPolicy %q: its podSelector %v does not select the agent's pod, labelled %v", agentName, policySelector, podLabels))
	}
	return errors.Join(errs...)
}

// checkStatefulSet checks the StatefulSet of a program that runs as the
// ServiceAccount sa.
func checkStatefulSet(s *statefulSet, what, sa string) []error {
	var errs []error
	spec := s.Spec.Template.Spec
	if spec.ServiceAccountName != sa {
		errs = append(errs, fmt.Errorf("%s: must run as the ServiceAccount %s", what, sa))
	}
	if !isTrue(spec.AutomountServiceAccountToken) {
		errs = append(errs, fmt.Errorf("%s: must set automountServiceAccountToken: true; the agent uses the Kubernetes API", what))
	}
	if spec.HostNetwork || spec.HostPID || spec.HostIPC {
		errs = append(errs, fmt.Errorf("%s: uses the host's network, PID or IPC namespace", what))
	}
	for _, v := range spec.Volumes {
		if v.HostPath != nil {
			errs = append(errs, fmt.Errorf("%s: volume %q is a hostPath", what, v.Name))
		}
	}
	for _, c := range append(spec.InitContainers, spec.Containers...) {
		cw := fmt.Sprintf("%s container %q", what, c.Name)
		if !pinned.MatchString(c.Image) {
			errs = append(errs, fmt.Errorf("%s: image %q is not pinned by digest", cw, strings.TrimSpace(c.Image)))
		}
		sc := c.SecurityContext
		nonRoot := spec.SecurityContext.RunAsNonRoot
		if sc.RunAsNonRoot != nil {
			nonRoot = sc.RunAsNonRoot
		}
		if !isTrue(nonRoot) {
			errs = append(errs, fmt.Errorf("%s: must set runAsNonRoot: true", cw))
		}
		if isTrue(sc.Privileged) {
			errs = append(errs, fmt.Errorf("%s: must not be privileged", cw))
		}
		if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
			errs = append(errs, fmt.Errorf("%s: must set allowPrivilegeEscalation: false", cw))
		}
		if !isTrue(sc.ReadOnlyRootFilesystem) {
			errs = append(errs, fmt.Errorf("%s: must set readOnlyRootFilesystem: true", cw))
		}
		if !slices.Contains(sc.Capabilities.Drop, "ALL") || len(sc.Capabilities.Add) > 0 {
			errs = append(errs, fmt.Errorf("%s: must drop ALL capabilities and add none", cw))
		}
	}
	// The volume holds the site's identity, which must not outlive the agent.
	if got := s.Spec.PersistentVolumeClaimRetentionPolicy.WhenDeleted; got != "Delete" {
		errs = append(errs, fmt.Errorf("%s: persistentVolumeClaimRetentionPolicy.whenDeleted is %q: want Delete", what, got))
	}
	return errs
}

// checkRoleBinding checks that the RoleBinding or ClusterRoleBinding in doc
// binds the role of the kind and name given to the ServiceAccount sa alone,
// of the namespace ns: the RoleBinding's own namespace when ns is empty.
func checkRoleBinding(doc *yaml.Node, what, kind, name, sa, ns string) []error {
	var rb roleBinding
	if err := doc.Decode(&rb); err != nil {
		return []error{fmt.Errorf("%s: %w", what, err)}
	}
	var errs []error
	if rb.RoleRef.APIGroup != "rbac.authorization.k8s.io" || rb.RoleRef.Kind != kind || rb.RoleRef.Name != name {
		errs = append(errs, fmt.Errorf("%s: must bind the %s %s, not the %s %s", what, kind, name, rb.RoleRef.Kind, rb.RoleRef.Name))
	}
	if len(rb.Subjects) != 1 || rb.Subjects[0].Kind != "ServiceAccount" || rb.Subjects[0].Name != sa || rb.Subjects[0].Namespace != ns {
		if ns == "" {
			errs = append(errs, fmt.Errorf("%s: must bind the ServiceAccount %s of its own namespace alone", what, sa))
		} else {
			errs = append(errs, fmt.Errorf("%s: must bind the ServiceAccount %s of the namespace %s alone", what, sa, ns))
		}
	}
	return errs
}

func checkNetworkPolicy(n *networkPolicy, what string) []error {
	var errs []error
	types := slices.Clone(n.Spec.PolicyTypes)
	slices.Sort(types)
	if !slices.Equal(types, []string{"Egress", "Ingress"}) {
		errs = append(errs, fmt.Errorf("%s: policyTypes must be Ingress and Egress", what))
	}
	if len(n.Spec.PodSelector.MatchExpressions) > 0 {
		errs = append(errs, fmt.Errorf("%s: podSelector must select by matchLabels alone", what))
	}
	if len(n.Spec.Ingress) > 0 {
		errs = append(errs, fmt.Errorf("%s: must allow no ingress", what))
	}
	if len(n.Spec.Egress) == 0 {
		errs = append(errs, fmt.Errorf("%s: must allow DNS and TCP 443 and 6443 out", what))
	}
	for i, e := range n.Spec.Egress {
		// A rule with no ports allows every port.
		if len(e.Ports) == 0 {
			errs = append(errs, fmt.Errorf("%s: egress rule %d allows every port", what, i))
		}
		for _, p := range e.Ports {
			proto := p.Protocol
			if proto == "" {
				proto = "TCP"
			}
			port := fmt.Sprintf("%s/%v", proto, p.Port)
			if !egressPorts[port] || p.EndPort != nil {
				errs = append(errs, fmt.Errorf("%s: egress rule %d allows %s; want only UDP and TCP 53, and TCP 443 and 6443", what, i, port))
			}
		}
	}
	return errs
}

// selects reports whether a selector of matchLabels selects labels.
func selects(selector, labels map[string]string) bool {
	for k, v := range selector {
		if labels[k] != v {
			return false
		}
	}
	return true
}

func equalRule(a, b policyRule) bool {
	return slices.Equal(a.APIGroups, b.APIGroups) &&
		slices.Equal(a.Resources, b.Resources) &&
		slices.Equal(a.Verbs, b.Verbs) &&
		len(a.ResourceNames) == 0 && len(a.NonResourceURLs) == 0
}

func isTrue(b *bool) bool { return b != nil && *b }
