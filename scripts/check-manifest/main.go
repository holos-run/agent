// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Command check-manifest checks the rendered holos-agent.yaml. A product
// engineer applies it with only the rights of their own namespace, so it must
// hold namespaced kinds alone, set no namespace, and pin each image by digest.
//
//	go run ./scripts/check-manifest holos-agent.yaml
package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// allowed are the kinds the agent needs. Each is namespaced.
var allowed = map[string]bool{
	"ServiceAccount": true,
	"StatefulSet":    true,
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

var pinned = regexp.MustCompile(`^[a-z0-9.:/_-]+@sha256:[0-9a-f]{64}$`)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: check-manifest <holos-agent.yaml>")
		os.Exit(2)
	}
	f, err := os.Open(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "check-manifest:", err)
		os.Exit(2)
	}
	defer func() { _ = f.Close() }()
	if err := check(f); err != nil {
		fmt.Fprintf(os.Stderr, "check-manifest: %s:\n%v\n", os.Args[1], err)
		os.Exit(1)
	}
}

// object is the part of a Kubernetes object the check reads.
type object struct {
	Kind     string `yaml:"kind"`
	Metadata struct {
		Name      string  `yaml:"name"`
		Namespace *string `yaml:"namespace"`
	} `yaml:"metadata"`
	Spec struct {
		Template struct {
			Spec podSpec `yaml:"spec"`
		} `yaml:"template"`
		PersistentVolumeClaimRetentionPolicy struct {
			WhenDeleted string `yaml:"whenDeleted"`
		} `yaml:"persistentVolumeClaimRetentionPolicy"`
	} `yaml:"spec"`
}

type podSpec struct {
	HostNetwork     bool `yaml:"hostNetwork"`
	HostPID         bool `yaml:"hostPID"`
	HostIPC         bool `yaml:"hostIPC"`
	SecurityContext struct {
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

// check returns every problem it finds in the documents of r, joined.
func check(r io.Reader) error {
	dec := yaml.NewDecoder(r)
	var errs []error
	kinds := map[string]int{}
	for i := 0; ; i++ {
		var obj *object
		err := dec.Decode(&obj)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("document %d: %w", i, err)
		}
		if obj == nil {
			continue
		}
		what := fmt.Sprintf("%s %q", obj.Kind, obj.Metadata.Name)
		kinds[obj.Kind]++
		switch {
		case clusterScoped[obj.Kind]:
			errs = append(errs, fmt.Errorf("%s: cluster-scoped, which a namespace owner cannot make", what))
		case !allowed[obj.Kind]:
			errs = append(errs, fmt.Errorf("%s: not one of the kinds the agent needs", what))
		}
		if obj.Metadata.Namespace != nil {
			errs = append(errs, fmt.Errorf("%s: sets metadata.namespace; kubectl apply -n must decide it", what))
		}
		if obj.Kind == "StatefulSet" {
			errs = append(errs, checkStatefulSet(obj, what)...)
		}
	}
	for _, k := range []string{"ServiceAccount", "StatefulSet"} {
		if kinds[k] != 1 {
			errs = append(errs, fmt.Errorf("want one %s, found %d", k, kinds[k]))
		}
	}
	return errors.Join(errs...)
}

func checkStatefulSet(obj *object, what string) []error {
	var errs []error
	spec := obj.Spec.Template.Spec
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
	if got := obj.Spec.PersistentVolumeClaimRetentionPolicy.WhenDeleted; got != "Delete" {
		errs = append(errs, fmt.Errorf("%s: persistentVolumeClaimRetentionPolicy.whenDeleted is %q: want Delete", what, got))
	}
	return errs
}

func isTrue(b *bool) bool { return b != nil && *b }
