// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Command check-rgd checks the release's holos-agent-rgd.yaml against its
// holos-agent.yaml, so that a HolosAgent and kubectl apply -n install the same
// agent.
//
//	go run ./scripts/check-rgd holos-agent.yaml holos-agent-rgd.yaml
//
// It checks that:
//   - the kind is HolosAgent in console.holos.run/v1alpha1, namespaced, whose
//     instance must be named holos-agent, with the spec fields deliveryMode,
//     publishRule and caBundle, each with the type, default and validation
//     specFields gives, and no other;
//   - its resources are the objects of holos-agent.yaml, in the same order;
//   - a template holds an expression only where expressions lists, and each
//     reads nothing but the instance;
//   - evaluated for an instance with the default spec, the templates are
//     those objects, unchanged, but for the RoleBinding's subject, which names
//     the instance's namespace;
//   - evaluated for an instance with every field set, they differ from those
//     objects only by the delivery mode, the publish rule and the CA;
//   - the status conditions, evaluated for the samples of status.go, are the
//     ones it gives.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"

	"github.com/google/cel-go/cel"
	"go.yaml.in/yaml/v3"
	"google.golang.org/protobuf/types/known/structpb"
)

// The kind a cluster's KRO generates from the definition.
const (
	group      = "console.holos.run"
	version    = "v1alpha1"
	kind       = "HolosAgent"
	plural     = "holosagents"
	definition = "holos-agent"
)

// ids are the resource ids of the definition, in order, and the kind and name
// of the object of holos-agent.yaml each one is.
var ids = []struct{ id, kind, name string }{
	{"serviceAccount", "ServiceAccount", "holos-agent"},
	{"roleBinding", "RoleBinding", "holos-agent"},
	{"statusConfigMap", "ConfigMap", "holos-agent-status"},
	{"networkPolicy", "NetworkPolicy", "holos-agent"},
	{"statefulSet", "StatefulSet", "holos-agent"},
}

// expressions are the only fields of the templates that may hold an
// expression, by resource id.
var expressions = map[string][]string{
	"roleBinding": {"subjects.0.namespace"},
	"statefulSet": {
		"spec.template.spec.containers.0.env",
		"spec.template.spec.containers.0.volumeMounts",
		"spec.template.spec.volumes",
	},
}

// specFields are the fields of a HolosAgent's spec, in KRO's SimpleSchema.
var specFields = map[string]string{
	"deliveryMode": `string | default=OverTheAir enum=OverTheAir,ChangeTicket`,
	"publishRule":  `string | default="" maxLength=4096`,
	"caBundle":     `string | default="" maxLength=253 pattern=^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*)?$`,
}

// The instance the templates are evaluated for.
const (
	namespace = "acme-web"
	caBundle  = "corp-ca"
	rule      = "has(fact.namespace)"
	caDir     = "/etc/holos-agent/ca"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: check-rgd <holos-agent.yaml> <holos-agent-rgd.yaml>")
		os.Exit(2)
	}
	manifest, err := os.ReadFile(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "check-rgd:", err)
		os.Exit(2)
	}
	rgd, err := os.ReadFile(os.Args[2])
	if err != nil {
		fmt.Fprintln(os.Stderr, "check-rgd:", err)
		os.Exit(2)
	}
	if err := check(string(manifest), string(rgd)); err != nil {
		fmt.Fprintf(os.Stderr, "check-rgd: %s:\n%v\n", os.Args[2], err)
		os.Exit(1)
	}
	fmt.Printf("check-rgd: %s expands into the objects of %s\n", os.Args[2], os.Args[1])
}

// check returns every problem it finds, joined.
func check(manifest, rgd string) error {
	plain, err := decode(manifest)
	if err != nil {
		return fmt.Errorf("the manifest: %w", err)
	}
	docs, err := decode(rgd)
	if err != nil {
		return fmt.Errorf("the definition: %w", err)
	}
	if len(docs) != 1 {
		return fmt.Errorf("want one document, found %d", len(docs))
	}
	def := docs[0]

	var errs []error
	if def["apiVersion"] != "kro.run/v1alpha1" || def["kind"] != "ResourceGraphDefinition" {
		errs = append(errs, errors.New("not a kro.run/v1alpha1 ResourceGraphDefinition"))
	}
	if get(def, "metadata", "name") != definition {
		errs = append(errs, fmt.Errorf("metadata.name is %v, want %s", get(def, "metadata", "name"), definition))
	}
	errs = append(errs, checkSchema(get(def, "spec", "schema"))...)

	want, err := wantTemplates(plain)
	if err != nil {
		return err
	}
	resources, _ := get(def, "spec", "resources").([]any)
	if len(resources) != len(ids) {
		errs = append(errs, fmt.Errorf("want %d resources, found %d", len(ids), len(resources)))
		return errors.Join(errs...)
	}
	templates := map[string]map[string]any{}
	for i, r := range resources {
		res, _ := r.(map[string]any)
		id := ids[i].id
		if res["id"] != id {
			errs = append(errs, fmt.Errorf("resource %d: id is %v, want %s", i, res["id"], id))
			continue
		}
		if keys := slices.Sorted(maps.Keys(res)); !slices.Equal(keys, []string{"id", "template"}) {
			errs = append(errs, fmt.Errorf("resource %s: has the fields %v, want id and template alone", id, keys))
		}
		tmpl, ok := res["template"].(map[string]any)
		if !ok {
			errs = append(errs, fmt.Errorf("resource %s: no template", id))
			continue
		}
		if md, _ := tmpl["metadata"].(map[string]any); md != nil {
			if _, ok := md["namespace"]; ok {
				errs = append(errs, fmt.Errorf("resource %s: sets metadata.namespace; a HolosAgent's children are in its own", id))
			}
		}
		for _, p := range paths(tmpl, "") {
			if !slices.Contains(expressions[id], p) {
				errs = append(errs, fmt.Errorf("resource %s: %s holds an expression, which only %v may", id, p, expressions[id]))
			}
		}
		templates[id] = tmpl
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	// An instance with the default spec.
	defaults := map[string]any{"deliveryMode": "OverTheAir", "publishRule": "", "caBundle": ""}
	got, err := evaluate(templates, defaults)
	if err != nil {
		return err
	}
	errs = append(errs, compare("an instance with the default spec", got, want)...)

	// An instance with every field set.
	set := map[string]any{"deliveryMode": "ChangeTicket", "publishRule": rule, "caBundle": caBundle}
	got, err = evaluate(templates, set)
	if err != nil {
		return err
	}
	errs = append(errs, compare("an instance with every field set", got, withSpec(want))...)

	conditions, _ := get(def, "spec", "schema", "status", "conditions").([]any)
	errs = append(errs, checkStatus(conditions)...)
	return errors.Join(errs...)
}

// checkSchema checks the kind the definition generates.
func checkSchema(s any) []error {
	schema, _ := s.(map[string]any)
	var errs []error
	for k, v := range map[string]string{
		"group": group, "kind": kind, "apiVersion": version, "plural": plural, "scope": "Namespaced",
	} {
		if schema[k] != v {
			errs = append(errs, fmt.Errorf("schema.%s is %v, want %s", k, schema[k], v))
		}
	}
	// One HolosAgent in a namespace: the API server refuses a second of the
	// one name it may have.
	if get(schema, "metadata", "validation", "name") != "enum="+definition {
		errs = append(errs, fmt.Errorf("schema.metadata.validation.name is %v, want enum=%s", get(schema, "metadata", "validation", "name"), definition))
	}
	spec, _ := schema["spec"].(map[string]any)
	if keys, want := slices.Sorted(maps.Keys(spec)), slices.Sorted(maps.Keys(specFields)); !slices.Equal(keys, want) {
		errs = append(errs, fmt.Errorf("schema.spec has the fields %v, want %v", keys, want))
	}
	for _, k := range slices.Sorted(maps.Keys(specFields)) {
		if got, ok := spec[k]; ok && got != specFields[k] {
			errs = append(errs, fmt.Errorf("schema.spec.%s is %q, want %q", k, got, specFields[k]))
		}
	}
	status, _ := schema["status"].(map[string]any)
	if keys := slices.Sorted(maps.Keys(status)); !slices.Equal(keys, []string{"conditions"}) {
		errs = append(errs, fmt.Errorf("schema.status has the fields %v, want conditions alone", keys))
	}
	return errs
}

// wantTemplates returns the objects of the manifest, by resource id, as an
// instance in namespace renders them.
func wantTemplates(plain []map[string]any) (map[string]map[string]any, error) {
	if len(plain) != len(ids) {
		return nil, fmt.Errorf("the manifest holds %d objects, want %d", len(plain), len(ids))
	}
	want := map[string]map[string]any{}
	for i, obj := range plain {
		md, _ := obj["metadata"].(map[string]any)
		key := fmt.Sprintf("%v/%v", obj["kind"], md["name"])
		if key != ids[i].kind+"/"+ids[i].name {
			return nil, fmt.Errorf("the manifest's object %d is %s, want %s/%s", i, key, ids[i].kind, ids[i].name)
		}
		want[ids[i].id] = obj
	}
	// A subject with no namespace is in the RoleBinding's own. KRO's guard on
	// Holos wants it named.
	if rb := want["roleBinding"]; rb != nil {
		if subjects, _ := rb["subjects"].([]any); len(subjects) == 1 {
			if s, ok := subjects[0].(map[string]any); ok {
				s["namespace"] = namespace
			}
		}
	}
	return want, nil
}

// withSpec returns want as an instance with every field set renders it.
func withSpec(want map[string]map[string]any) map[string]map[string]any {
	out := normalize(want).(map[string]any)
	got := map[string]map[string]any{}
	for k, v := range out {
		got[k] = v.(map[string]any)
	}
	sts := got["statefulSet"]
	pod, _ := get(sts, "spec", "template", "spec").(map[string]any)
	if pod == nil {
		return got
	}
	containers, _ := pod["containers"].([]any)
	if len(containers) == 0 {
		return got
	}
	c := containers[0].(map[string]any)
	env, _ := c["env"].([]any)
	for _, e := range env {
		e := e.(map[string]any)
		switch e["name"] {
		case "HOLOS_AGENT_DELIVERY_MODE":
			e["value"] = "ChangeTicket"
		case "HOLOS_AGENT_PUBLISH_RULE":
			e["value"] = rule
		}
	}
	c["env"] = append(env, map[string]any{"name": "SSL_CERT_DIR", "value": "/etc/ssl/certs:" + caDir})
	mounts, _ := c["volumeMounts"].([]any)
	c["volumeMounts"] = append(mounts, map[string]any{"name": "ca", "mountPath": caDir, "readOnly": true})
	volumes, _ := pod["volumes"].([]any)
	pod["volumes"] = append(volumes, map[string]any{"name": "ca", "configMap": map[string]any{"name": caBundle}})
	return got
}

func compare(what string, got, want map[string]map[string]any) []error {
	var errs []error
	g := normalize(got).(map[string]any)
	w := normalize(want).(map[string]any)
	for _, id := range ids {
		if !reflect.DeepEqual(g[id.id], w[id.id]) {
			gb, _ := json.MarshalIndent(g[id.id], "", "  ")
			wb, _ := json.MarshalIndent(w[id.id], "", "  ")
			errs = append(errs, fmt.Errorf("%s: resource %s renders\n%s\nwant\n%s", what, id.id, gb, wb))
		}
	}
	return errs
}

// evaluate returns the templates with each expression replaced by its value,
// for an instance named holos-agent in namespace with the spec given.
func evaluate(templates map[string]map[string]any, spec map[string]any) (map[string]map[string]any, error) {
	env, err := cel.NewEnv(cel.Variable("schema", cel.DynType), cel.OptionalTypes())
	if err != nil {
		return nil, err
	}
	schema := map[string]any{
		"metadata": map[string]any{"name": definition, "namespace": namespace},
		"spec":     spec,
	}
	out := map[string]map[string]any{}
	for id, tmpl := range templates {
		v, err := eval(env, schema, normalize(tmpl))
		if err != nil {
			return nil, fmt.Errorf("resource %s: %w", id, err)
		}
		out[id] = v.(map[string]any)
	}
	return out, nil
}

func eval(env *cel.Env, schema map[string]any, v any) (any, error) {
	switch v := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, e := range v {
			r, err := eval(env, schema, e)
			if err != nil {
				return nil, err
			}
			out[k] = r
		}
		return out, nil
	case []any:
		out := make([]any, len(v))
		for i, e := range v {
			r, err := eval(env, schema, e)
			if err != nil {
				return nil, err
			}
			out[i] = r
		}
		return out, nil
	case string:
		expr, ok := standalone(v)
		if !ok {
			if strings.Contains(v, "${") {
				return nil, fmt.Errorf("%q: an expression must be the whole value", v)
			}
			return v, nil
		}
		ast, iss := env.Compile(expr)
		if iss.Err() != nil {
			return nil, iss.Err()
		}
		prg, err := env.Program(ast)
		if err != nil {
			return nil, err
		}
		val, _, err := prg.Eval(map[string]any{"schema": schema})
		if err != nil {
			return nil, fmt.Errorf("%s: %w", expr, err)
		}
		pb, err := val.ConvertToNative(reflect.TypeFor[*structpb.Value]())
		if err != nil {
			return nil, fmt.Errorf("%s: %w", expr, err)
		}
		return pb.(*structpb.Value).AsInterface(), nil
	default:
		return v, nil
	}
}

// standalone returns the expression of s if s is one expression, ${...},
// and nothing else.
func standalone(s string) (string, bool) {
	if !strings.HasPrefix(s, "${") || !strings.HasSuffix(s, "}") {
		return "", false
	}
	return s[2 : len(s)-1], true
}

// paths returns the dotted paths of the fields of v that hold an expression.
func paths(v any, prefix string) []string {
	join := func(k string) string {
		if prefix == "" {
			return k
		}
		return prefix + "." + k
	}
	var out []string
	switch v := v.(type) {
	case map[string]any:
		for _, k := range slices.Sorted(maps.Keys(v)) {
			out = append(out, paths(v[k], join(k))...)
		}
	case []any:
		for i, e := range v {
			out = append(out, paths(e, join(fmt.Sprint(i)))...)
		}
	case string:
		if strings.Contains(v, "${") {
			out = append(out, prefix)
		}
	}
	return out
}

// get returns the value at the path of keys in v, or nil.
func get(v any, keys ...string) any {
	for _, k := range keys {
		m, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		v = m[k]
	}
	return v
}

// normalize returns v as encoding/json decodes it, so values from YAML and
// from CEL compare equal.
func normalize(v any) any {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		panic(err)
	}
	return out
}

// decode returns the objects of the YAML documents of s, skipping empty
// ones.
func decode(s string) ([]map[string]any, error) {
	dec := yaml.NewDecoder(strings.NewReader(s))
	var objs []map[string]any
	for i := 0; ; i++ {
		var obj map[string]any
		err := dec.Decode(&obj)
		if errors.Is(err, io.EOF) {
			return objs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("document %d: %w", i, err)
		}
		if obj != nil {
			objs = append(objs, obj)
		}
	}
}
