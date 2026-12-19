// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common"
	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"github.com/google/cel-go/common/types/traits"
	"github.com/google/cel-go/ext"
	"github.com/google/cel-go/parser"
	"google.golang.org/protobuf/types/known/structpb"
)

// A status sample is what the status conditions read: whether the agent's
// pod is ready, KRO's own conditions, and the status ConfigMap's data. want
// are the conditions the definition must write for it, each type=status/
// reason, in order, or error where an entry must fail to evaluate.
type statusSample struct {
	name    string
	ready   bool
	pending map[string]string // KRO's conditions that are not True, by type: status/reason
	data    map[string]any    // the status ConfigMap's data, or nil
	want    []string
}

var (
	running  = []string{"Running=True/PodReady", "Ready=True/AgentRunning"}
	stopped  = []string{"Running=False/PodNotReady", "Ready=False/AgentNotRunning"}
	enrolled = `{"conditions":[{"type":"Enrolled","status":"True","reason":"Provisioned","message":"enrolled"}]}`
)

var statusSamples = []statusSample{
	{name: "no data", ready: true, want: running},
	{name: "empty", ready: true, data: map[string]any{"status.json": ""}, want: running},
	{name: "enrolled", ready: true, data: map[string]any{"status.json": enrolled}, want: append(slices.Clone(running), "Enrolled=True/Provisioned")},
	{
		// What the agent writes: the time it last looked and the count of
		// reconnects beside the conditions, which the definition ignores.
		name: "as the agent writes it", ready: true,
		data: map[string]any{"status.json": `{"conditions":[` +
			`{"type":"Enrolled","status":"True","reason":"Provisioned","message":"enrolled with token tok-1, and the uplink accepted the site"},` +
			`{"type":"UplinkConnected","status":"False","reason":"Revoked","message":"nats: Authorization Violation. Remedy: read the agent's state in the Holos console"},` +
			`{"type":"Reporting","status":"True","reason":"Reported","message":"the agent reports its previews every 5m0s; it last spooled 2 at 2026-12-18T06:00:00Z"},` +
			`{"type":"IdentityValid","status":"True","reason":"IdentityExpiring","message":"the site's identity expires at 2027-01-01T00:00:00Z"}` +
			`],"lastProbeTime":"2026-12-18T06:00:00Z","uplinkReconnects":3}`},
		want: append(slices.Clone(running), "Enrolled=True/Provisioned", "UplinkConnected=False/Revoked", "Reporting=True/Reported", "IdentityValid=True/IdentityExpiring"),
	},
	{name: "not running", ready: false, data: map[string]any{"status.json": enrolled}, want: append(slices.Clone(stopped), "Enrolled=Unknown/AgentNotRunning")},
	{
		name: "KRO not ready", ready: true,
		pending: map[string]string{"ResourcesReady": "False/ResourcesNotReady"},
		want:    []string{"Running=True/PodReady", "Ready=False/ResourcesNotReady"},
	},
	{name: "a list", ready: true, data: map[string]any{"status.json": `[1, 2]`}, want: running},
	{name: "null", ready: true, data: map[string]any{"status.json": `null`}, want: running},
	{name: "conditions not a list", ready: true, data: map[string]any{"status.json": `{"conditions": "Enrolled"}`}, want: running},
	{
		name: "spoofed and malformed", ready: true,
		data: map[string]any{"status.json": `{"conditions": [
			{"type": "Running", "status": "False"},
			{"type": "Ready", "status": "False"},
			{"type": "InstanceManaged", "status": "False"},
			{"type": "GraphResolved", "status": "False"},
			{"type": "ResourcesReady", "status": "False"},
			{"type": "Enrolled", "status": "True", "reason": "Provisioned"},
			{"type": "Enrolled", "status": "False", "reason": "Second"},
			{"type": "Bad", "status": "Yes"},
			{"type": 5, "status": "True"},
			{"type": "", "status": "True"},
			{"status": "True"},
			{"type": "NoStatus"},
			"Enrolled",
			{"type": "Odd", "status": "False", "reason": 7, "message": [1]}
		]}`},
		want: append(slices.Clone(running), "Enrolled=True/Provisioned", "Odd=False/"),
	},
	// CEL cannot catch a value that is not JSON: KRO sets the state ERROR and
	// keeps the agent's last conditions.
	{name: "not JSON", ready: true, data: map[string]any{"status.json": `{`}, want: append(slices.Clone(running), "error")},
}

// checkStatus evaluates the definition's status conditions for each sample.
func checkStatus(conditions []any) []error {
	env, err := statusEnv()
	if err != nil {
		return []error{err}
	}
	var prgs []cel.Program
	for i, c := range conditions {
		s, _ := c.(string)
		expr, ok := standalone(s)
		if !ok {
			return []error{fmt.Errorf("schema.status.conditions[%d] is not one expression", i)}
		}
		a, iss := env.Compile(expr)
		if iss.Err() != nil {
			return []error{fmt.Errorf("schema.status.conditions[%d]: %w", i, iss.Err())}
		}
		prg, err := env.Program(a)
		if err != nil {
			return []error{fmt.Errorf("schema.status.conditions[%d]: %w", i, err)}
		}
		prgs = append(prgs, prg)
	}
	var errs []error
	for _, s := range statusSamples {
		got, err := evalStatus(prgs, s)
		if err != nil {
			errs = append(errs, fmt.Errorf("status %s: %w", s.name, err))
			continue
		}
		if !slices.Equal(got, s.want) {
			errs = append(errs, fmt.Errorf("status %s: the conditions are %v, want %v", s.name, got, s.want))
		}
	}
	return errs
}

func evalStatus(prgs []cel.Program, s statusSample) ([]string, error) {
	var builtins []any
	for _, t := range []string{"InstanceManaged", "GraphResolved", "ResourcesReady"} {
		status, reason := "True", ""
		if p, ok := s.pending[t]; ok {
			status, reason, _ = strings.Cut(p, "/")
		}
		builtins = append(builtins, map[string]any{"type": t, "status": status, "reason": reason, "message": ""})
	}
	sts := map[string]any{"status": map[string]any{}}
	if s.ready {
		sts["status"] = map[string]any{"readyReplicas": 1}
	}
	cm := map[string]any{"metadata": map[string]any{"name": "holos-agent-status"}}
	if s.data != nil {
		cm["data"] = s.data
	}
	vars := map[string]any{
		"schema":          map[string]any{"status": map[string]any{"conditions": builtins}},
		"statefulSet":     sts,
		"statusConfigMap": cm,
		"runtime":         map[string]any{},
	}
	var out []string
	for _, prg := range prgs {
		val, _, err := prg.Eval(vars)
		if err != nil {
			out = append(out, "error")
			continue
		}
		pb, err := val.ConvertToNative(reflect.TypeFor[*structpb.Value]())
		if err != nil {
			return nil, err
		}
		v := pb.(*structpb.Value).AsInterface()
		list, ok := v.([]any)
		if !ok {
			list = []any{v}
		}
		for _, c := range list {
			m, _ := c.(map[string]any)
			out = append(out, fmt.Sprintf("%v=%v/%v", m["type"], m["status"], m["reason"]))
		}
	}
	return out, nil
}

// statusEnv returns a CEL environment like the one KRO v0.10.0 evaluates
// status conditions in, with what the definition uses of it: the runtime
// variable's newCondition, and its macro, and condition, after KRO's
// pkg/cel/library/runtime.go, and json.unmarshal, after its json.go. The
// end-to-end test runs the definition on KRO itself.
func statusEnv() (*cel.Env, error) {
	condition := cel.MapType(cel.StringType, cel.StringType)
	return cel.NewEnv(
		cel.Variable("schema", cel.DynType),
		cel.Variable("statefulSet", cel.DynType),
		cel.Variable("statusConfigMap", cel.DynType),
		cel.Variable("runtime", cel.DynType),
		cel.OptionalTypes(),
		ext.Bindings(),
		ext.TwoVarComprehensions(),
		cel.Function("json.unmarshal",
			cel.Overload("json_unmarshal_string", []*cel.Type{cel.StringType}, cel.DynType,
				cel.UnaryBinding(unmarshal))),
		cel.Function("newCondition",
			cel.MemberOverload("runtime_newCondition_map",
				[]*cel.Type{cel.DynType, cel.MapType(cel.StringType, cel.DynType)}, condition,
				cel.BinaryBinding(newCondition))),
		cel.Function("condition",
			cel.MemberOverload("runtime_condition_dyn_string",
				[]*cel.Type{cel.DynType, cel.DynType, cel.StringType}, condition,
				cel.FunctionBinding(lookupCondition))),
		cel.Macros(parser.NewReceiverMacro("newCondition", 1, newConditionMacro)),
	)
}

// newConditionMacro rewrites the bare keys of runtime.newCondition's map,
// type, status, reason and message, to strings, as KRO's macro does.
func newConditionMacro(eh parser.ExprHelper, target ast.Expr, args []ast.Expr) (ast.Expr, *common.Error) {
	if target == nil || target.Kind() != ast.IdentKind || target.AsIdent() != "runtime" {
		return nil, nil
	}
	m := args[0]
	if m.Kind() != ast.MapKind {
		return nil, eh.NewError(m.ID(), "runtime.newCondition: argument must be a map literal")
	}
	var entries []ast.EntryExpr
	for _, e := range m.AsMap().Entries() {
		me := e.AsMapEntry()
		if me.Key().Kind() != ast.IdentKind {
			return nil, eh.NewError(me.Key().ID(), "runtime.newCondition: keys must be bare identifiers")
		}
		key := me.Key().AsIdent()
		if !slices.Contains([]string{"type", "status", "reason", "message"}, key) {
			return nil, eh.NewError(me.Key().ID(), "runtime.newCondition: unknown key "+key)
		}
		entries = append(entries, eh.NewMapEntry(eh.NewLiteral(types.String(key)), me.Value(), false))
	}
	return eh.NewMemberCall("newCondition", target, eh.NewMap(entries...)), nil
}

func newCondition(_, arg ref.Val) ref.Val {
	m, ok := arg.(traits.Mapper)
	if !ok {
		return types.NewErr("runtime.newCondition: argument must be a map")
	}
	out := map[string]string{}
	for it := m.Iterator(); it.HasNext() == types.True; {
		k := it.Next()
		v := m.Get(k)
		if types.IsError(v) {
			return v
		}
		s, ok := v.(types.String)
		if !ok {
			return types.NewErr("runtime.newCondition: %v must be a string", k)
		}
		out[string(k.(types.String))] = string(s)
	}
	if out["type"] == "" {
		return types.NewErr("runtime.newCondition: type must not be empty")
	}
	if !slices.Contains([]string{"True", "False", "Unknown"}, out["status"]) {
		return types.NewErr("runtime.newCondition: status must be True, False or Unknown, not %q", out["status"])
	}
	return types.DefaultTypeAdapter.NativeToValue(out)
}

// lookupCondition returns the condition of the type given in the object's
// status.conditions, or an empty one.
func lookupCondition(args ...ref.Val) ref.Val {
	obj, err := args[1].ConvertToNative(reflect.TypeFor[map[string]any]())
	if err != nil {
		return types.NewErr("runtime.condition: %v", err)
	}
	t := string(args[2].(types.String))
	out := map[string]string{"type": "", "status": "", "reason": "", "message": ""}
	status, _ := obj.(map[string]any)["status"].(map[string]any)
	conditions, _ := status["conditions"].([]any)
	for _, c := range conditions {
		if m, _ := c.(map[string]any); m["type"] == t {
			for k := range out {
				out[k], _ = m[k].(string)
			}
		}
	}
	return types.DefaultTypeAdapter.NativeToValue(out)
}

func unmarshal(arg ref.Val) ref.Val {
	s, ok := arg.(types.String)
	if !ok {
		return types.NewErr("json.unmarshal argument must be a string")
	}
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return types.NewErr("json.unmarshal failed to parse JSON: %s", err)
	}
	return types.DefaultTypeAdapter.NativeToValue(v)
}
