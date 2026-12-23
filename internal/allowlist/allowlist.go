// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package allowlist holds what one program's own code may publish to the
// Holos console, as CEL expressions, and denies the rest.
//
// A Gate is made for one Publisher, a set of rules that comes with the
// code that publishes, and the customer's publishRule. It publishes a
// message only when one of the Publisher's rules allows it and the
// publishRule, when there is one, allows it too. So the publishRule can
// narrow what leaves the cluster, and can never widen it. A publishRule
// that does not compile denies every message, and so does a nil Gate.
//
// A rule is a CEL expression that evaluates to a bool, over three
// variables:
//
//   - subject, a string: the submission subject;
//   - message: the message, as its protobuf type, whose fields have their
//     protobuf names, such as message.ready_preview_count;
//   - fields, a list of strings: the paths of the fields the message sets,
//     such as "name", or "a.b" for the field b of the message a.
//
// fields is what lets a rule deny a field it does not name: one a later
// release adds to the message, or one the program does not know.
package allowlist

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// The errors of a message that is not published.
var (
	// ErrDenied is the error of a message the rules deny.
	ErrDenied = errors.New("the outbound allowlist denies the message")
	// ErrRuleInvalid is the error of a publishRule that is not a CEL
	// expression that evaluates to a bool. Such a rule denies every
	// message.
	ErrRuleInvalid = errors.New("the publishRule is not valid, so nothing is published")
)

// costLimit bounds the work of one evaluation of a rule that sets no limit of
// its own, in CEL's cost units, so an expression cannot hold the program. The
// rule of the usage report costs a few hundred.
const costLimit = 1_000_000

// Rule is one allow rule.
type Rule struct {
	// Name names the rule in errors.
	Name string
	// Expression is the rule's CEL expression.
	Expression string
	// CostLimit is the most one evaluation may cost, for a rule of a message
	// with a long list. 0 is costLimit.
	CostLimit uint64
}

// Publisher is one part of a program that publishes: the messages it
// sends and the rules that allow them.
type Publisher struct {
	// Name names the publisher in errors.
	Name string
	// Messages holds one message of each type it publishes. A message of
	// another type is denied. With one type, message has that type in a
	// rule, so a rule that names a field the type does not have does not
	// compile. With more, message is dynamic, and such a rule fails, and
	// denies, when it is evaluated.
	Messages []proto.Message
	// Rules are its allow rules. With none, every message is denied.
	Rules []Rule
}

// Submitter hands a message to Machine Room's submission spool.
// submit.Spool is one.
type Submitter interface {
	Submit(subject, id string, payload []byte) error
}

// Gate publishes the messages its rules allow. Its zero value, and nil,
// deny every message.
type Gate struct {
	types   []protoreflect.FullName
	rules   []compiled
	custom  *compiled
	invalid error
	log     *logrus.Entry
	denied  atomic.Int64
}

type compiled struct {
	name string
	prg  cel.Program
}

// New returns the Gate of the publisher. publishRule is the customer's
// rule; empty is none. A publishRule that is not valid is not an error of
// New: the Gate then denies every message, and Invalid says why. A rule of
// the publisher that does not compile is.
func New(p Publisher, publishRule string, log *logrus.Entry) (*Gate, error) {
	if len(p.Messages) == 0 {
		return nil, fmt.Errorf("allowlist: the publisher %s names no message", p.Name)
	}
	message := cel.DynType
	if len(p.Messages) == 1 {
		message = cel.ObjectType(string(p.Messages[0].ProtoReflect().Descriptor().FullName()))
	}
	opts := []cel.EnvOption{
		cel.Variable("subject", cel.StringType),
		cel.Variable("message", message),
		cel.Variable("fields", cel.ListType(cel.StringType)),
		// A bad regular expression, duration or time in a literal is an
		// error of the rule, not of each evaluation.
		cel.ASTValidators(cel.ValidateRegexLiterals(), cel.ValidateDurationLiterals(), cel.ValidateTimestampLiterals()),
	}
	g := &Gate{log: log}
	for _, m := range p.Messages {
		opts = append(opts, cel.Types(m))
		g.types = append(g.types, m.ProtoReflect().Descriptor().FullName())
	}
	env, err := cel.NewEnv(opts...)
	if err != nil {
		return nil, fmt.Errorf("allowlist: %w", err)
	}
	for _, r := range p.Rules {
		c, err := compile(env, r.Name, r.Expression, cmp.Or(r.CostLimit, costLimit))
		if err != nil {
			return nil, fmt.Errorf("allowlist: the rule %s of the publisher %s: %w", r.Name, p.Name, err)
		}
		g.rules = append(g.rules, *c)
	}
	if publishRule != "" {
		c, err := compile(env, "publishRule", publishRule, costLimit)
		if err != nil {
			g.invalid = fmt.Errorf("%w: %w", ErrRuleInvalid, err)
		}
		g.custom = c
	}
	return g, nil
}

// Invalid returns why the publishRule is not valid, an ErrRuleInvalid, or
// nil if it is valid or there is none.
func (g *Gate) Invalid() error {
	if g == nil {
		return nil
	}
	return g.invalid
}

// Denied returns how many messages Publish denied.
func (g *Gate) Denied() int64 {
	if g == nil {
		return 0
	}
	return g.denied.Load()
}

// Check returns nil if the rules allow the message on the subject, or an
// ErrDenied or ErrRuleInvalid that says why not.
func (g *Gate) Check(subject string, m proto.Message) error {
	if g == nil {
		return fmt.Errorf("%w: there are no rules", ErrDenied)
	}
	if g.invalid != nil {
		return g.invalid
	}
	if m == nil || !slices.Contains(g.types, m.ProtoReflect().Descriptor().FullName()) {
		return fmt.Errorf("%w: its rules do not cover a message of its type", ErrDenied)
	}
	paths := fieldPaths(m.ProtoReflect())
	vars := map[string]any{"subject": subject, "message": m, "fields": paths}

	var failed []string
	allowed := slices.ContainsFunc(g.rules, func(r compiled) bool {
		ok, err := r.eval(vars)
		if err != nil {
			failed = append(failed, fmt.Sprintf("the rule %s failed: %v", r.name, err))
		}
		return ok
	})
	if !allowed {
		why := fmt.Sprintf("no rule of this release allows it on %s with the fields %s", subject, strings.Join(paths, ", "))
		return fmt.Errorf("%w: %s", ErrDenied, strings.Join(append([]string{why}, failed...), "; "))
	}
	if g.custom != nil {
		ok, err := g.custom.eval(vars)
		if err != nil {
			return fmt.Errorf("%w: the publishRule failed: %w", ErrDenied, err)
		}
		if !ok {
			return fmt.Errorf("%w: the publishRule does not allow it", ErrDenied)
		}
	}
	return nil
}

// Publish submits the message in protobuf JSON with s, on the subject and
// with the ID given, if the rules allow it, and logs a line. If they do
// not, it logs why, counts the message in Denied and returns the error of
// Check.
func (g *Gate) Publish(s Submitter, subject, id string, m proto.Message) error {
	if err := g.Check(subject, m); err != nil {
		if g != nil {
			g.denied.Add(1)
			g.logger().Warnf("Did not publish %s, message %s: %v", subject, id, err)
		}
		return err
	}
	b, err := protojson.Marshal(m)
	if err != nil {
		return fmt.Errorf("encode %s, message %s: %w", subject, id, err)
	}
	if err := s.Submit(subject, id, b); err != nil {
		return fmt.Errorf("spool %s, message %s: %w", subject, id, err)
	}
	g.logger().Infof("Published %s, message %s, %d bytes", subject, id, len(b))
	return nil
}

func (g *Gate) logger() *logrus.Entry {
	if g.log == nil {
		return logrus.NewEntry(logrus.StandardLogger())
	}
	return g.log
}

// compile returns the rule of the expression, which must evaluate to a
// bool.
func compile(env *cel.Env, name, expression string, limit uint64) (*compiled, error) {
	ast, iss := env.Compile(expression)
	if iss.Err() != nil {
		return nil, compileError(iss)
	}
	if !ast.OutputType().IsExactType(cel.BoolType) {
		return nil, fmt.Errorf("it evaluates to %s, not to a bool", ast.OutputType())
	}
	prg, err := env.Program(ast, cel.CostLimit(limit))
	if err != nil {
		return nil, err
	}
	return &compiled{name: name, prg: prg}, nil
}

// maxErrors is how many errors of an expression compileError names, and
// maxErrorLength how many bytes of each.
const (
	maxErrors      = 3
	maxErrorLength = 300
)

// compileError returns the errors of an expression in one line, for a
// condition's message. CEL's own text draws the expression over several.
func compileError(iss *cel.Issues) error {
	var msgs []string
	errs := iss.Errors()
	for i, e := range errs {
		if i == maxErrors {
			msgs = append(msgs, fmt.Sprintf("and %d more", len(errs)-i))
			break
		}
		msg := strings.Join(strings.Fields(e.Message), " ")
		if len(msg) > maxErrorLength {
			msg = strings.ToValidUTF8(msg[:maxErrorLength], "") + "..."
		}
		// CEL counts columns from 0.
		msgs = append(msgs, fmt.Sprintf("line %d, column %d: %s", e.Location.Line(), e.Location.Column()+1, msg))
	}
	return errors.New(strings.Join(msgs, "; "))
}

func (c *compiled) eval(vars map[string]any) (bool, error) {
	v, _, err := c.prg.Eval(vars)
	if err != nil {
		return false, err
	}
	return v == types.True, nil
}

// unknownField ends the path of a message that holds fields its type does
// not have.
const unknownField = "(unknown)"

// fieldPaths returns the sorted paths of the fields m sets, those of the
// messages it holds included, each once. The path of a field in a list or
// a map has no index or key. A Timestamp and a Duration are one value, as
// they are in protobuf JSON.
func fieldPaths(m protoreflect.Message) []string {
	set := map[string]bool{}
	addPaths(set, "", m)
	paths := make([]string, 0, len(set))
	for p := range set {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	return paths
}

func addPaths(set map[string]bool, prefix string, m protoreflect.Message) {
	if len(m.GetUnknown()) > 0 {
		set[prefix+unknownField] = true
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		path := prefix + string(fd.Name())
		set[path] = true
		switch {
		case fd.IsMap():
			if fd.MapValue().Message() != nil {
				v.Map().Range(func(_ protoreflect.MapKey, v protoreflect.Value) bool {
					addMessage(set, path, v.Message())
					return true
				})
			}
		case fd.Message() == nil:
		case fd.IsList():
			for i := range v.List().Len() {
				addMessage(set, path, v.List().Get(i).Message())
			}
		default:
			addMessage(set, path, v.Message())
		}
		return true
	})
}

// addMessage adds the paths of the fields of m, the value of path.
func addMessage(set map[string]bool, path string, m protoreflect.Message) {
	switch m.Descriptor().FullName() {
	case "google.protobuf.Timestamp", "google.protobuf.Duration":
		if len(m.GetUnknown()) > 0 {
			set[path+"."+unknownField] = true
		}
	default:
		addPaths(set, path+".", m)
	}
}
