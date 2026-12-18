// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package status

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"
	"time"
)

// TestEveryReasonHasARemedy checks that each Reason constant of this
// package is in remedies, so none falls back to the default.
func TestEveryReasonHasARemedy(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "status.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, d := range f.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || g.Tok != token.CONST {
			continue
		}
		for _, s := range g.Specs {
			v := s.(*ast.ValueSpec)
			if id, ok := v.Type.(*ast.Ident); !ok || id.Name != "Reason" {
				continue
			}
			for _, name := range v.Names {
				n++
				r := Reason(name.Name)
				if _, ok := remedies[r]; !ok {
					t.Errorf("%s has no remedy", r)
				}
			}
		}
	}
	if n != len(remedies) {
		t.Errorf("status.go declares %d reasons, and remedies holds %d", n, len(remedies))
	}
	if got := Reason("Other").Remedy(); !strings.Contains(got, "kubectl logs") {
		t.Errorf("got %q", got)
	}
}

// TestRemediesNameTheConsole checks that the remedies of the reasons the
// console knows more about say what to read there.
func TestRemediesNameTheConsole(t *testing.T) {
	for r, want := range map[Reason]string{
		ProvisioningFailed: "token's state",
		UplinkUnauthorized: "token's state",
		Revoked:            "REVOKED",
		ConnectionLimit:    "REVOKED",
		UplinkUnreachable:  "NOT_SEEN or STALE",
	} {
		if !strings.Contains(r.Remedy(), want) {
			t.Errorf("the remedy of %s does not say %q: %s", r, want, r.Remedy())
		}
	}
}

func TestStatusJSON(t *testing.T) {
	var s Status
	s.Set(Condition{Type: Enrolled, Status: False, Reason: ProvisioningTokenMissing})
	s.Set(Condition{Type: UplinkConnected, Status: Unknown})
	s.Set(Condition{Type: Enrolled, Status: True, Reason: Provisioned, Message: "enrolled"})
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"conditions":[{"type":"Enrolled","status":"True","reason":"Provisioned","message":"enrolled"},{"type":"UplinkConnected","status":"Unknown"}]}`
	if string(b) != want {
		t.Fatalf("got %s, want %s", b, want)
	}

	n := int64(3)
	s.LastProbeTime = time.Date(2026, 12, 18, 6, 0, 0, 0, time.UTC)
	s.UplinkReconnects = &n
	b, err = json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	want = `{"conditions":[{"type":"Enrolled","status":"True","reason":"Provisioned","message":"enrolled"},{"type":"UplinkConnected","status":"Unknown"}],"lastProbeTime":"2026-12-18T06:00:00Z","uplinkReconnects":3}`
	if string(b) != want {
		t.Fatalf("got %s, want %s", b, want)
	}
}
