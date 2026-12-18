// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package status

import (
	"encoding/json"
	"testing"
)

func TestEveryReasonHasARemedy(t *testing.T) {
	for _, r := range []Reason{
		Provisioned, ProvisioningTokenMissing, ProvisioningTokenInvalid, ProvisioningTokenExpired,
		ProvisioningFailed, UplinkUnreachable, CAUntrusted, CertificateInvalid, UplinkUnauthorized, UplinkConnectionLimit,
	} {
		if _, ok := remedies[r]; !ok {
			t.Errorf("%s has no remedy", r)
		}
	}
	if got := Reason("Other").Remedy(); got != "see the agent's log" {
		t.Errorf("got %q", got)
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
}
