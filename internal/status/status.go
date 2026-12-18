// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package status holds the agent's own conditions: what it reports in the
// ConfigMap holos-agent-status, under the key status.json, and what it logs
// with a remedy when a condition is not met.
//
// The JSON of Status is the value of status.json. The HolosAgent
// definition copies its conditions to the HolosAgent's status.
package status

// ConfigMapName and Key name where the agent's status is kept.
const (
	ConfigMapName = "holos-agent-status"
	Key           = "status.json"
)

// ConditionType is the type of one of the agent's conditions.
type ConditionType string

// The agent's condition types.
const (
	// Enrolled is True once the site enrolled with a provisioning token and
	// its first connection to the uplink succeeded.
	Enrolled ConditionType = "Enrolled"
	// UplinkConnected is True while the site connects to the uplink.
	UplinkConnected ConditionType = "UplinkConnected"
	// Reporting is True while the agent reports to the console.
	Reporting ConditionType = "Reporting"
	// IdentityValid is True while the site's identity has not expired.
	IdentityValid ConditionType = "IdentityValid"
)

// ConditionStatus is True, False or Unknown.
type ConditionStatus string

// The statuses of a condition.
const (
	True    ConditionStatus = "True"
	False   ConditionStatus = "False"
	Unknown ConditionStatus = "Unknown"
)

// Reason says in one word why a condition has its status.
type Reason string

// The reasons of the agent's conditions.
const (
	// Provisioned: the site enrolled and reached the uplink.
	Provisioned Reason = "Provisioned"
	// ProvisioningTokenMissing: there is no identity on the volume and no
	// provisioning Secret to enroll with.
	ProvisioningTokenMissing Reason = "ProvisioningTokenMissing"
	// ProvisioningTokenInvalid: the provisioning Secret holds no token the
	// agent can read, or a token it used already.
	ProvisioningTokenInvalid Reason = "ProvisioningTokenInvalid"
	// ProvisioningTokenExpired: the token expired before the agent used it.
	ProvisioningTokenExpired Reason = "ProvisioningTokenExpired"
	// ProvisioningFailed: the token expired before enrollment with it
	// finished. The console has the reason.
	ProvisioningFailed Reason = "ProvisioningFailed"
	// UplinkUnreachable: the agent could not connect to the enroll address
	// or the uplink: no route, no name, or no answer.
	UplinkUnreachable Reason = "UplinkUnreachable"
	// CAUntrusted: the server's TLS certificate is signed by a CA the agent
	// does not trust.
	CAUntrusted Reason = "CAUntrusted"
	// CertificateInvalid: the server's TLS certificate is not for the name
	// the agent connected to, or not valid at the agent's time.
	CertificateInvalid Reason = "CertificateInvalid"
	// UplinkUnauthorized: the uplink refused the site's credentials, which
	// were revoked, expired or never valid.
	UplinkUnauthorized Reason = "UplinkUnauthorized"
	// UplinkConnectionLimit: the uplink refused the connection because the
	// site's account, or the uplink, has as many connections as it allows.
	UplinkConnectionLimit Reason = "UplinkConnectionLimit"
)

var remedies = map[Reason]string{
	Provisioned:              "none needed",
	ProvisioningTokenMissing: "open the project's install URL in the Holos console and apply the Secret holos-agent-provisioning it serves to this namespace",
	ProvisioningTokenInvalid: "issue a new provisioning token in the Holos console and apply the Secret its install URL serves",
	ProvisioningTokenExpired: "issue a new provisioning token in the Holos console and apply the Secret its install URL serves",
	ProvisioningFailed:       "read the token's state in the Holos console, which has the reason, then issue a new token and apply its Secret",
	UplinkUnreachable:        "allow the agent DNS and TCP 443 out to the Holos endpoints, through any proxy or firewall between them",
	CAUntrusted:              "set caBundle of the HolosAgent to a ConfigMap holding the CA of the TLS proxy between the agent and Holos",
	CertificateInvalid:       "check the pod's clock, and that no proxy between the agent and Holos presents a certificate of its own for the Holos names",
	UplinkUnauthorized:       "issue a new provisioning token in the Holos console and apply its Secret to enroll the site again",
	UplinkConnectionLimit:    "stop other agents enrolled as this site, or ask Holos support to raise the project's connection limit",
}

// Remedy returns what a person can do about the reason, in one line.
func (r Reason) Remedy() string {
	if s, ok := remedies[r]; ok {
		return s
	}
	return "see the agent's log"
}

// Condition is one of the agent's conditions.
type Condition struct {
	Type    ConditionType   `json:"type"`
	Status  ConditionStatus `json:"status"`
	Reason  Reason          `json:"reason,omitempty"`
	Message string          `json:"message,omitempty"`
}

// Status is the value of status.json.
type Status struct {
	Conditions []Condition `json:"conditions"`
}

// Set sets the condition of c's type to c, in place, or appends it.
func (s *Status) Set(c Condition) {
	for i := range s.Conditions {
		if s.Conditions[i].Type == c.Type {
			s.Conditions[i] = c
			return
		}
	}
	s.Conditions = append(s.Conditions, c)
}
