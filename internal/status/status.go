// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package status holds the agent's own conditions: what it reports in the
// ConfigMap holos-agent-status, under the key status.json, and what it logs
// in the same words, with a remedy when a condition is not met.
//
// The JSON of Status is the value of status.json. The HolosAgent
// definition copies its conditions to the HolosAgent's status. A Writer
// keeps the conditions, logs them and writes them.
package status

import (
	"time"
)

// ConfigMapName and Key name where the agent's status is kept.
const (
	ConfigMapName = "holos-agent-status"
	Key           = "status.json"
	// FieldManager is the field manager the agent writes Key with.
	FieldManager = "holos-agent"
)

// ConditionType is the type of one of the agent's conditions.
type ConditionType string

// The agent's condition types, in the order the agent writes them. The
// types Running, Ready, InstanceManaged, GraphResolved and ResourcesReady
// are the HolosAgent definition's and KRO's: the agent never writes them.
const (
	// Enrolled is True once the site enrolled with a provisioning token and
	// its first connection to the uplink succeeded.
	Enrolled ConditionType = "Enrolled"
	// UplinkConnected is True while the site's own connection to the
	// uplink, which the agent makes at each probe, succeeds.
	UplinkConnected ConditionType = "UplinkConnected"
	// Reporting is True while the agent reports to the console.
	Reporting ConditionType = "Reporting"
	// IdentityValid is True while the site's identity has not expired.
	IdentityValid ConditionType = "IdentityValid"
)

// Types are the agent's condition types, in order.
var Types = []ConditionType{Enrolled, UplinkConnected, Reporting, IdentityValid}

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

// The reasons of the agent's conditions. A reason may serve more than one
// condition: UplinkConnected says IdentityExpired when the uplink refuses an
// identity that expired.
const (
	// Starting: the agent has not looked yet: at Enrolled, before its
	// first pass; at UplinkConnected, before its first probe; at
	// Reporting, before its first report.
	Starting Reason = "Starting"

	// Enrolled.

	// Provisioned: the site enrolled and reached the uplink.
	Provisioned Reason = "Provisioned"
	// Enrolling: Machine Room is enrolling with a token, and the uplink has
	// not accepted the new identity yet.
	Enrolling Reason = "Enrolling"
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

	// Enrolled and UplinkConnected: why a connection failed.

	// UplinkUnreachable: the agent could not connect to the enroll address
	// or the uplink: no route, no name, or no answer.
	UplinkUnreachable Reason = "UplinkUnreachable"
	// CAUntrusted: the server's TLS certificate is signed by a CA the agent
	// does not trust.
	CAUntrusted Reason = "CAUntrusted"
	// CertificateInvalid: the server's TLS certificate is not for the name
	// the agent connected to, or not valid at the agent's time.
	CertificateInvalid Reason = "CertificateInvalid"
	// UplinkUnauthorized: the uplink refused credentials it never accepted.
	UplinkUnauthorized Reason = "UplinkUnauthorized"
	// Revoked: the uplink keeps refusing credentials it accepted before,
	// which have not expired, or said they were revoked. The console
	// revoked the site's agent, or deleted its project.
	Revoked Reason = "Revoked"
	// ConnectionLimit: the uplink refused the connection for a connection
	// limit: "maximum account active connections exceeded". The site, or
	// another agent enrolled as it, holds as many connections as the
	// project allows, or the project's account was disabled.
	ConnectionLimit Reason = "ConnectionLimit"

	// UplinkConnected, Reporting and IdentityValid, before the site
	// enrolled.

	// Connected: the site's own connection to the uplink succeeded.
	Connected Reason = "Connected"
	// NotEnrolled: the site has no identity yet, so there is nothing to
	// check or report. Enrolled says why.
	NotEnrolled Reason = "NotEnrolled"

	// Reporting.

	// Reported: the agent spooled its last report, with its counts.
	Reported Reason = "Reported"
	// Paused: the console paused the agent's reporting.
	Paused Reason = "Paused"
	// Stopped: the console stopped the agent's reporting.
	Stopped Reason = "Stopped"
	// StacksUnavailable: the agent cannot list the namespace's Stacks, and
	// reports 0 previews.
	StacksUnavailable Reason = "StacksUnavailable"
	// SubmitFailed: the agent could not hand its report to Machine Room's
	// spool, or has no name to report as.
	SubmitFailed Reason = "SubmitFailed"
	// NotPlaced: the site enrolled with a configuration that names no
	// placement, so its reports would be dropped; the agent sends none.
	NotPlaced Reason = "NotPlaced"
	// PublishRuleInvalid: the HolosAgent's publishRule is not a CEL
	// expression the agent can apply.
	PublishRuleInvalid Reason = "PublishRuleInvalid"
	// PublishDenied: the outbound allowlist, the agent's own rules and the
	// HolosAgent's publishRule, denied the last report.
	PublishDenied Reason = "PublishDenied"

	// IdentityValid.

	// Valid: the site's identity is valid for more than ExpiringWithin.
	Valid Reason = "Valid"
	// IdentityExpiring: the site's identity expires within ExpiringWithin.
	IdentityExpiring Reason = "IdentityExpiring"
	// RenewalFailed: the agent could not renew the site's identity.
	RenewalFailed Reason = "RenewalFailed"
	// IdentityExpired: the site's identity expired.
	IdentityExpired Reason = "IdentityExpired"
	// IdentityUnreadable: the agent could not read the site's identity, or
	// the files it connects to the uplink with.
	IdentityUnreadable Reason = "IdentityUnreadable"
)

// ExpiringWithin is how long before the site's identity expires
// IdentityValid says IdentityExpiring.
const ExpiringWithin = 30 * 24 * time.Hour

// newToken is the remedy of most failures to enroll.
const newToken = "issue a new provisioning token in the Holos console and apply the Secret its install URL serves"

// remedies are what a person can do about each reason, in one line. A
// reason with an empty remedy needs none.
var remedies = map[Reason]string{
	Starting:                 "",
	Provisioned:              "",
	Enrolling:                "",
	Connected:                "",
	NotEnrolled:              "",
	Reported:                 "",
	Valid:                    "",
	ProvisioningTokenMissing: "open the project's install URL in the Holos console and apply the Secret holos-agent-provisioning it serves to this namespace",
	ProvisioningTokenInvalid: newToken,
	ProvisioningTokenExpired: newToken,
	ProvisioningFailed:       "read the token's state in the Holos console, which has the reason, then " + newToken,
	UplinkUnreachable:        "allow the agent DNS and TCP 443 out to the Holos endpoints, through any proxy or firewall between them; the console shows the agent NOT_SEEN or STALE meanwhile",
	CAUntrusted:              "set caBundle of the HolosAgent to a ConfigMap holding the CA of the TLS proxy between the agent and Holos",
	CertificateInvalid:       "check the pod's clock, and that no proxy between the agent and Holos presents a certificate of its own for the Holos names",
	UplinkUnauthorized:       "read the token's state in the Holos console, then " + newToken,
	Revoked:                  "read the agent's state in the Holos console: REVOKED with its reason, or a deleted project; only if the site should still run, " + newToken,
	ConnectionLimit:          "read the agent's state in the Holos console: a REVOKED agent or a deleted project is refused this way; otherwise stop any other agent enrolled as this site",
	Paused:                   "read the agent's reporting state in the Holos console, and resume it there",
	Stopped:                  "set the agent's reporting mode back to report in the Holos console, then restart the Pod: kubectl rollout restart statefulset/holos-agent",
	StacksUnavailable:        "on a cluster without the Holos API, nothing: the namespace has no previews; otherwise let the agent's ServiceAccount list Stacks in this namespace: apply holos-agent-stacks-rbac.yaml, or ask the platform team to aggregate reading Stacks into admin",
	NotPlaced:                "issue a new provisioning token in the Holos console for the project's placement on this cluster and apply the Secret its install URL serves, so the site enrolls again",
	SubmitFailed:             "check the agent's volume and its log (kubectl logs statefulset/holos-agent)",
	PublishRuleInvalid:       "fix publishRule of the HolosAgent: it must be a CEL expression that evaluates to a bool; try it with holos-agent check-rule",
	PublishDenied:            "if the publishRule of the HolosAgent denied it and should not, change it, and try it with holos-agent check-rule; the console shows the agent STALE while it gets no report; if no rule of this release allows it, read the agent's log and install another release",
	IdentityExpiring:         "",
	RenewalFailed:            "none yet: the console sends another token within a day while the agent is connected; if it fails again, read the agent's log and its renewal in the Holos console, and before the identity expires, " + newToken,
	IdentityExpired:          newToken,
	IdentityUnreadable:       "check the agent's volume and its log (kubectl logs statefulset/holos-agent); if it persists, " + newToken,
}

// Remedies are what a person can do about each reason of one program's
// conditions, in one line. A reason with an empty remedy needs none.
type Remedies struct {
	// ByReason holds the remedy of each reason the program knows.
	ByReason map[Reason]string
	// Default is the remedy of a reason ByReason does not hold.
	Default string
}

// Of returns the remedy of the reason, or "" if it needs nothing done.
func (m Remedies) Of(r Reason) string {
	if s, ok := m.ByReason[r]; ok {
		return s
	}
	return m.Default
}

// AgentRemedies are the project agent's remedies.
var AgentRemedies = Remedies{
	ByReason: remedies,
	Default:  "read the agent's log: kubectl logs statefulset/holos-agent",
}

// Remedy returns what a person can do about the reason, in one line, or
// "" if the reason needs nothing done, as the project agent says it.
func (r Reason) Remedy() string { return AgentRemedies.Of(r) }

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
	// LastProbeTime is when the agent last looked at its conditions. While
	// the agent runs it is at most a minute or so old; an older one means
	// the conditions are stale.
	LastProbeTime time.Time `json:"lastProbeTime,omitzero"`
	// UplinkReconnects is about how many times Machine Room's connections
	// to the uplink reconnected since the agent started, as Machine Room
	// logs them. It is absent until Machine Room runs the site.
	UplinkReconnects *int64 `json:"uplinkReconnects,omitempty"`
	// DeniedMessages is how many messages the outbound allowlist denied
	// since the agent started. It is absent for a program without one.
	DeniedMessages *int64 `json:"deniedMessages,omitempty"`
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

// Get returns the condition of the type, and whether there is one.
func (s *Status) Get(t ConditionType) (Condition, bool) {
	for _, c := range s.Conditions {
		if c.Type == t {
			return c, true
		}
	}
	return Condition{}, false
}
