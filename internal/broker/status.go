// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"maps"

	"github.com/holos-run/agent/internal/status"
)

// The broker's fixed names on its cluster.
const (
	// Name names the broker's workload, ServiceAccount and field manager.
	Name = "holos-broker"
	// StatusConfigMap is the ConfigMap the broker writes its conditions
	// to, under the key status.json, as the agent does to its own.
	StatusConfigMap = "holos-broker-status"
	// SecretName is the Secret the console's one-time broker install URL
	// serves, which the broker enrolls from.
	SecretName = "holos-broker-provisioning"
)

// Records is the broker's condition of the records of its bucket: True
// while it acted on every one, False while it could not act on one or a
// record is of a kind it does not act on.
const Records status.ConditionType = "Records"

// The reasons of Records.
const (
	// Handled: the broker acted on every record of its bucket.
	Handled status.Reason = "Handled"
	// UnknownRecordKind: a record is of a kind this release of the broker
	// does not act on.
	UnknownRecordKind status.Reason = "UnknownRecordKind"
	// HandlerFailed: the broker could not act on a record, and tries
	// again.
	HandlerFailed status.Reason = "HandlerFailed"
	// BucketUnavailable: the broker cannot read its bucket yet.
	BucketUnavailable status.Reason = "BucketUnavailable"
	// ClusterIdentityUnknown: the broker cannot read the UID of the
	// kube-system namespace, which it must report to enroll.
	ClusterIdentityUnknown status.Reason = "ClusterIdentityUnknown"
)

// Publishing is the broker's condition of the outbound allowlist: True while
// it denied no message since the broker started, and False from the first
// one it denied, or while the publishRule is not valid. Its other reasons
// are status.PublishDenied and status.PublishRuleInvalid.
const Publishing status.ConditionType = "Publishing"

// Allowed: the outbound allowlist denied no message.
const Allowed status.Reason = "Allowed"

// InitialConditions returns the broker's conditions before it looked, in the
// order it writes them.
func InitialConditions() []status.Condition {
	return []status.Condition{
		{Type: status.Enrolled, Status: status.Unknown, Reason: status.Starting, Message: "the broker is starting"},
		{Type: status.UplinkConnected, Status: status.Unknown, Reason: status.Starting, Message: "the broker has not probed the uplink yet"},
		{Type: status.IdentityValid, Status: status.Unknown, Reason: status.Starting, Message: "the broker has not read the site's identity yet"},
		{Type: Records, Status: status.Unknown, Reason: status.Starting, Message: "the broker has not read its bucket yet"},
		{Type: ImagePinned, Status: status.Unknown, Reason: status.Starting, Message: "the broker has not compared its image with git's pin yet"},
		{Type: Publishing, Status: status.Unknown, Reason: status.Starting, Message: "the broker has not read its publishRule yet"},
		{Type: Reported, Status: status.Unknown, Reason: status.Starting, Message: "the broker has not read what the cluster offers its projects yet"},
		{Type: GitProjectsReported, Status: status.Unknown, Reason: status.Starting, Message: "the broker has not read the projects claimed in git yet"},
		{Type: ProjectObjectsReported, Status: status.Unknown, Reason: status.Starting, Message: "the broker has not read what the projects made yet"},
		{Type: UsageReported, Status: status.Unknown, Reason: status.Starting, Message: "the broker has not counted what the projects made yet"},
	}
}

// logs is how a person reads the broker's log.
const logs = "kubectl logs -n <the broker's namespace> statefulset/holos-broker"

// newToken is the remedy of most failures to enroll a broker.
const newToken = "issue a new broker token on the cluster's page in the Holos console and apply the Secret holos-broker-provisioning its install URL serves"

// Remedies are the broker's remedies, in the words of a platform engineer
// who installed it. A reason the project agent also has, and whose remedy
// names nothing of the agent's, keeps the agent's.
var Remedies = status.Remedies{
	ByReason: brokerRemedies(),
	Default:  "read the broker's log: " + logs,
}

func brokerRemedies() map[status.Reason]string {
	m := map[status.Reason]string{}
	for _, r := range []status.Reason{
		status.Starting, status.Provisioned, status.Enrolling, status.Connected,
		status.NotEnrolled, status.Valid,
	} {
		m[r] = status.AgentRemedies.Of(r)
	}
	maps.Copy(m, map[status.Reason]string{
		status.ProvisioningTokenMissing: "a Cluster Admin issues a broker token on the cluster's page in the Holos console and runs the kubectl command it shows once, which applies the Secret holos-broker-provisioning to the broker's namespace; the broker waits for it without limit",
		status.ProvisioningTokenInvalid: newToken,
		status.ProvisioningTokenExpired: newToken,
		status.ProvisioningFailed:       "read the broker token's state on the cluster's page in the Holos console, which has the reason, then " + newToken,
		status.UplinkUnreachable:        "allow the broker DNS and TCP 443 out to the Holos endpoints, through any proxy or firewall between them",
		status.CAUntrusted:              "mount the CA of the TLS proxy between the broker and Holos into the broker's pod and name its directory in SSL_CERT_DIR",
		status.CertificateInvalid:       "check the pod's clock, and that no proxy between the broker and Holos presents a certificate of its own for the Holos names",
		status.UplinkUnauthorized:       "read the broker token's state on the cluster's page in the Holos console, then " + newToken,
		status.Revoked:                  "read the broker's state on the cluster's page in the Holos console: a Cluster Admin may have cancelled its token; only if the broker should still run, " + newToken,
		status.ConnectionLimit:          "stop any other broker enrolled as this one: only one broker runs on a cluster",
		status.IdentityExpiring:         "",
		status.RenewalFailed:            "none yet: the console sends another token within a day while the broker is connected; if it fails again, read the broker's log (" + logs + ") and the renewal on the cluster's page in the Holos console, and before the identity expires, " + newToken,
		status.IdentityExpired:          newToken,
		status.IdentityUnreadable:       "check the broker's volume and its log (" + logs + "); if it persists, " + newToken,
		Handled:                         "",
		UnknownRecordKind:               "nothing, unless the console expects this broker to act on them: install the release of the broker the console names",
		HandlerFailed:                   "read the broker's log for the record it could not act on: " + logs,
		BucketUnavailable:               "wait for the broker to enroll and reach the uplink; if it persists, read its log: " + logs,
		Allowed:                         "",
		status.PublishRuleInvalid:       "fix the broker's publishRule, HOLOS_BROKER_PUBLISH_RULE: it must be a CEL expression that evaluates to a bool; try it with holos-broker check-rule; until then the console learns of no claim or release the broker acts on",
		status.PublishDenied:            "if the broker's publishRule denied it and should not, change it, and try it with holos-broker check-rule; if no rule of this release allows it, read the broker's log and tell Holos: " + logs,
		CatalogReported:                 "",
		NoHolosAPI:                      "",
		CapabilitiesUnreadable:          "let the broker's ServiceAccount get, list and watch capabilities.api.holos.run in the namespace of the Holos API, as the broker's package of the distribution does; if it may already, or the condition names something else, read the broker's log: " + logs,
		CapabilitiesNotSent:             "read the conditions UplinkConnected and Publishing and the broker's log: " + logs + "; until then the console keeps the last set, and calls the broker silent after two hours",
		GitProjectsWithheld:             "",
		GitProjectsNotGiven:             "",
		GitProjectsUnreadable:           "check the ConfigMap of the projects claimed in git, which the broker's package of the distribution renders and mounts, and the broker's log: " + logs,
		GitProjectsNotSent:              "read the conditions UplinkConnected and Publishing and the broker's log: " + logs + "; until then the console keeps the last report",
		ProjectObjectsWaiting:           "",
		ProjectObjectsUnreadable:        "let the broker's ServiceAccount get, list and watch the kinds that the condition names, with the ClusterRole that the package of the capability brings, or take the list out of the Capability object; until then the console says that it cannot read them",
		ProjectObjectsNotSent:           "read the conditions UplinkConnected and Publishing and the broker's log: " + logs + "; until then the console keeps the last report of each project, and calls it old after two hours",
		UsageNotCounted:                 "let the broker's ServiceAccount list the kinds that the condition names, with the ClusterRole that the package of the capability brings, or take the kind out of the Capability object; until then the console has no count of it",
		UsageNotKept:                    "check the broker's volume and its log: " + logs + "; until then a restart of the broker can lose the highest count of the day",
		UsageNotSent:                    "read the conditions UplinkConnected and Publishing and the broker's log: " + logs + "; each report has the last seven days, so a shorter gap is made good",
		Pinned:                          "",
		EmergencyUpdateOff:              "",
		EmergencyUpdateDeclined:         "update the broker's pin in git to the release the update names, or later",
		EmergencyUpdateRefused:          "none on the cluster if the update was not expected; otherwise tell Holos, and update the broker's pin in git",
		EmergencyUpdateInEffect:         "update the broker's pin in git to the release the update names, or later",
		ImageNotPinned:                  "set the image of the container broker of the StatefulSet holos-broker to git's pin, which its annotation console.holos.run/broker-image names",
		StatefulSetUnreadable:           "read the broker's log: " + logs,
		ClusterIdentityUnknown:          "let the broker's ServiceAccount get the Namespace kube-system, as the ClusterRole holos-broker of its manifest does",
	})
	return m
}
