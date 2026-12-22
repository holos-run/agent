# holos-agent

The Holos agent is a [Machine Room](https://github.com/choria-io/machine-room)
site that runs in one Kubernetes namespace. A product engineer installs it into
a namespace they claimed. The namespace is the site.

This repository also builds the Holos broker, `holos-broker`, the platform
team's agent on a cluster, from the same packages and in the same release.
[docs/broker.md](docs/broker.md) describes it. The rest of this file is the
project agent's.

The agent:

- enrolls the site through `enroll.holos.build`,
- replicates to `uplink.holos.build`,
- reports what the Holos console bills for the namespace,
- renews its own identity before it expires.

It adds five facts about the site to Machine Room's own facts: the
namespace, organization, project, agent version and delivery mode. It adds
`site_identity`, the site's [identity](#site-identity), once the site has
one; `agent_id`, the console's id of the site's agent, once the site
enrolled; `identity_expire_time`, when that identity expires, in RFC 3339;
and `uplink_reconnects`, which [Conditions](#conditions)
describes, once the site runs enrolled. They appear under
`machine_room.additional_facts`. Machine Room's facts about the host it
runs on are turned off.

## Current state

This release enrolls the site from a provisioning Secret, replicates to
the uplink, as Machine Room does, reports the namespace's previews to the
console, as [Usage reports](#usage-reports) says, and writes its conditions
to the ConfigMap `holos-agent-status`. It renews its identity, as
[Renewal](#renewal) says. What its own code publishes passes an allowlist,
as [What the agent publishes](#what-the-agent-publishes) says.

## What it may reach

The agent connects out to two places, over TLS on port 443:

- `enroll.holos.build`, to enroll,
- `uplink.holos.build`, to replicate,

and to the Kubernetes API, to read and delete its provisioning Secret, to
list and watch the namespace's Stacks, and to write its status to the
ConfigMap `holos-agent-status`. It is
installed with a NetworkPolicy that allows no connection in, and out only DNS
on port 53 and TCP to ports 443 and 6443, the usual port of the API's
servers. A NetworkPolicy cannot name a host, so holding the agent to the two
names comes with a later release.

The agent is a management agent that acts for the owner of the namespace: its
ServiceAccount is bound to the Kubernetes `admin` ClusterRole in that
namespace, and in no other. It can do in the namespace what the namespace
owner can do, and so can anyone who may run a pod there as its
ServiceAccount. This release uses the binding for three things alone, in
its namespace: the Secret `holos-agent-provisioning`, which it reads and
deletes, the ConfigMap `holos-agent-status`, which it reads and writes its
status to, and the Stacks, which it lists and watches to count them. The rest is there so an install does not change when a later
release uses more of it.

[docs/rbac-and-egress.md](docs/rbac-and-egress.md) states the agent's rights
and network in full, for a reviewer.

## Install

### On Holos

Add a `HolosAgent` to the namespace of a project you claimed, with kubectl or
in the project's own manifests:

```yaml
apiVersion: console.holos.run/v1alpha1
kind: HolosAgent
metadata:
  name: holos-agent
spec:
  deliveryMode: OverTheAir
```

Its name must be `holos-agent`, so a namespace holds one. Every field of the
spec is optional:

| Field | Meaning |
|---|---|
| `deliveryMode` | `OverTheAir`, the default, or `ChangeTicket`. The agent reports it as the `delivery_mode` fact. |
| `publishRule` | A CEL expression that narrows what the agent's own code publishes: see [What the agent publishes](#what-the-agent-publishes). Empty narrows nothing. |
| `caBundle` | The name of a ConfigMap in the namespace whose PEM certificates the agent trusts beside the system's, such as a TLS proxy's CA. |

KRO expands it into the agent's ServiceAccount, its RoleBinding to `admin`,
an empty status ConfigMap `holos-agent-status`, a NetworkPolicy and a
StatefulSet of one replica, with the image pinned by digest. Deleting the
`HolosAgent` deletes them and the agent's volume.

The `HolosAgent` kind is the release's `holos-agent-rgd.yaml`, a KRO
ResourceGraphDefinition, which Holos installs. It needs KRO v0.10.0 or later.

#### Status

The `HolosAgent`'s `status.conditions` are, in order:

- `Running`, from the StatefulSet: `True` when the agent's pod is ready. Read
  it first: the agent's own conditions say nothing while it is not running.
- `Ready`: `True` when KRO's own `InstanceManaged`, `GraphResolved` and
  `ResourcesReady` are, which make KRO's `Ready`, and the agent is `Running`.
  Declaring conditions replaces KRO's four, and KRO does not let a definition
  that writes `Ready` read its own `Ready`, so the definition makes `Ready`
  from the three it is made of. When one is not `True`, `Ready` carries its
  status and reason.
- The agent's own conditions, `Enrolled`, `UplinkConnected`, `Reporting`
  and `IdentityValid`, which the agent writes to the ConfigMap
  `holos-agent-status`, under the key `status.json`, as one JSON object.
  [Conditions](#conditions) says what each reason means and what to do.

```json
{
  "conditions": [
    {"type": "Enrolled", "status": "True", "reason": "Provisioned", "message": "enrolled with token tok-1, and the uplink accepted the site"},
    {"type": "UplinkConnected", "status": "True", "reason": "Connected", "message": "the site connected to the uplink with its own credentials"},
    {"type": "Reporting", "status": "True", "reason": "Reported", "message": "the agent reports its previews every 5m0s; it last spooled 2 at 2026-12-18T06:00:00Z"},
    {"type": "IdentityValid", "status": "True", "reason": "Valid", "message": "the site's identity is valid until 2027-12-18T06:00:00Z"}
  ],
  "lastProbeTime": "2026-12-18T06:00:00Z",
  "uplinkReconnects": 0,
  "deniedMessages": 0
}
```

The definition copies the conditions alone. `lastProbeTime` is when the
agent last looked, and `uplinkReconnects` is described under
[Conditions](#conditions); read them in the ConfigMap.

Each condition needs a `type`, a non-empty string, and a `status` of `True`,
`False` or `Unknown`; `reason` and `message` are optional strings. The
definition leaves out an entry that is not an object, lacks either, repeats an
earlier entry's type, or has one of the types `Running`, `Ready`,
`InstanceManaged`, `GraphResolved` and `ResourcesReady`, which the agent may
not write. A `reason` or `message` that is not a string is dropped. A value
that is not an object, or a `conditions` that is not a list, gives no
conditions. While `Running` is not `True`, the agent's conditions are reported
`Unknown`, with the reason `AgentNotRunning`.

A value that is not JSON at all fails the expression. KRO then sets the
instance's `status.state` to `ERROR` and keeps the agent's last conditions as
they were, while `Running` and `Ready` stay current. The agent writes the
key whole, with one update.

### Elsewhere

Download the release's `holos-agent.yaml`, read it, and apply it to your
namespace:

```bash
curl -fsSLO https://github.com/holos-run/agent/releases/download/<tag>/holos-agent.yaml
kubectl apply -n <namespace> -f holos-agent.yaml
```

It holds the objects a `HolosAgent` expands into. Every object is namespaced
and none sets a namespace, and `admin` in the namespace is all you need. The
file has no parameters: to set the delivery mode, the publish rule or a CA,
or the NetworkPolicy's ports on a cluster whose API or DNS listens elsewhere,
edit it as its comments say.

On a cluster whose `admin` does not read the Holos API's Stacks, apply the
release's `holos-agent-stacks-rbac.yaml` too, which lets the agent count
them. It needs you to read Stacks in the namespace; on a cluster that serves
none, leave it out.

```bash
curl -fsSLO https://github.com/holos-run/agent/releases/download/<tag>/holos-agent-stacks-rbac.yaml
kubectl apply -n <namespace> -f holos-agent-stacks-rbac.yaml
```

### The volume

The volume holds Machine Room's configuration directory, `/var/lib/holos-agent`,
and its data directory, `/var/lib/choria/machine-room`. The configuration
directory holds the site's identity. The volume is deleted with the
StatefulSet.

The StatefulSet manages its pod in `Parallel`, so a pod that never started,
such as one whose `caBundle` names a ConfigMap that does not exist, is
replaced when the spec is fixed.

The configuration directory holds the site's identity once it enrolled:
`machine-room.conf`, `server.jwt`, `server.seed`, `nats.nkey` and
`nats.creds`. It also holds `site-identity`, the site's Choria identity,
`enrollment.json`, the agent's record of the
token it enrolls with and of the tokens it enrolled with, and while a new
token enrolls over an identity, the identity moved aside, in
`.holos-agent-previous`. The data directory holds Machine Room's data moved
aside in its own `.holos-agent-previous`.

## Enroll

The Holos console's install URL for a project serves a Secret,
`holos-agent-provisioning`, with the keys `token`, a provisioning JWT, and
`token-id`, the console's id of the token. The agent takes the token's id
from the JWT's `jti`, and refuses a Secret whose `token-id` differs, or
whose JWT has no `jti` or no expiry. Apply it to the agent's namespace:

```bash
kubectl apply -n <namespace> -f <install URL>
```

With no identity on its volume, the agent waits for the Secret without
limit, reading it every 10 seconds. When it holds a token, the agent reads
the token's expiry and its enroll address from the JWT, refuses a token
that expired, and makes a TLS connection to the enroll address. Then it
writes the token to `provisioning.jwt` in the configuration directory and
starts Machine Room, which enrolls. Once the site's own credentials connect
to the uplink, the agent deletes the Secret, if it has not changed since the
agent read it, and `provisioning.jwt`, and records the token as used. A
token enrolls once.

The TLS connection to the enroll address is a diagnosis, to name a missing
route or an untrusted CA before enrolling. Choria itself sends the token to
the enroll address without verifying its certificate, as the console's
tokens say, so a site behind a TLS proxy may enroll even where this check
says `CAUntrusted`; the agent then waits for the check to pass.

A Secret holding a token the site has not used, applied to a site that has
an identity, enrolls the site again. While the site runs, the agent checks
the new token's enroll address, and keeps running as it is if it does not
answer. Otherwise it starts again, moves the identity aside as Machine
Room's reset command would remove it: the configuration, the site's NATS key
and credentials, the broker's certificates, the facts, the autonomous agents
and Machine Room's data, and with them the site's Choria identity. Then it enrolls with the token, with a new key. If
the uplink has not accepted the new identity by the token's expiry, or 15
minutes after the agent wrote the token if sooner, the agent puts the
identity back, runs it, and does not try that token again; once the uplink
accepts the new identity, it deletes the one moved aside. Only an identity
the uplink accepted is moved aside: a site still enrolling discards what it
has for the new token. That is the one remedy for a revoked, expired
or half enrolled agent: issue a token in the console and apply its Secret.
An expired token does not move an identity aside.

The agent sets the `Enrolled` condition at each step, and
[Conditions](#conditions) says what each of its reasons means.

### Renewal

The site's identity lasts 90 days, and nothing in Choria renews it. The
console does, from 30 days before its end, while the agent is connected:

1. The agent reports the date as the fact `identity_expire_time`.
2. The console writes a renewal token to the site's bucket, at
   `holos.console.agents.<agent>.renewal`. The agent reads the key each
   minute. It takes a token only for the identity it runs, and tries each
   token once.
3. The agent sets aside the configuration, the server's JWT and seed and the
   NATS credentials, and starts again to enroll with the token. The site
   keeps its NATS key, its name and Machine Room's data, so the console
   answers with the same agent, and its usage history goes on.
4. If the uplink has not accepted the new identity in 15 minutes, or by the
   token's expiry if sooner, the agent puts back what it set aside and runs
   it. `IdentityValid` says `RenewalFailed`. The console goes by the date the
   agent reports, so it writes another token.

An agent that was off for longer than its identity lasts gets no token
through its bucket. Its project's owner renews it by hand: ask Claude to
renew the agent, or call `CreateProvisioningToken` with `renew_agent`, and
apply the install URL to the agent's namespace while it runs. The agent sees
the Secret within seconds and restarts by itself, as the same agent. If its
volume is gone, so is its key: it needs a token that enrolls a new agent.

### Site identity

Choria names a site by its host name unless its configuration names one, and
every agent's pod is `holos-agent-0`. The enrollment service keeps a name it
has just enrolled on its list for a while and ignores another site that
starts under the same name, so a `HolosAgent` re-created within that time
would wait for the service's next search, five minutes away, to enroll.

So the agent gives the site a name of its own: `site-` and 26 random
lower-case letters and digits, which it makes once, when it first starts
Machine Room, and keeps in `site-identity` in the configuration directory.
Machine Room enrolls under that name, through a Choria provisioning target
resolver that names the server from the file, and the enrolled
configuration's `identity` keeps it. The name lasts as long as the volume:
it survives restarts, and a new install, a re-created `HolosAgent` or a new
token over an enrolled site, which moves the file aside with the rest of the
identity, gets a new one. An enrollment that the agent gives up puts the old
name back with the old identity.

A site enrolled, or enrolling, before this release keeps its host name: the
hub binds a token to the site's NATS key and its name together, so the agent
makes no name while the key Machine Room made under the host name is there.
The site gets a name of its own the next time it enrolls with a new token.
A `site-identity` that is not a valid name is replaced while there is no
key, and only logged while there is one.

The agent logs the name as it starts Machine Room, and reports it as the
fact `site_identity`, beside the fact `agent_id` of an enrolled site, so the
console can match the two.

## Conditions

The agent holds four conditions. It writes them to the ConfigMap
`holos-agent-status` when the status or reason of one changes, and once a
minute while none does, with the latest messages,
and logs each in the same words when its status or reason changes, and once a
minute while it is not `True`. Each message ends in one line of remedy,
`Remedy: ...`, where a remedy is needed.

Read them in this order:

1. Is the agent running? On Holos, read the `HolosAgent`'s `Running`
   condition. With the plain YAML, read the pod:
   `kubectl -n <namespace> get statefulset holos-agent`. While it is not
   running, its conditions say nothing: the `HolosAgent` reports them
   `Unknown` with the reason `AgentNotRunning`, and the ConfigMap holds the
   last ones it wrote.
2. Is the status current? `lastProbeTime` in the ConfigMap is when the agent
   last looked; it is at most a minute or so old while the agent runs. Treat
   conditions as stale when it is older than a few minutes, and read the log:
   `kubectl -n <namespace> logs statefulset/holos-agent`.
3. The conditions themselves. On Holos they are on the `HolosAgent`:
   `kubectl -n <namespace> get holosagent holos-agent -o yaml`. With the plain
   YAML, the ConfigMap is the status:

```bash
kubectl -n <namespace> get configmap holos-agent-status -o jsonpath='{.data.status\.json}' | jq
```

The agent tells only what it can see. The hub may refuse a site for reasons
it does not say to the site; where the console knows more, the remedy names
what to read there: the token's state, or the agent's (`NOT_SEEN`, `STALE`,
`REVOKED` and its reason).

### How the agent knows the uplink is up

Not from Machine Room's log. Once the site enrolled, the agent makes its own
short connection to the uplink each minute, with the site's own
credentials, and closes it. Success makes `UplinkConnected` `True`; a failure
is classified from the real error: no route, a certificate from an unknown
authority, a refusal of the credentials, or a connection limit, or a file
of the site's own the agent cannot read. One failed probe does not make
`UplinkConnected` `False`: two in a row do, and until then it keeps its
status and reason, and its message says how many failed. The first
success of an enrollment is also what releases the provisioning Secret.

The probe is one connection more than Machine Room's own, for a moment each
minute. The hub sizes a project's connection limit for two sites' worth of
connections, the console's, and a margin, so it fits.

A new connection with credentials the hub revoked, or that expired, is
refused as an authorization violation, as one with credentials it never
accepted is, and the probe's connection is always new. The agent tells them
apart by what it knows: a refusal while its NATS user JWT has expired is
`IdentityExpired`, and three in a row of credentials the uplink accepted
before are `Revoked`. A project deleted in the console refuses the site the
same way, so it shows `Revoked` too. Only a connection open when a
revocation reaches the hub is told it was revoked, which the probe's brief
connection almost never is.

### Usage reports

Once the site runs enrolled, the agent counts the namespace's previews and
reports them to the console. The reporter is compiled into the agent and
runs beside Machine Room's server, as a Choria agent provider; it starts
each time the server does, and not while the site enrolls.

It counts the namespace's Stacks, `stacks.api.holos.run/v1alpha1`, through
an informer, by their `status.state`:

| State | Counted as |
|---|---|
| `Ready` | ready |
| `Creating`, `Updating`, none yet, or one the agent does not know | progressing |
| `Sleeping` | sleeping |
| `Failed` | failed |
| `Deleting`, or any Stack Kubernetes is deleting | not counted |

The four add up to `active_preview_count`, the number the console bills
by. On a cluster that serves no Stack kind, or where the agent may not list
Stacks, it reports zeros and says `StacksUnavailable`. When it cannot tell,
such as when the API's discovery fails before the informer first listed,
or the first list does not finish, it skips that report rather than send
zeros, and tries again at the next interval. Once the informer listed, its
cache counts through a failed discovery.

Each report is a `ReportUsageSnapshotRequest` of
[holos-run/api](https://github.com/holos-run/api), in protobuf JSON, named
for the agent the console enrolled the site as:
`projects/<project>/placements/<cluster>/agents/<agent>`, from the keys
`plugin.holos.project`, `plugin.holos.cluster` and `plugin.holos.agent_id`
that enrollment writes to Machine Room's configuration file. Without
`plugin.holos.cluster` the agent sends nothing and says `NotPlaced`. Each has a new
`request_id`, a UUID. The agent hands it to Machine Room's submission spool
as the subject `holos.console.usage`, with the `request_id` as its message
ID. Machine Room's SUBMIT stream holds it and replicates it to the hub,
which holds it through an outage of the console. The console counts each
`request_id` once.

The console answers with a directive, which it writes to the key
`holos.console.agents.<agent>.directive` of the `CONFIG` bucket; Machine
Room copies the bucket down to the site. Before each report the agent reads
the key from the site's copy:

- the interval between reports: 5 minutes until a directive sets one, and
  never less than 30 seconds;
- report: the agent sends its counts;
- pause: the agent sends a report with no counts each interval, so the
  console still sees it run, and says `Paused`. A paused agent that went
  quiet would be shown `STALE`;
- stop: the agent sends nothing more, ignores later directives, and says
  `Stopped`. Reporting again needs a Pod restart, after the console sets the
  agent back to report.

The agent waits 10 seconds after the server starts before its first report,
so a directive that pauses or stops it reaches the site first. `Reporting`
is `True` once a report with counts is spooled.

Every report passes the allowlist of
[What the agent publishes](#what-the-agent-publishes) before it is spooled.

### What the agent publishes

Everything the agent's own code sends to the console passes an allowlist
first, which denies what no rule allows. Today that is one message, the
usage report, and one rule, a [CEL](https://cel.dev) expression, which is
compiled into the image, so the image's signature is the rule's too:

```
subject == "holos.console.usage" &&
fields.all(f, f in [
  "name", "cluster", "request_id", "observe_time", "agent_version",
  "active_preview_count", "ready_preview_count", "progressing_preview_count",
  "sleeping_preview_count", "failed_preview_count"
]) &&
message.name.matches("^projects/[a-z0-9-]{1,63}/placements/[a-z0-9-]{1,63}/agents/[a-z0-9-]{1,63}$") &&
(message.cluster == "" || message.cluster.matches("^organizations/[a-z0-9-]{1,63}/clusters/[a-z0-9-]{1,63}$")) &&
message.request_id.matches("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$") &&
message.agent_version.matches("^[0-9A-Za-z.+_-]{1,64}$")
```

So a report holds names, IDs, a version, a time and counts. A field the rule
does not name is denied, and none of the named ones has room for text.

`publishRule` of the `HolosAgent` is a rule of your own. The agent publishes
a message only when its own rule and yours both allow it, so yours can
narrow what leaves the namespace and can never widen it. It is a CEL
expression that evaluates to a bool, over the same three variables:

| Variable | Type | Meaning |
|---|---|---|
| `subject` | string | The submission subject, `holos.console.usage`. |
| `message` | `holos.console.v1.ReportUsageSnapshotRequest` | The report, with the protobuf names of its fields, such as `message.active_preview_count`. A field that is not set has its zero value. |
| `fields` | list of strings | The names of the fields the report sets. A count of 0 is not set. |

An empty `publishRule` adds nothing. `false` publishes nothing. Try a rule
before you apply it, on a sample report or on one of your own:

```bash
docker run --rm ghcr.io/holos-run/agent@sha256:<digest> \
  check-rule 'message.active_preview_count < 100'
```

It prints the report and whether the agent would publish it, and exits 0 if
it would, 1 if it would not and 2 if the rule is not valid. `--report FILE`
reads a report in protobuf JSON from a file, or from standard input with
`-`. It connects to nothing.

To see the allowlist work:

- the agent logs one line for each message it publishes, with its subject,
  its ID and its size, and one for each it denies, with the reason;
- `deniedMessages` of `status.json` counts the messages denied since the
  agent started;
- `Reporting` is `False` with the reason `PublishDenied` while a report is
  denied, and `PublishRuleInvalid`, with the error, while the `publishRule`
  does not compile. Such a rule denies every report. The agent stays
  enrolled and connected, and the console shows it `STALE`, since it gets no
  report.

A change of `publishRule` restarts the Pod. A report the agent spooled before
that, while the uplink was down, still goes out.

What the allowlist does not cover:

- Choria's own messages. Choria sends the site's facts, which the top of
  this file lists, and its own events, such as that the server started,
  without passing through the agent's code.
- What the hub would take. The site's account on the hub may submit on any
  subject, so the allowlist is a statement about the agent's code, not a
  limit the hub enforces.
- Where the pod may connect. That is the network's job:
  [docs/rbac-and-egress.md](docs/rbac-and-egress.md).

`uplinkReconnects`, and the fact `uplink_reconnects`, are about how many times
Machine Room's connections to the uplink reconnected since the agent
started, counted from what Machine Room's stream-replicator logs. The count is
approximate: it starts at 0 when Machine Room runs the enrolled site, and
misses reconnects the log leaves out. They are absent before then.

### Reasons

| Condition | Status | Reason | Meaning | Remedy |
|---|---|---|---|---|
| `Enrolled` | `Unknown` | `Starting` | The agent has not looked yet. | |
| `Enrolled` | `False` | `ProvisioningTokenMissing` | No identity and no Secret. | Apply the Secret the project's install URL serves. |
| `Enrolled` | `False` | `ProvisioningTokenInvalid` | The Secret lacks a key, its token does not parse or names no enroll address, or the site used it already. | Issue a new token and apply its Secret. |
| `Enrolled` | `False` | `ProvisioningTokenExpired` | The token expired before the agent used it. | Issue a new token and apply its Secret. |
| `Enrolled` | `False` | `Enrolling` | Machine Room enrolls with the token, and the uplink has not accepted the site yet. | None: it becomes `Provisioned`, or `ProvisioningFailed` by the token's expiry. |
| `Enrolled` | `False` | `ProvisioningFailed` | The token expired before Machine Room enrolled with it. The hub does not tell the site why it refused it. A site that had an identity runs it again, also when the uplink has not accepted the new identity within 15 minutes. | Read the token's state in the console, which has the reason, then issue a new token. |
| `Enrolled` | `True` | `Provisioned` | The site enrolled and the uplink accepted it. | |
| `Enrolled`, `UplinkConnected` | `False` | `UplinkUnreachable` | The enroll address or the uplink did not answer: no name, no route, or no answer. | Allow DNS and TCP 443 out to the Holos endpoints. The console shows the agent `NOT_SEEN` or `STALE` meanwhile. |
| `Enrolled`, `UplinkConnected` | `False` | `CAUntrusted` | The enroll address or the uplink has a TLS certificate from a CA the agent does not trust, such as a TLS proxy's. | Set the `HolosAgent`'s `caBundle` to the proxy's CA. |
| `Enrolled`, `UplinkConnected` | `False` | `CertificateInvalid` | The TLS certificate is not for the name the agent connected to, or not valid at the agent's time. | Check the pod's clock, and that no proxy presents its own certificate for the Holos names. |
| `Enrolled`, `UplinkConnected` | `False` | `UplinkUnauthorized` | While enrolling, the uplink refused credentials it never accepted. | Read the token's state in the console, then issue a new token and apply its Secret. |
| `UplinkConnected`, `IdentityValid` | `Unknown` | `Starting` | The agent has not probed the uplink, or read the identity, yet. | |
| `UplinkConnected` | `Unknown` | `NotEnrolled` | The site has no identity yet: `Enrolled` says why. | |
| `UplinkConnected` | `True` | `Connected` | The agent's last probe connected to the uplink as the site. | |
| `UplinkConnected` | `False` | `Revoked` | The uplink refused credentials it accepted before, which have not expired, three probes in a row, or said they were revoked: most likely the console revoked the agent or deleted the project. | Read the agent's state in the console, `REVOKED` and its reason, or whether the project was deleted. Only if the site should still run, issue a new token and apply its Secret. |
| `UplinkConnected` | `False` | `ConnectionLimit` | The uplink said "maximum account active connections exceeded": the site, or another agent enrolled as it, holds every connection the project allows, or the project's account was disabled. | Read the agent's state in the console; if it is not `REVOKED`, stop any other agent enrolled as this site. |
| `UplinkConnected` | `False` | `IdentityExpired` | The uplink refused the site's NATS user JWT, which expired. | Issue a new token and apply its Secret. |
| `UplinkConnected` | `Unknown` | `IdentityUnreadable` | The agent could not read the files it connects to the uplink with: its configuration, NATS key or credentials. | Check the agent's volume and its log; if it persists, issue a new token and apply its Secret. |
| `Reporting` | `Unknown` | `Starting` | The site runs, and the agent has not sent its first report yet. | |
| `Reporting` | `Unknown` | `NotEnrolled` | The site has no identity yet, so there is nothing to report: `Enrolled` says why. | |
| `Reporting` | `True` | `Reported` | The agent spooled its last report, with its counts. | |
| `Reporting` | `False` | `Paused` | The console paused the agent's reporting. The agent still sends a report with no counts each interval, so the console sees it run. | Resume it in the console. |
| `Reporting` | `False` | `Stopped` | The console stopped the agent's reporting. The agent sends nothing, and reads no directive, until its Pod restarts. | Set the agent's reporting mode back to report in the console, then restart the Pod: `kubectl rollout restart statefulset/holos-agent`. |
| `Reporting` | `False` | `StacksUnavailable` | The agent reports 0 previews: the cluster serves no Stack kind, since the Holos API is not installed, or the agent may not list Stacks. | On a cluster without the Holos API, none: the namespace has no previews. Otherwise apply `holos-agent-stacks-rbac.yaml`, or have reading Stacks aggregated into `admin`. |
| `Reporting` | `False` | `SubmitFailed` | The agent could not hand its report to Machine Room's spool, or the enrolled configuration does not name the agent. | Check the agent's volume and its log. |
| `Reporting` | `False` | `NotPlaced` | The site enrolled with a configuration that names no cluster, so the hub would drop its reports; the agent sends none. | Issue a new token for the project's placement on this cluster and apply its Secret, so the site enrolls again. |
| `Reporting` | `False` | `PublishRuleInvalid` | The `publishRule` is not a CEL expression that evaluates to a bool, so the agent publishes nothing. The message has the error. | Fix `publishRule`; try it with `holos-agent check-rule`. |
| `Reporting` | `False` | `PublishDenied` | The [allowlist](#what-the-agent-publishes) denied the last report. The message says whether your `publishRule` did, or no rule of the release allows it. | If your `publishRule` should not, change it. If no rule of the release allows it, read the agent's log and install another release. |
| `IdentityValid` | `Unknown` | `NotEnrolled` | The site has no identity yet. | |
| `IdentityValid` | `True` | `Valid` | The site's identity is valid for more than 30 days, or does not expire. | |
| `IdentityValid` | `True` | `IdentityExpiring` | The site's identity expires within 30 days. The console renews it: see [Renewal](#renewal). | |
| `IdentityValid` | `False` | `IdentityExpired` | The site's identity expired: the earliest of its server JWT's, that JWT's issuer's, and its NATS user JWT's expiry. | As the project's owner, renew the agent, as [Renewal](#renewal) says, or issue a new token, which makes a new agent. |
| `IdentityValid` | `Unknown` | `IdentityUnreadable` | The agent could not read the site's identity. | Check the agent's volume and its log; if it persists, issue a new token and apply its Secret. |
| `IdentityValid` | `True` | `RenewalFailed` | The last renewal failed, and the site runs on the identity it had. The console sends another token within a day while the agent is connected. | None yet. If it fails again, read the agent's log and its renewal in the console, and before the identity expires, issue a new token. |

## Upgrade notes

From v0.15.0: what the broker sends passes an allowlist too, and its reports
and answers no longer quote the cluster:
[What the broker sends](docs/broker.md#what-the-broker-sends).

From v0.14.0: v0.15.0 applies `publishRule`, which earlier ones
ignored. Try a `publishRule` that is set already with
`holos-agent check-rule` before you upgrade: one that does not compile, or
that denies the usage report, stops the agent's reports.

From v0.12.0: v0.13.0 is the first release that renews its identity. An
agent of an earlier release stops when its identity expires, 90 days after
it enrolled. `RenewalFailed` of `IdentityValid` is `True` now, since the site
still runs on the identity it had.

From v0.5.0: v0.6.0 is the first release that reports usage. On a
cluster whose `admin` does not read Stacks, apply `holos-agent-stacks-rbac.yaml`, or the agent reports 0
previews and says `StacksUnavailable`. The reason `NotStarted` of
`Reporting` is gone: before the first report it is `Starting`, and before
the site enrolled `NotEnrolled`. The agent reports only when its enrolled
configuration names the cluster of its placement, which the console's
provisioning helper writes since placements; a site enrolled before then
says `NotPlaced` until it enrolls again with a new token.

From v0.4.0: a site enrolls under a [name of its own](#site-identity), not
the pod's host name. A site enrolled, or enrolling, already keeps its host
name; it gets its own name the next time it enrolls with a new token.

From v0.3.0: the agent writes its conditions to the ConfigMap
`holos-agent-status`, which every install already has, with rights the
`admin` binding already grants. The reason `UplinkConnectionLimit` is now
`ConnectionLimit`.

From v0.2.0: the agent enrolls from the Secret `holos-agent-provisioning`
alone. A `provisioning.jwt` written into the configuration directory by
hand no longer makes it start Machine Room; apply the Secret instead.

From v0.1.0: the StatefulSet's `podManagementPolicy` is now `Parallel`, which
Kubernetes does not let change on an existing StatefulSet, so applying this
release over v0.1.0's `holos-agent.yaml` fails. Delete the StatefulSet
`holos-agent` first, which deletes its volume and with it the site's
identity, then apply. v0.1.0 enrolled nothing, so nothing is lost. This
release also mounts the ServiceAccount's token and binds it to `admin`.

## Verify a release

Each release image, the agent's and the broker's, is signed keyless with
cosign by the release workflow, and carries an SBOM and a provenance
attestation. The release notes give each image's digest. Verify the agent's,
and the broker's the same way with `ghcr.io/holos-run/holos-broker`:

```bash
cosign verify ghcr.io/holos-run/agent@sha256:<digest> \
  --certificate-identity https://github.com/holos-run/agent/.github/workflows/release.yaml@refs/tags/<tag> \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

## Build and test

```bash
go build ./...
go vet ./...
go test -race ./...
golangci-lint run ./...
docker build -t holos-agent .
docker build --target holos-broker -t holos-broker .
```

The tests include a smoke test that builds `holos-agent`, starts it with an
empty configuration directory against a fake Kubernetes API, checks that it
waits for the provisioning Secret and refuses an expired token, and writes
both to its status ConfigMap, and stops it with SIGTERM. The unit tests of
`internal/enroll` follow enrollment across Machine Room's restart against a
fake API and hub, and reach each reason the agent sets from the failure that
causes it; those of `internal/uplink` probe a NATS server in operator mode
that refuses, revokes and limits the site; those of `internal/allowlist` hold rules
against messages; those of `internal/usage` count
a table of Stack states, follow the directive's three modes, build the
report and spool it, and read the directive from a NATS key-value bucket;
those of `internal/status` write
the ConfigMap by server-side apply to a fake API, and check the words of
Machine Room's log the agent counts reconnects from against the
stream-replicator `go.mod` pins.

Check the manifests the release renders, with a dummy digest. check-manifest
checks the plain YAML's objects, rights and network; check-rgd checks that a
`HolosAgent` expands into the objects of `holos-agent.yaml`, and evaluates
its status conditions for sample ConfigMaps:

```bash
mkdir -p dist
image="ghcr.io/holos-run/agent@sha256:$(printf '0%.0s' {1..64})"
scripts/render-manifest "$image" > dist/holos-agent.yaml
scripts/render-manifest "$image" holos-agent-rgd.yaml > dist/holos-agent-rgd.yaml
cp deploy/holos-agent-stacks-rbac.yaml dist/
broker="ghcr.io/holos-run/holos-broker@sha256:$(printf '0%.0s' {1..64})"
scripts/render-manifest "$broker" holos-broker.yaml > dist/holos-broker.yaml
go run ./scripts/check-manifest dist/holos-agent.yaml dist/holos-agent-stacks-rbac.yaml dist/holos-broker.yaml
go run ./scripts/check-rgd dist/holos-agent.yaml dist/holos-agent-rgd.yaml
```

The end-to-end test makes a kind cluster, installs KRO v0.10.0, builds the
image, and checks what a `HolosAgent` and `kubectl apply -n` of
`holos-agent.yaml` make, as a namespace owner, that the agent leaves its
wait for a provisioning Secret and says why tokens no hub enrolls fail, and
that the conditions it writes reach the `HolosAgent` and outlast a KRO
reconcile and a plain re-apply. It installs the broker with
`holos-broker.yaml` too, and checks its rights, its status and its
enrollment, as [docs/broker.md](docs/broker.md) says. It does not check the
platform's admission policies, that the NetworkPolicy is enforced, or that
the agent trusts the CA. It needs docker, kind,
kubectl, helm, jq and go, and deletes the cluster when it ends:

```bash
test/e2e/run.sh
```

## Configuration

| Variable | Meaning |
|---|---|
| `HOLOS_AGENT_CONFIG_DIR` | Machine Room's configuration directory. Default `/var/lib/holos-agent`. It must not hold white space, quotes, backslashes, `#` or `{{`. |
| `HOLOS_AGENT_NAMESPACE` | The namespace of the site. Required. The manifests set it from the downward API. |
| `HOLOS_AGENT_ORGANIZATION` | The organization the namespace belongs to. The manifests leave it empty, and the agent reports the organization the provisioning token was issued for, which enrollment writes to `plugin.holos.organization` in Machine Room's configuration file. Set, it overrides that. |
| `HOLOS_AGENT_PROJECT` | The project the namespace belongs to. The manifests leave it empty, and the agent reports the project the provisioning token was issued for, which enrollment writes to `plugin.holos.project` in Machine Room's configuration file. Set, it overrides that. |
| `HOLOS_AGENT_DELIVERY_MODE` | `OverTheAir`, the default, or `ChangeTicket`. A `HolosAgent` sets it from `deliveryMode`. |
| `HOLOS_AGENT_PUBLISH_RULE` | A CEL expression that narrows [what the agent publishes](#what-the-agent-publishes). A `HolosAgent` sets it from `publishRule`. Empty narrows nothing. |
| `KUBECONFIG` | Read only outside a pod: the kubeconfig to reach the API with. In a pod the agent uses its ServiceAccount. |
| `SSL_CERT_DIR` | Set only with a CA: `/etc/ssl/certs:/etc/holos-agent/ca`, the system's certificates and the CA ConfigMap's. |

With no arguments, `holos-agent` runs the site. `holos-agent check-rule` tries
a `publishRule`. With other arguments, it passes them
to Machine Room's command line, as `holos-agent --help` shows.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
