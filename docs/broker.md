# holos-broker

The Holos broker is the platform team's agent on a cluster. It is a second
[Machine Room](https://github.com/choria-io/machine-room) site, built from
this repository with the project agent, and released with it as a second
image, `ghcr.io/holos-run/holos-broker`. The cluster is the site.

The broker reads the records the Holos console writes for it, acts on the
projects people claim on the cluster, and reports what it did. It shares
enrollment, the uplink, its status and its facts with the project agent, and
differs from it in three ways:

- A platform engineer installs it, once per cluster, as a cluster admin.
  Its manifest may hold cluster-scoped objects. The project agent's never
  may.
- It takes no product over the air, and nothing outside GitOps but the
  emergency update of its own image. Machine Room checks the product list
  of its bucket against a key nobody holds, as for the project agent, so no
  product runs in the broker's pod.
- It reads every record of its bucket, and acts on each kind of record
  with a handler of its own.

## Current state

This release enrolls the broker, replicates to the uplink and reads every
record of its bucket. It acts on claims, releases and owner changes,
and reports each placement it holds and the cluster's claim policy, as
[Claims, owners and reports](#claims-owners-and-reports) and
[Releases and the hold](#releases-and-the-hold) say, where the
cluster's values of them are set; the distribution's package sets them.
`holos-broker.yaml` sets none, so a broker installed from it alone acts on
no claim. It reports [what the cluster offers](#what-the-cluster-offers)
with or without them. It takes an [emergency update](#the-emergency-update) of its own
image where the platform grants it the right. Every other record goes to
the handler of unknown kinds, which says so in the broker's log and in its
condition `Records`.

## Install

```bash
kubectl apply -f holos-broker.yaml
```

`holos-broker.yaml` makes the namespace `holos-broker` and, in it, the
broker's ServiceAccount, Role, RoleBinding, status ConfigMap,
NetworkPolicy and StatefulSet of one replica. Across the cluster it makes
the ClusterRole and ClusterRoleBinding `holos-broker`. A platform that
installs Holos from its distribution gets the same objects from the
broker's package instead.

The broker then waits, without limit, for the Secret
`holos-broker-provisioning`. A Cluster Admin of the organization issues a
broker token on the cluster's page in the Holos console, and runs the one
`kubectl apply` command the page shows once. It applies the Secret to the
broker's namespace. `holos-broker.yaml` does not hold the Secret, so
applying it again never empties one.

Before it enrolls, the broker reads the UID of the namespace `kube-system`,
and reports it as the fact `kube_system_uid`. The console enrolls a broker
only with it, and refuses a second broker that reports another UID for the
same cluster.

## The broker renews its identity

Enrollment gives the broker an identity that lasts 90 days. From 30 days
before its end, the console renews it, and nobody has to do anything:

1. The broker reports when its identity expires, as the fact
   `identity_expire_time`. The cluster's page in the console shows it.
2. The console writes a renewal token to the broker's bucket, at
   `holos.console.broker.renewal`.
3. The broker sets its identity aside, keeps its NATS key and its name, and
   starts again to enroll with the token. The console answers with the same
   broker. It takes about 20 seconds.
4. If the uplink does not accept the new identity in 15 minutes, the broker
   puts the old one back, and says so in its condition `IdentityValid`, as
   `RenewalFailed`. The console still sees the old date, and writes another
   token within a day.

The broker keeps what it holds of each placement, which is in the ConfigMap
`holos-broker-placements` and not in the identity.

A broker that is off for longer than its identity lasts cannot renew it.
When it runs again, a Cluster Admin issues a new broker token on the
cluster's page and runs the one `kubectl apply` command it shows. The broker
sees the new Secret within seconds, starts again, and enrolls with a new key.
The same steps enroll a broker of a release before v0.13.0, which does not
renew.

## Rights

| Where | Object | Verbs |
|---|---|---|
| The cluster | Namespace `kube-system` | get |
| `holos-broker` | Secret `holos-broker-provisioning` | get, delete |
| `holos-broker` | ConfigMap `holos-broker-status` | get, patch |
| `holos-broker` | ConfigMap `holos-broker-placements` | get, patch |

`holos-broker.yaml` grants no right on the broker's StatefulSet, so a broker
installed from it declines every emergency update. The distribution's
package grants it, with an admission policy that holds it to the image.

Each rule names the one object it covers. `scripts/check-manifest` holds the
manifest to exactly these rights, so a release that needs more changes the
check with the manifest.

## Network

As the project agent: no connection in, and out only DNS on port 53, and
TCP to ports 443 and 6443. The broker connects to `enroll.holos.build` to
enroll, to `uplink.holos.build` to replicate, and to the Kubernetes API.

## The loop

Once the broker runs enrolled, the loop of `internal/broker` reads every
record of the site's copy of the `CONFIG` bucket, at its start and at each
change. The console writes the records to the broker's bucket on the hub,
and Machine Room copies them down:

| Key | Kind |
|---|---|
| `holos.console.placements.{project}` | `placement`: a claim or a release |
| `holos.console.owners.{project}` | `owners`: an owner change |
| `holos.console.delegations.{project}.{api_group}.{kind}.{name}` | `delegation`: a delegated write |
| `holos.console.forms.{project}.{digest}` | `form`: a change that a person filled in in a form, or an object that they delete |
| `holos.console.broker.update` | `emergency-update`: the emergency update directive |
| `holos.console.broker.renewal` | `renewal`: a token to renew the broker's own identity |

The loop hands each record to the handler whose prefix is the longest that
matches its key, or to the handler of unknown kinds. Machine Room copies
the bucket again at each start, and the console signs each record again
about every 3 minutes, so a handler reads one record many times. Each
handler is idempotent: it keys what it does on the counter the record
carries, such as a placement's `placement_generation`. A handler that fails
is tried again, with the key's newest record, after 5 seconds, doubling to
5 minutes.

A key the console deletes from the bucket reaches no handler. A missing
record is never read as a release or a delete.

The handlers send what they did back to the console as Machine Room
submissions, in protobuf JSON: a `PlacementReport` on
`holos.console.broker.placement`, and an `Answer` on
`holos.console.delegation.answer`. [What the broker sends](#what-the-broker-sends)
has the rules they pass.

## What the broker sends

Everything the broker's own code sends to the console over the uplink passes
an allowlist first, which denies what no rule allows. There are seven
messages and one rule for each, a [CEL](https://cel.dev) expression, which is
compiled into the image, so the image's signature is the rule's too.

No rule has room for text of the cluster but three: what your platform team
wrote in git to describe a capability, a project claimed in git, and what a
project made, in the fields that your platform team named. A name, an ID, an address or a
domain has a fixed form, and `message`, the one field with words, holds one
of the sentences the rule lists, or nothing. What an admission policy, KRO or
the API server says goes to the broker's log, and what KRO says is in the
root's status too. Both stay on the cluster.

**The placement report**: what became of a claim or a release.

```
subject == "holos.console.broker.placement" &&
fields.all(f, f in [
  "placement", "placement_generation", "state", "reason", "message",
  "purge_time", "report_time", "pending_members"
]) &&
message.placement.matches("^projects/[a-z0-9-]{1,63}/placements/[a-z0-9-]{1,63}$") &&
message.pending_members.all(m, size(m) <= 254 && m.matches("^[^@[:space:][:cntrl:]]+@[^@[:space:][:cntrl:]]+$")) &&
message.message in [
  "",
  "the broker created the project's root and does not see it yet",
  "KRO has not reconciled the project's root yet; if it stays so, the platform team checks that the project-root definition is installed",
  "KRO has not reconciled the latest change of the project's root yet",
  "KRO is making what the project's root holds",
  "KRO could not make what the project's root holds yet; the broker's log and the status of the ProjectRoot, both on the cluster, have KRO's words",
  "the cluster has no claim policy, so nobody may claim a project on it; the platform team commits one",
  "the cluster's claim policy does not list the person's email address, and allows no email domain",
  "the cluster's claim policy allows neither the person's email domain nor their email address",
  "the person holds as many projects on the cluster as its claim policy allows one person",
  "the cluster holds as many projects as its claim policy allows",
  "the cluster keeps the project's name, or a root of the name belongs to another person",
  "the cluster refused the project's root; the broker's log on the cluster says why",
  "a namespace of the project's name exists on the cluster and is being deleted; confirm the hand over again once it is gone",
  "a namespace of the project's name exists on the cluster, and the broker may not adopt it: Argo CD tracks it",
  "a namespace of the project's name exists on the cluster, and the broker may not adopt it: another KRO instance owns it",
  "a namespace of the project's name exists on the cluster, and the cluster does not let the broker adopt it; the broker's log on the cluster says why",
  "a namespace of the project's name exists on the cluster, and the broker adopts it only with proof that you control it: make the ConfigMap holos-project-adoption in it, whose key placement holds the resource name of this placement, then confirm the hand over again",
  "a namespace of the project's name exists on the cluster, and its ConfigMap holos-project-adoption does not name this placement: delete the ConfigMap, make it again with the resource name of this placement in its key placement, then confirm the hand over again",
  "everyone's access to the project's namespace is cut, and its workloads keep running; the broker deletes the namespace at the purge time, unless the project is claimed again first",
  "the project is released, and the broker holds no namespace of it on the cluster"
]
```

**The answer** to a record the console signed.

```
subject == "holos.console.delegation.answer" &&
fields.all(f, f in [
  "request_id", "state", "reason", "message", "purpose", "object",
  "object.project", "object.placement", "object.api_group", "object.kind",
  "object.name", "owners_generation", "answer_time", "placement_generation",
  "enabled_capabilities",
  "host_approvals", "host_approvals.kind", "host_approvals.name",
  "host_approvals.host",
  "refused_host_approvals", "refused_host_approvals.reason",
  "refused_host_approvals.approval", "refused_host_approvals.approval.kind",
  "refused_host_approvals.approval.name",
  "refused_host_approvals.approval.host",
  "limits", "limits.figure", "limits.value",
  "refused_limits", "refused_limits.limit", "refused_limits.limit.figure",
  "refused_limits.limit.value", "refused_limits.reason",
  "refused_limits.maximum",
  "stops", "stops.kind", "stops.name", "stops.authority", "stops.reason",
  "stops.person", "stops.stop_time", "stops_known",
  "refused_stops", "refused_stops.kind", "refused_stops.name",
  "refused_stops.authority", "refused_stops.lift", "refused_stops.reason",
  "model_shares", "model_shares.kind", "model_shares.name", "model_shares.amount",
  "refused_model_shares", "refused_model_shares.share",
  "refused_model_shares.share.kind", "refused_model_shares.share.name",
  "refused_model_shares.share.amount", "refused_model_shares.reason",
  "path_approvals", "path_approvals.kind", "path_approvals.name",
  "path_approvals.path", "path_approvals.way", "path_approvals.secret",
  "path_approvals.key", "path_approvals.issuer", "path_approvals.subjects",
  "refused_path_approvals", "refused_path_approvals.reason",
  "refused_path_approvals.approval", "refused_path_approvals.approval.kind",
  "refused_path_approvals.approval.name", "refused_path_approvals.approval.path",
  "refused_path_approvals.approval.way", "refused_path_approvals.approval.secret",
  "refused_path_approvals.approval.key", "refused_path_approvals.approval.issuer",
  "refused_path_approvals.approval.subjects",
  "access_approvals", "access_approvals.project", "access_approvals.service_account",
  "access_approvals.service", "access_approvals.methods", "access_approvals.paths",
  "access_approvals.approve_time", "access_approvals.addresses",
  "refused_access_approvals", "refused_access_approvals.reason",
  "refused_access_approvals.approval", "refused_access_approvals.approval.project",
  "refused_access_approvals.approval.service_account",
  "refused_access_approvals.approval.service",
  "refused_access_approvals.approval.methods",
  "refused_access_approvals.approval.paths",
  "refused_access_approvals.approval.approve_time",
  "refused_access_approvals.approval.addresses"
]) &&
message.stops.size() <= 102 &&
message.stops.all(s,
  s.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  s.name.matches("^[a-z0-9.-]{1,253}$") &&
  s.reason.size() <= 200 &&
  s.reason.matches("^[^[:cntrl:]]*$") &&
  s.person.matches("^[A-Za-z0-9_]{1,128}$")
) &&
message.refused_stops.size() <= 204 &&
message.refused_stops.all(s,
  s.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  s.name.matches("^[a-z0-9.-]{1,253}$")
) &&
message.model_shares.size() <= 50 &&
message.model_shares.all(s,
  s.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  s.name.matches("^[a-z0-9.-]{1,253}$") &&
  s.amount.matches("^[0-9]{1,5}[.][0-9]{2}$")
) &&
message.refused_model_shares.size() <= 50 &&
message.refused_model_shares.all(r,
  r.share.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  r.share.name.matches("^[a-z0-9.-]{1,253}$") &&
  r.share.amount.matches("^[0-9]{1,5}[.][0-9]{2}$")
) &&
message.path_approvals.size() <= 100 &&
message.path_approvals.all(a,
  a.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  a.name.matches("^[a-z0-9.-]{1,253}$") &&
  a.path.matches("^/[A-Za-z0-9._~/-]{1,199}$") &&
  a.way in ["github", "standard-webhooks", "token", "cluster-token"] &&
  a.secret.matches("^[a-z0-9.-]{0,253}$") &&
  a.key.matches("^[A-Za-z0-9._-]{0,253}$") &&
  a.issuer.matches("^(https://[A-Za-z0-9.:/_~-]{1,245})?$") &&
  a.subjects.size() <= 10 &&
  a.subjects.all(s, s.matches("^[A-Za-z0-9:/@._+=|~-]{1,252}[*]?$"))
) &&
message.refused_path_approvals.size() <= 100 &&
message.refused_path_approvals.all(a,
  a.approval.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  a.approval.name.matches("^[a-z0-9.-]{1,253}$") &&
  a.approval.path.matches("^/[A-Za-z0-9._~/-]{1,199}$") &&
  a.approval.way in ["github", "standard-webhooks", "token", "cluster-token"] &&
  a.approval.secret.matches("^[a-z0-9.-]{0,253}$") &&
  a.approval.key.matches("^[A-Za-z0-9._-]{0,253}$") &&
  a.approval.issuer.matches("^(https://[A-Za-z0-9.:/_~-]{1,245})?$") &&
  a.approval.subjects.size() <= 10 &&
  a.approval.subjects.all(s, s.matches("^[A-Za-z0-9:/@._+=|~-]{1,252}[*]?$"))
) &&
message.access_approvals.size() <= 100 &&
message.access_approvals.all(a,
  a.project.matches("^[a-z0-9-]{0,63}$") &&
  a.service_account.matches("^[a-z0-9.-]{0,253}$") &&
  a.service.matches("^[a-z0-9-]{0,63}$") &&
  a.methods.size() <= 7 &&
  a.methods.all(m, m in ["DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT"]) &&
  a.paths.size() <= 10 &&
  a.paths.all(p, p.matches("^/[A-Za-z0-9._~:@+=/-]{0,198}[*]?$")) &&
  a.addresses.matches("^([0-9a-f.:]{2,39}/[0-9]{1,3})?$")
) &&
message.refused_access_approvals.size() <= 100 &&
message.refused_access_approvals.all(a,
  a.approval.project.matches("^[a-z0-9-]{0,63}$") &&
  a.approval.service_account.matches("^[a-z0-9.-]{0,253}$") &&
  a.approval.service.matches("^[a-z0-9-]{0,63}$") &&
  a.approval.methods.size() <= 7 &&
  a.approval.methods.all(m, m in ["DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT"]) &&
  a.approval.paths.size() <= 10 &&
  a.approval.paths.all(p, p.matches("^/[A-Za-z0-9._~:@+=/-]{0,198}[*]?$")) &&
  a.approval.addresses.matches("^([0-9a-f.:]{2,39}/[0-9]{1,3})?$")
) &&
message.enabled_capabilities.size() <= 200 &&
message.enabled_capabilities.all(c, c.matches("^[a-z0-9-]{1,63}$")) &&
message.host_approvals.size() <= 100 &&
message.host_approvals.all(a,
  a.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  a.name.matches("^[A-Za-z0-9._-]{1,253}$") &&
  a.host.matches("^[a-z0-9.-]{1,253}$")
) &&
message.refused_host_approvals.size() <= 100 &&
message.refused_host_approvals.all(r,
  r.approval.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  r.approval.name.matches("^[A-Za-z0-9._-]{1,253}$") &&
  r.approval.host.matches("^[a-z0-9.-]{1,253}$")
) &&
message.limits.size() <= 32 &&
message.limits.all(l,
  l.figure.matches("^[a-z0-9./-]{1,253}$") &&
  l.value.matches("^[0-9]{1,16}(m|Mi|Gi)?$")
) &&
message.refused_limits.size() <= 32 &&
message.refused_limits.all(r,
  r.limit.figure.matches("^[a-z0-9./-]{1,253}$") &&
  r.limit.value.matches("^[0-9]{1,16}(m|Mi|Gi)?$") &&
  r.maximum.matches("^([0-9]{1,16}(m|Mi|Gi)?)?$")
) &&
message.request_id.matches("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$") &&
message.object.project.matches("^[a-z0-9-]{0,63}$") &&
message.object.placement.matches("^[a-z0-9-]{0,63}$") &&
message.object.api_group.matches("^[a-z0-9.-]{0,253}$") &&
message.object.kind.matches("^[A-Za-z0-9-]{0,63}$") &&
message.object.name.matches("^[a-z0-9.-]{0,253}$") &&
message.message in [
  "",
  "the broker dropped the record, which does not verify",
  "the record is not for the project or the object of its key",
  "the record is for a placement on another cluster",
  "the claim's first write does not verify, or is not the claim's",
  "the record's instance is not the object the record names",
  "the broker holds a newer change than the record's",
  "the project's root holds the owner change",
  "the cluster refused the owner change; the broker's log on the cluster says why",
  "the project's namespace holds what its owners enabled",
  "the project is claimed in Git, and the namespace of its name on the cluster is not the project's",
  "Git does not name the person as an owner of the project",
  "the broker makes no object of the kind the record names",
  "the broker holds no live claim of the project on the cluster",
  "the object is written",
  "the cluster refused the object; the broker's log on the cluster says why",
  "the change is saved",
  "the cluster does not have the person as an owner or an editor of the project",
  "the cluster has no such form, or the form does not allow the change",
  "the project may not use the capability now",
  "the object is not on the cluster",
  "an object of the name exists on the cluster",
  "the list is full",
  "the cluster does not take a value of the change; the broker's log on the cluster says why",
  "the cluster refused the change; the broker's log on the cluster says why",
  "the object is gone, or the cluster is deleting it",
  "the broker deletes no object of the kind for the capability",
  "Argo CD makes the object from a Git repository, so it is deleted there",
  "another object made this one, and it goes when that one is deleted"
]
```

**The claim policy**, which the console shows on the cluster's page. It also
says which roles the broker gives people, and that it takes a project's name
and description, what its owners enabled, the changes of forms, the hosts
and the paths that owners approved, that it takes the callers they let in, and the limits they raised. It names the kinds of object that
the broker deletes for a person, and those of which it takes a stop or a share of the
model budget. It never holds what a person chose.

```
subject == "holos.console.broker.claimpolicy" &&
fields.all(f, f in [
  "allowed_domains", "allowed_emails", "max_projects_per_person",
  "max_projects", "hold_duration", "report_time", "project_roles",
  "project_details", "project_capabilities", "form_changes",
  "host_approvals", "project_limits",
  "object_deletes", "object_deletes.group", "object_deletes.resource",
  "object_deletes.owner_only", "stoppable_kinds",
  "model_share_kinds", "path_approvals", "access_approvals"
]) &&
message.stoppable_kinds.size() <= 20 &&
message.stoppable_kinds.all(k, k.matches("^[A-Za-z0-9]{1,63}$")) &&
message.model_share_kinds.size() <= 20 &&
message.model_share_kinds.all(k, k.matches("^[A-Za-z0-9]{1,63}$")) &&
message.object_deletes.size() <= 200 &&
message.object_deletes.all(k,
  k.group.matches("^[a-z0-9.-]{1,253}$") &&
  k.resource.matches("^[a-z0-9-]{1,63}$")
) &&
message.allowed_domains.all(d, d.matches("^[a-z0-9.-]{1,253}$")) &&
message.allowed_emails.all(m, size(m) <= 254 && m.matches("^[^@[:space:][:cntrl:]]+@[^@[:space:][:cntrl:]]+$"))
```

**A capability** the cluster offers, one message for each. The name, the
description, the category and the contact are the text your platform team
committed to git, and so are the labels and the help texts of its lists and
forms, which name fields and hold no value of an object. The reason of a condition is one word. No field holds the
condition's message, the capability's instructions, or an entry of a list of
projects that names no project of the console: of those the message has the
number alone.

```
subject == "holos.console.broker.capabilities" &&
fields.all(f, f in [
  "set_number", "set_size", "catalog", "report_time",
  "connector", "connector.uri", "connector.cloud_reachable",
  "capability", "capability.capability_id", "capability.display_name",
  "capability.description", "capability.category", "capability.contact",
  "capability.access", "capability.enabled_by_default",
  "capability.use_method", "capability.ready", "capability.ready_reason",
  "capability.enforced", "capability.enforced_reason",
  "capability.available_projects",
  "capability.unknown_available_project_count",
  "capability.enabled_projects", "capability.unknown_enabled_project_count",
  "capability.lists", "capability.lists.group", "capability.lists.resource",
  "capability.lists.columns", "capability.lists.columns.label",
  "capability.lists.columns.path", "capability.lists.columns.link_path",
  "capability.lists.columns.format",
  "capability.forms", "capability.forms.form_id", "capability.forms.title",
  "capability.forms.group", "capability.forms.resource",
  "capability.forms.action", "capability.forms.fields",
  "capability.forms.fields.label", "capability.forms.fields.help_text",
  "capability.forms.fields.input", "capability.forms.fields.path",
  "capability.forms.fields.choices",
  "capability.forms.fields.choices.string_value",
  "capability.forms.fields.choices.integer_value",
  "capability.forms.fields.choices.label"
]) &&
message.connector.uri.matches("^(https://[a-z0-9.-]{1,253}(:[0-9]{1,5})?(/[A-Za-z0-9._~/-]*)?)?$") &&
message.connector.uri.size() <= 512 &&
message.capability.capability_id.matches("^[a-z0-9-]{0,63}$") &&
message.capability.display_name.size() <= 63 &&
message.capability.description.size() <= 1024 &&
message.capability.category.size() <= 63 &&
message.capability.contact.size() <= 253 &&
message.capability.ready_reason.matches("^[A-Za-z0-9_,:]{0,128}$") &&
message.capability.enforced_reason.matches("^[A-Za-z0-9_,:]{0,128}$") &&
message.capability.available_projects.all(p, p.matches("^[a-z0-9-]{1,63}$")) &&
message.capability.enabled_projects.all(p, p.matches("^[a-z0-9-]{1,63}$")) &&
message.capability.lists.size() <= 16 &&
message.capability.lists.all(l,
  l.group.matches("^[a-z0-9.-]{1,253}$") &&
  l.resource.matches("^[a-z0-9-]{1,63}$") &&
  l.columns.size() <= 12 &&
  l.columns.all(c,
    c.label.size() <= 63 &&
    c.path.matches("^(metadata|spec|status)[.][A-Za-z0-9._-]{1,246}$") &&
    c.link_path.matches("^((spec|status)[.][A-Za-z0-9._-]{1,246})?$")
  )
) &&
message.capability.forms.size() <= 16 &&
message.capability.forms.all(f,
  f.form_id.matches("^[a-z0-9-]{1,63}$") &&
  f.title.size() <= 63 &&
  f.group.matches("^[a-z0-9.-]{1,253}$") &&
  f.resource.matches("^[a-z0-9-]{1,63}$") &&
  f.fields.size() <= 16 &&
  f.fields.all(d,
    d.label.size() <= 63 &&
    d.help_text.size() <= 512 &&
    d.path.matches("^(metadata|spec)[.][A-Za-z0-9._-]{1,248}$") &&
    d.choices.size() <= 32 &&
    d.choices.all(c, c.string_value.size() <= 253 && c.label.size() <= 63)
  )
)
```

**The projects claimed in git**, all of them in one message, with their members'
email addresses. The names and the descriptions are the text of git.

```
subject == "holos.console.broker.gitprojects" &&
fields.all(f, f in [
  "report_number", "withheld", "report_time",
  "projects", "projects.project_id", "projects.display_name",
  "projects.description", "projects.owners", "projects.editors",
  "projects.viewers"
]) &&
message.projects.size() <= 2000 &&
(!message.withheld || message.projects.size() == 0) &&
message.projects.all(p,
  p.project_id.matches("^[a-z0-9-]{1,63}$") &&
  p.display_name.size() <= 63 &&
  p.description.size() <= 500 &&
  p.owners.all(m, size(m) <= 254 && m.matches("^[^@[:space:][:cntrl:]]+@[^@[:space:][:cntrl:]]+$")) &&
  p.editors.all(m, size(m) <= 254 && m.matches("^[^@[:space:][:cntrl:]]+@[^@[:space:][:cntrl:]]+$")) &&
  p.viewers.all(m, size(m) <= 254 && m.matches("^[^@[:space:][:cntrl:]]+@[^@[:space:][:cntrl:]]+$"))
)
```

**What a project made**, one message for each project. The values are those of
the fields that the lists and the forms of a capability name. The rule cannot
know those names, so it holds each value to its length. That the broker reads no
other field is in its code, and a test against a real API server holds it to
that: see [What the projects made](#what-the-projects-made).

```
subject == "holos.console.broker.objects" &&
fields.all(f, f in [
  "report_number", "project_id", "source", "report_time",
  "limits", "limits.figure", "limits.used", "limits.limit",
  "limits.default_limit", "limits.maximum",
  "lists", "lists.capability_id", "lists.group", "lists.resource",
  "lists.unreadable", "lists.object_count",
  "lists.objects", "lists.objects.object_id", "lists.objects.fields",
  "lists.objects.fields.path", "lists.objects.fields.string_value",
  "lists.objects.fields.integer_value", "lists.objects.fields.bool_value",
  "lists.objects.fields.list_value",
  "lists.objects.fields.list_value.entries",
  "lists.objects.fields.entry_count", "lists.objects.fields.truncated",
  "lists.objects.object_uid", "lists.objects.deleting",
  "lists.objects.holder", "lists.objects.holder.git",
  "lists.objects.holder.git.application",
  "lists.objects.holder.git.repository", "lists.objects.holder.object",
  "lists.objects.holder.object.kind", "lists.objects.holder.object.object_id",
  "production",
  "model_budget", "model_budget.daily_amount", "model_budget.dashboard_uri"
]) &&
message.project_id.matches("^[a-z0-9-]{1,63}$") &&
message.model_budget.daily_amount.matches("^([0-9]{1,5}[.][0-9]{2})?$") &&
message.model_budget.dashboard_uri.size() <= 512 &&
message.model_budget.dashboard_uri.matches("^(https://[a-z0-9.:-]+/[A-Za-z0-9._~/%?&=+-]*)?$") &&
message.limits.size() <= 32 &&
message.limits.all(l,
  l.figure.matches("^[a-z0-9./-]{1,253}$") &&
  [l.used, l.limit, l.default_limit, l.maximum].all(v, v.matches("^[0-9]{1,16}(m|Mi|Gi)?$"))
) &&
message.lists.all(l,
  l.capability_id.matches("^[a-z0-9-]{1,63}$") &&
  l.group.matches("^[a-z0-9.-]{1,253}$") &&
  l.resource.matches("^[a-z0-9-]{1,63}$") &&
  l.objects.size() <= 500 &&
  l.objects.all(o,
    o.object_id.matches("^[a-z0-9.-]{1,253}$") &&
    o.object_uid.matches("^[0-9a-f-]{0,36}$") &&
    (!has(o.holder) ||
      o.holder.git.application.matches("^[a-z0-9.-]{0,253}$") &&
      o.holder.git.repository.size() <= 512 &&
      o.holder.git.repository.matches("^(https://[A-Za-z0-9.:-]+/[A-Za-z0-9._~/%-]+)?$") &&
      o.holder.object.kind.matches("^[A-Za-z0-9]{0,63}$") &&
      o.holder.object.object_id.matches("^[a-z0-9.-]{0,253}$")) &&
    o.fields.all(f,
      f.path.matches("^(metadata|spec|status)[.][A-Za-z0-9._-]{1,246}$") &&
      f.string_value.size() <= 1024 &&
      f.list_value.entries.size() <= 200 &&
      f.list_value.entries.all(e, e.size() <= 1024)
    )
  )
)
```

**How many objects the projects had**, for each day. It holds numbers, the names
of the kinds that your capabilities offer, and the IDs of projects: see
[What the projects made, in numbers](#what-the-projects-made-in-numbers).

```
subject == "holos.console.broker.usage" &&
fields.all(f, f in [
  "day", "report_time",
  "kinds", "kinds.capability_id", "kinds.group", "kinds.resource",
  "not_counted", "not_counted.capability_id", "not_counted.group",
  "not_counted.resource",
  "projects", "projects.project_id", "projects.source",
  "projects.counts", "projects.counts.kind_number", "projects.counts.count",
  "projects.not_counted_kind_numbers"
]) &&
message.day.matches("^[0-9]{4}-[0-9]{2}-[0-9]{2}$") &&
message.kinds.all(k,
  k.capability_id.matches("^[a-z0-9-]{1,63}$") &&
  k.group.matches("^[a-z0-9.-]{1,253}$") &&
  k.resource.matches("^[a-z0-9-]{1,63}$")
) &&
message.not_counted.all(k,
  k.capability_id.matches("^[a-z0-9-]{1,63}$") &&
  k.group.matches("^[a-z0-9.-]{1,253}$") &&
  k.resource.matches("^[a-z0-9-]{1,63}$")
) &&
message.projects.all(p, p.project_id.matches("^[a-z0-9-]{1,63}$"))
```

### A rule of your own

`HOLOS_BROKER_PUBLISH_RULE` is the platform's `publishRule`; the
distribution's package sets it from the site value `broker.publishRule`. The
broker sends a message only when its own rule and yours both allow it, so
yours can narrow what leaves the cluster and can never widen it. It is a CEL
expression that evaluates to a bool, over the same three variables:

| Variable | Type | Meaning |
|---|---|---|
| `subject` | string | Which message it is: `holos.console.broker.placement`, `holos.console.delegation.answer`, `holos.console.broker.claimpolicy`, `holos.console.broker.capabilities`, `holos.console.broker.gitprojects` or `holos.console.broker.objects`. |
| `message` | the message | Its fields have their protobuf names, such as `message.placement`. A field the message's type does not have is an error, which denies the message, so test `subject` first. |
| `fields` | list of strings | The paths of the fields the message sets, such as `object.kind`. |

This one keeps the addresses of the people who have no account yet out of the
reports. The broker then sends no `READY` report while someone waits:

```
!("pending_members" in fields)
```

An empty rule adds nothing. Try a rule on a sample of each message before you
set it:

```bash
docker run --rm ghcr.io/holos-run/holos-broker@sha256:<digest> \
  check-rule 'subject != "holos.console.broker.claimpolicy"'
```

It prints each message and whether the broker would send it, and exits 0 if
it would send all, 1 if it would not send one and 2 if the rule is not valid.
It connects to nothing.

**What a denied message costs you.** The broker acts on claims, releases and
owner changes all the same, and does not send the message again. The console
does not learn what it says:

- without placement reports, a claim or a release stays waiting in the
  console, though the cluster did it;
- without answers, a refused owner change shows no reason;
- without the claim policy, the cluster's page shows none, and the console
  signs no editors or viewers for the cluster, nor what the owners enabled;
- without the capabilities, the console keeps the last set it has, and after
  two hours says that the cluster is silent. It takes a set only when it is
  whole, so when your rule denies one capability the broker sends none;
- without the projects claimed in git, the console keeps the last report it
  has. To take them out of the console, withhold them instead: see
  [The projects claimed in git](#the-projects-claimed-in-git).

To see the allowlist work:

- the broker logs one line for each message it sends, with its subject, its
  ID and its size, and one for each it denies, with the reason;
- `deniedMessages` of `status.json` counts the messages denied since the
  broker started;
- the condition `Publishing` is `False` from the first denied message on, and
  while the rule is not valid. Such a rule denies every message.

What the allowlist does not cover:

- Choria's own messages. Choria sends the site's facts, among them the UID of
  `kube-system`, the broker's version and namespace, and the ID and state of
  an emergency update, and its own events, without passing through the
  broker's loop.
- What the hub would take. The site's account on the hub may submit on any
  subject, so the allowlist is a statement about the broker's code, not a
  limit the hub enforces.
- A message the broker spooled before an upgrade or a change of the rule,
  while the uplink was down. It still goes out.
- Where the pod may connect, which is the job of the
  [network policy](#network).

## Claims, owners and reports

The broker verifies every record before it acts on it, and before it calls
the authenticator: the signature against the console's keys, found by OIDC
discovery from the issuer, the issuer, the audience, which is the cluster's
identifier, the expiry, the purpose, and that the record is for the project
of its key. A record that does not verify is dropped, and answered with an
`Answer` whose reason names the check that failed. The authenticator's
Backend and admission verify it again.

**A claim** at `holos.console.placements.{project}` carries the claim
record and the first-write record of the project's `ProjectRoot`, with the
root as its instance. The broker checks that the claim is for this
cluster's placement, and that the first write is the claim's: the same
issuer, audience, project, placement and person, a `ProjectRoot` named for
the project, with the person as its first owner. The signature covers only
the instance's kind and name, so the broker presents a root it makes from
the signed claims, with the person as its one owner, and not the rest of
the instance. It
then compares the claim's `placement_generation` with the one it holds: a
higher one is a new claim, the same one is the claim read again, and a
lower one is answered `COUNTER_STALE`.

A new claim is checked against the cluster's `ClaimPolicy`, `default` in
the broker's namespace: the person's email address or its domain must be
listed, and the person and the cluster must hold fewer live claims than the
caps. A claim outside it is reported `REFUSED`, with the reason of the rule,
`POLICY_DOMAIN`, `POLICY_ADDRESS`, `POLICY_CAP_PER_PERSON` or
`POLICY_CAP_PER_CLUSTER`. The broker's log names the rule with its values. A cluster with no
`ClaimPolicy` allows nobody. The broker does not hold a refusal by the
policy: it checks the claim again each time the console signs it again, so
the claim passes once the policy allows it.

The broker then creates the root as the person: it presents the
first-write record to the authenticator's first-write Backend, which
creates it impersonating the person. The write is a create, never an apply.
A root of the name that exists for the same first owner counts as created;
one for another is reported `REFUSED`, `NAME_RESERVED`. Where the cluster
has no constrained impersonation, the broker creates the root as itself,
and records the person in its annotation `console.holos.run/created-for`.

The broker keeps the counter, the purpose, the person and any refusal of
each placement in the ConfigMap `holos-broker-placements`, under
`placements.json`, and not on the root alone.

**An owner change** at `holos.console.owners.{project}` is applied only to
the root of a claim the broker acted on, never to a root of the name it
refused or did not make. It carries the full lists of the project's owners,
editors and viewers, with one counter for all three. It is applied by the
broker as itself: it sets `spec.owners`, `spec.editors`, `spec.viewers` and
`spec.ownersRevision` to the change's lists and counter, with the root's
first owner kept first while it is listed. An empty list removes its field. A
change of a lower counter than the root holds is answered `COUNTER_STALE`, so
a replayed older list never brings a removed person back. A change that lists
editors or viewers is refused, `ADMISSION_REFUSED`, on a cluster whose root
definition has no such fields: update the distribution first. A change of a project with no root waits for
the console to sign it again.

An owner change also carries the project's name and description, and the
console raises the same counter when either changes. The broker sets them as
`spec.displayName` and `spec.description`, and the root definition writes them
to the project's namespace, as the annotations `holos.run/display-name` and
`holos.run/description`. They never hold back who may use the project: where
the cluster refuses them, such as with a root definition that has no such
fields, the broker applies the lists without them, says so in its log, and
tries them again each time the console signs the change again.

**What the owners enabled.** An owner of a project enables a capability in the
console, or turns it off again, and the console raises the same counter. The
change carries the whole list for this cluster, so a capability that is gone
from it is off. The broker sets it as `spec.enabledCapabilities`, and the root
definition writes it to the project's namespace, as the annotation
`holos.run/enabled-capabilities`, with a comma between two. The Holos API and
the admission rules read it there. The list never makes a capability available
to a project: only your platform team does that. It holds back nobody's access
either, as with the name. The answer to an owner change has the list that the
root holds, so the console shows a choice as made only once it is there.

**The hosts the owners approved.** An owner of a project approves a host
outside the cluster for one app or agent, or takes the approval back. The change
carries the whole list for this cluster, and who approved each. The broker
compares it with [what your platform team denies](#the-hosts-that-no-owner-can-approve)
and sets the rest as `spec.approvedHosts`, which the root definition writes to
the project's namespace, as the annotation `holos.run/approved-hosts`: each as
`{kind}/{name}/{host}`, such as `EgressPolicy/payments/api.example.com`, with a
comma between two. The platform's admission rule of outside hosts reads it
there, and still refuses a host that you deny. The cluster keeps the approvals
when the console cannot be reached.

The answer to an owner change has the approvals that the root holds, and each
other one with a reason: `DENIED`, `MODEL_PROVIDER`, `IN_CLUSTER` for a name in
the cluster, `KIND` for a kind that takes no approval, and `NOT_TAKEN` when the
cluster refused the list or the broker cannot read what you deny. An approval
that is refused holds nothing else back.

The log has a line for each approval that is applied, refused or taken back, with
the fields `event.name`, `holos.project`, `client.service.name` and
`client.service.kind` of the app, `server.address`, the host, and
`holos.approver`, the ID of the owner in the console, never their email. The
line of one that is taken back does not say who did it, since the change does
not.

**The limits the owners raised.** An owner of a project raises a limit of it on
this cluster, such as its memory, or lowers one they raised. The change carries
the whole list, and who raised each. The broker compares it with
[the maximums that your platform team sets](#the-limits-of-a-project), which
always win, and sets the rest as `spec.limits`, a map from the figure to a whole
number: millicores for `requests.cpu`, MiB for memory and storage, and a count
for the others. The root definition sets them on the ResourceQuota of the
project's namespace. A limit that is gone from the list goes back to your
default.

A raise above the maximum changes nothing: the project keeps the limit it had.
The answer has the limits that the root holds, and each raise that it does not
hold as asked, with a reason: `ABOVE_MAXIMUM`, with the maximum,
`NO_SUCH_FIGURE`, and `NOT_TAKEN` when the cluster refused the limits or the
broker cannot read the maximums. Such a raise holds nothing else back.

The log has a line for each limit that is raised, lowered or refused, with the
fields `event.name`, `holos.project`, `holos.limit.figure`, `holos.limit.from`,
`holos.limit.to`, and `holos.approver`, the ID in the console of the owner who
raised it, never their email. The line of a limit that goes back to the default
does not say who did it, since the change does not.

**The shares of the model budget.** Your platform team sets in git what a project
may spend on models in a day. An owner of the project splits that among its apps and
agents: each share names the kind and the name of one, and an amount in US dollars
for a day. The change carries the whole list for this cluster, and who set each. The
broker sets them as `spec.modelShares`, which the root definition writes to the
project's namespace, as the annotation `holos.run/model-shares`: each as
`{kind}/{name}/{amount}`, such as `Agent/answers/2.50`, sorted by the app and with a
comma between two. The controller that writes the budgets of the model gateway reads
it there.

A share is a limit and not a reserve. The project's budget holds over all of them, so
the broker does not compare the two: a share above the budget changes nothing, and the
shares may add up to more. One for an app that does not exist waits for it.

The answer has the shares that the root holds, and each other one with a reason:
`KIND` for a kind whose names the model gateway does not know, and `NOT_TAKEN` when
the cluster refused the shares. Such a share holds nothing else back. The kinds are in
`HOLOS_BROKER_MODEL_SHARE_KINDS`, which the distribution's package sets. While it is
empty the broker takes no share, and leaves those that the root holds as they are.

The log has a line for each share that is set, refused or taken back, with the fields
`event.name`, `holos.project`, `client.service.name` and `client.service.kind` of the
app, `holos.model_share.from`, `holos.model_share.to`, and `holos.approver`, the ID in
the console of the owner who set it, never their email. The line of one that is taken
back does not say who did it, since the change does not.

**The paths the owners opened.** A program, such as a webhook or a scheduled job, cannot
sign in at the URL of an app. The app names a path for it, and the way that the program
proves who it is, and an owner of the project approves that. The change carries the
whole list for this cluster, and who approved each. The broker compares it with
[what your platform team denies](#the-paths-that-no-owner-can-open) and sets the rest as
`spec.approvedPaths`, which the root definition writes to the project's namespace, as
the annotation `holos.run/approved-paths`, with a comma between two. An entry is the
app, the path and the way, and then what the way needs:

```
Workload/web/hooks/github github hook/secret
Workload/web/jobs/nightly cluster-token
Workload/web/ci token https://ci.example.com repo:example/app:*
```

The controller that runs the app opens a path only while all of it is the same as an
entry, so a change of any part needs a new approval.

The answer has the approvals that the root holds, and each other one with a reason:
`DENIED`, `ISSUER` for an issuer that you do not list, `KIND` for a kind that opens no
path, and `NOT_TAKEN` when the cluster refused the list or the broker cannot read what
you deny. Such an approval holds nothing else back. The log has a line for each approval
that is applied, refused or taken back, with the fields `event.name`, `holos.project`,
`client.service.name` and `client.service.kind` of the app, `url.path`,
`holos.path_approval`, the whole entry, and `holos.approver`, the ID of the owner in the
console, never their email. The line of one that is taken back does not say who did it,
since the change does not.

**The callers the owners let in.** A project is closed to every other one. An owner lets in
one app of another project at one service, or a block of addresses at the project's
names, which closes the names to every other address. The change carries the whole list
for this cluster, and who approved each. The broker sets it as `spec.approvedAccess`,
which the root definition writes to the project's namespace, as the annotation
`holos.run/approved-access`, with a comma between two. An entry is the calling project,
its ServiceAccount and the service, when the owner approved it in seconds since the epoch,
the methods, or `*` for each one, and the paths, where there are any:

```
Addresses/203.0.113.0/24
App/billing/invoices/web 1767323045 GET /api/orders /api/orders/*
```

The broker judges none of them. A controller on the cluster does, which reads what your
platform team denies in git and turns each approval that holds into an
`AuthorizationPolicy` of the mesh. It writes what came of each to the annotation
`holos.run/access-state` of the same namespace: the approvals that hold, and why each other
one lets nobody in. The time is there for a project that took the name of the calling one
after the approval: it is somebody else, so the controller does not let it in.

The answer says the same, with a reason for each approval that lets nobody in: `DENIED` by
your platform team, `CALLER_GONE`, `SIGN_IN` for a service behind the platform's sign-in,
`NO_SERVICE`, `TOO_WIDE`, and `NOT_TAKEN` when the cluster refused the list or the
controller has said nothing yet. After a change of the list the broker waits up to 15
seconds for the controller. The console signs the record again every few minutes, and so
it learns of a change that comes later. The log has a line for each approval that holds,
lets nobody in or is taken back, with the fields `event.name`, `holos.project`, the
project and the ServiceAccount that may call as `client.service.namespace` and
`client.service.name`, `destination.service.name`, `holos.access_approval`, the whole
entry, and `holos.approver`, the ID of the owner in the console, never their email.

**What is stopped.** An owner of a project, or your platform team, stops one
agent, one workload or everything in the project from the console. The change
carries each stop with the kind and the name of what it stops, who made it, when,
why, and whether an owner or the platform team did. The kind `Project` with the
project's ID stops everything. A stop names an app and not one object, so it holds
when the app is deleted and made again.

The broker takes the stops before the rest of the change and in a write of their
own, so nothing else of the change holds one back. The counter of the change goes
with them, as `spec.stopsRevision`, so an older record brings no stop back and lifts
none, also when the cluster refused the rest of the newer one. The broker sets them
as `spec.stops`, which the root definition writes to the project's namespace, as the annotation
`holos.run/stops`. The controllers that run apps and agents read it there, with the
package `github.com/holos-run/api/stops`, and pause what is stopped. The cluster
keeps the stops when the console cannot be reached.

The lists of a change are not whole. A stop that the root holds stays until a
change lifts it by name, so a record that leaves one out starts nothing. An owner
and the platform team can each stop the same app, and it runs again once neither
stop is left. The broker refuses an owner's lift of a stop of the platform team,
as the console does.

The answer has every stop that the root holds, with no email, and each stop or
lift that the broker did not take, with a reason: `PLATFORM_TEAM`, `KIND` for a
kind that nothing on the cluster obeys a stop of, `LIST_FULL` when the project has
50 stops of apps by that authority, `NOT_AN_OWNER`, and `NOT_TAKEN` when the
cluster refused them or the broker cannot read the ones it holds. A stop of
everything always fits.

The kinds that something obeys are in `HOLOS_BROKER_STOP_KINDS`, which the
distribution's package sets. While it is empty the broker takes no stop, and still
lifts one.

The log has a line for each stop that is made, lifted or refused, with the fields
`event.name`, `holos.project`, `client.service.name` and `client.service.kind` of
the app, `holos.stop.by`, `owner` or `platform-team`, `holos.stop.source`,
`console`, `holos.stop.time`, `holos.stop.reason` of a stop, and `holos.approver`,
the ID in the console of the person, never their email.

Your platform team also keeps a list of stops in git, which Argo CD syncs to a
ConfigMap, and what is on either list is stopped. Nothing that the console signs
lifts a stop in git, and the broker writes nothing to that list. It reads the file
`HOLOS_BROKER_STOPS_FILE` to write the same lines to its log, with the
`holos.stop.source` `git`: `stop.held` for each at its start, and `stop.made` and
`stop.lifted` within about two minutes of a change. They name no person, whom git
has.

**A project claimed in git** has no root and no claim. Of an owner change of
one, the broker takes the stops, the enabled capabilities, the approved hosts,
paths and callers and the model shares alone, and leaves its people, its name and its limits to git. It writes the lists to the same
annotations of the project's namespace, and the counter to `console.holos.run/enabled-capabilities-revision`
beside it. It takes a new choice only from a person whom the file of
[the projects claimed in git](#the-projects-claimed-in-git) names as an owner,
and answers `NOT_AN_OWNER` for any other, whatever the console signed. A choice
stays when the person who made it is an owner no more. The stops have a counter of
their own, `console.holos.run/stops-revision`. An owner's stop and an owner's lift
need a person whom git names as an owner too. One of the platform team needs the
console's word alone, since git does not say who the platform team is, and the
broker takes it from a change whose other choices it refuses. The broker does nothing
for a project that the file does not name, or while you withhold the projects.

**Reports.** The broker watches the roots and reports each placement it
holds whenever its root's state changes, and again at each start:
`PENDING_BROKER`, `ROOT_NOT_READY`, while KRO makes what the root holds, or
cannot, such as for a namespace of the root's name that another made, whose
reason from KRO is in the broker's log; and `READY` once KRO
reports the root `ACTIVE` and `Ready`. A `READY` report lists in
`pending_members` the owners, editors and viewers with no account in the
platform's Keycloak yet, which the broker reads from the root's
`status.pendingMembers`, and the broker reports again when the list changes.
They do not hold the project back. It reports the `ClaimPolicy` on
`holos.console.broker.claimpolicy` at its start and whenever it changes, with
the project roles it gives people beside owner, `project_details` and
`project_capabilities`, since the console signs a name and description, and what
the owners enabled, only for a broker that takes them. `host_approvals` says the
same of the hosts that owners approve, and is false where the broker has no file
of the hosts that you deny, and `project_limits` of the limits that they raise,
where it has no file of the maximums. `stoppable_kinds` names the kinds of which it
takes a stop, and is empty where nothing on the cluster obeys one. `model_share_kinds`
names those of which it takes a share of the model budget, and is empty where the
cluster counts no budget. `path_approvals` is false where the broker has no file of the
paths that you deny, and `access_approvals` where no controller lets callers in.

## What the cluster offers

The platform team registers what the cluster offers its projects as
`Capability` objects of the Holos API, in git. The broker reads them in the
namespace of the Holos API, and in no other, and reports them to the console,
so that people and their Claude can find them.

**A set.** The broker sends all of them as one set, a `CapabilityReport` for
each capability on `holos.console.broker.capabilities`: at its start, on a change, and once an hour. A change goes out within seconds, or
30 seconds after the last set. While changes follow each other without a
quiet minute, the broker waits longer each time, to at most five minutes. The set also changes when the broker starts or stops to manage a
project that a capability names. The console takes a set once every message
of it arrived. A set has at most 200 capabilities, the first ones by name.

**Its number.** Each set has a number, which is the time in seconds since the
epoch, or one more than the last number where that is higher. The broker keeps
the last one on its volume, in `catalog.json`. The console orders the sets by
it.

**The projects.** For a `Limited` capability the broker reports which projects
that the console knows it is available to, and for one that is off by default,
which the platform team enabled it for. These are the entries of the object's
lists whose claim the broker acted on and that are not released, and the ones
that it reports as claimed in git. Of the others it reports the number.

**The lists and the forms.** A `Capability` can say how the console shows what
a project made with it, in `spec.lists`, and how a person makes or changes such
an object, in `spec.forms`. The broker reports both as they are in git: labels,
help texts, and the names of kinds and fields. What the lists show
is [a report of its own](#what-the-projects-made). It leaves out one that breaks a rule of the
contract, and says so in its log. When the lists and the forms of a capability
are more than 64 KiB together, it reports neither, and its condition
`CapabilitiesReported` names the capability.

**No catalog.** A cluster that does not serve the kind does not run the Holos
API. The broker reports that, looks again each minute, and does its other work.

**The connector.** Each message names the cluster's own connector, the MCP
endpoint of the Holos API, from `HOLOS_BROKER_CONNECTOR_URL`. The console keeps
the first address, and a Cluster Admin confirms another one.

The broker sends no set while the uplink is down, and sends one within about a
minute of its return, so old sets do not wait in line before the reports of
claims. In the broker's spool a set waits for at most two hours, apart from the
reports of claims and at a lower priority.

The broker needs get, list and watch on `capabilities.api.holos.run` in the
namespace of the Holos API. The distribution's package grants them.
`holos-broker.yaml` does not, since that namespace may not exist.

## The hosts that no owner can approve

The broker takes an owner's approval of a host only where it can tell which
hosts your platform team denies. It reads them from the file
`HOLOS_BROKER_HOST_LISTS_FILE`, which the distribution's package renders from
the lists in git and mounts in the pod. The file is JSON:

```json
{
  "kinds": ["EgressPolicy", "Pod", "Workload"],
  "inCluster": "^(.*[.]svc|.*[.]cluster[.]local)$",
  "modelProviders": "^(api[.]models[.]example)$",
  "denied": "^([-*a-z0-9_.]*[.]files[.]example[.]net)$",
  "projects": {"shop": "^(packages[.]example[.]com)$"}
}
```

`kinds` are the kinds of object that an owner can approve a host for. Each other
field is a regular expression of a whole name, `^(...)$`, the same text as in
the admission rule. `^()$` matches none. `projects` adds to `denied` for one
project. The broker takes no new approval while it cannot read the file, or while
a field is missing, and keeps the ones that are open.

It reads the file again for each owner change, and the console signs each change
again every few minutes. So once you deny a host in git, the broker takes the
approval of it from the project within minutes, and says so to the console. The
admission rule refuses the host as soon as the rule itself is on the cluster.

## The paths that no owner can open

The broker takes an owner's approval of a path only where it can tell which paths your
platform team denies. It reads them from the file `HOLOS_BROKER_PATH_LISTS_FILE`, which
the distribution's package renders from the lists in git and mounts in the pod. The file
is JSON, and the controller that serves the paths reads the same lists:

```json
{
  "kinds": ["Workload"],
  "issuers": [{"url": "https://ci.example.com"}],
  "deny": [{"path": "/admin/*"}, {"project": "shop", "way": "standard-webhooks"}]
}
```

`kinds` are the kinds of app that an owner can open a path of, and `issuers` those whose
tokens a path can take. An entry of `deny` has a `project`, the `name` of an app, a
`path` and a `way`. One that it does not have stands for any, and a path that ends in `*`
is the start of one. As with the hosts, the broker reads the file again for each owner
change, takes no new approval while it cannot read it, and takes the approval of a path
that you deny from the project within minutes. The controller closes the path as soon as
it has the list.

## The limits of a project

The platform puts a ResourceQuota in the namespace of each project. An owner of a
project of the console raises its figures up to a maximum, and your platform team
sets the default and the maximum in git. The broker reads both from the file
`HOLOS_BROKER_LIMITS_FILE`, which the distribution's package renders and mounts
in the pod. The file is JSON:

```json
{
  "quota": "platform-quota",
  "figures": {
    "limits.memory": {"default": "8Gi", "maximum": "16Gi", "restore": "2Gi"},
    "pods": {"default": "20", "maximum": "50", "restore": "2"}
  }
}
```

`quota` is the name of the ResourceQuota, and each figure has its name there. An
amount is a whole number, with `m` or no unit for `requests.cpu`, `Mi` or `Gi`
for memory and storage, and no unit for a count. `restore` is optional: the room
that the platform adds to the quota for the restore of a database. The broker
takes it off the limits that it reports. The broker takes no higher limit while
it cannot read the file, or while a field is missing, and keeps the ones that
projects have.

It reads the file again for each owner change, and the console signs each change
again every few minutes. So once you lower a maximum in git, the broker lowers
the projects above it within minutes, and says so to the console. The root
definition holds each limit to the maximum too, as soon as it is on the cluster.
Kubernetes stops nothing that runs when a quota gets lower: the project starts
nothing new until it is below the limit.

## The model budget of a project

Your platform team sets in git what each project may spend on models in a day. The
broker reads it from the file `HOLOS_BROKER_MODEL_BUDGETS_FILE`, which the
distribution's package renders and mounts in the pod, and reports it to the console,
where the owners of the project split it. The broker enforces no budget: the
cluster's model gateway does. The file is JSON:

```json
{
  "dashboard": "https://perses.example.com/projects/{project}/dashboards/project",
  "projects": {"checkout": 10, "ledger": 2.5}
}
```

An amount is in US dollars, from 0.01 to 40000. A project that is not in `projects`
may use no model, and the console says so. `dashboard` is optional: the page with
what a project spent, with `{project}` for its ID. The console links to it and never
has the numbers. The broker reads the file each minute. While it cannot read it, it
reports the last budgets that it read.

## The projects claimed in git

A platform team claims projects in git too, beside the ones people claim in
the console. The broker reports those of its cluster, so that the console can
show them to the organization, and know their owners by email.

**The file.** The broker reads them from the file
`HOLOS_BROKER_GIT_PROJECTS_FILE`, which the distribution's package renders from
the claims in git and mounts in the pod. It reads none of the cluster's objects
for this, so it needs no right, and reports nothing that somebody made on the
cluster by hand. The file is JSON:

```json
{"projects": [{
  "id": "tax-assistant",
  "displayName": "Tax assistant",
  "description": "Answers questions about taxes.",
  "owners": ["ann@example.com"],
  "editors": [],
  "viewers": ["eve@example.com"]
}]}
```

Everything but `id` is optional. An empty `projects` says that git claims none.

**Withholding them.** `{"withheld": true}` in the file has the broker report
that the platform team withholds the projects, and no more. The console then
drops the ones it had.

**The report.** The broker sends all of them as one `GitProjectsReport` on
`holos.console.broker.gitprojects`: at its start, within about two minutes of a
change of the file, and once an hour. It has a number, made as that of a set of
capabilities and kept in `git-projects.json`. A report has at most 2000
projects and 512 KiB. The broker sends no part of a larger one, and none while
the uplink is down, and `GitProjectsReported` says so.

## What the projects made

A capability's `spec.lists` says how the console shows what a project made with
it. The broker reports those objects, so that the members of a project see them
in the console. No one else does: not an owner of the organization who is no
member, and not Holos.

**What leaves the cluster.** Of each object of a listed kind in a project's
namespace: its name, and the fields that a column of the list or a form that
changes the kind names. For static sites that is the address, who published it
and when, and the email addresses it is shared with. Of a field that only a
column of the format `Count` names, the number of its entries leaves, and no
entry. The broker drops everything else as it reads an object, before it keeps
it. A field that holds an object is not reported.

With each object goes what the console needs to offer its deletion:

- Its UID, so that a deletion is of the object that the person saw.
- Whether the cluster deletes it now.
- What makes it again when it is deleted by itself. That is its controller by the
  owner reference, the KRO instance that its labels name, or the Argo CD
  Application that its tracking annotation names. Of an Application the report has
  the name and the URL of the Git repository, without a user, a password or a
  query. It needs get on `applications.argoproj.io` for it. Without the right the
  report has the name alone. Argo CD's own Applications are in the namespace
  `HOLOS_BROKER_ARGOCD_NAMESPACE`, or `argocd`.

The report also says whether the project is production, from the label
`holos.run/production` of its namespace, which the broker reads each minute.

**The limits of the project** are in the report too, where the broker has
[their file](#the-limits-of-a-project): for each figure what the project uses,
the limit, your default and the maximum, of a project claimed in git as well. A
change of what a project uses alone waits a minute after its last report. The
broker reads the ResourceQuotas of the name in the file, and no other. It needs
get, list and watch on ResourceQuotas for it, which `holos-broker.yaml` does not
grant and the distribution's package does.

**The model budget of the project** is in the report too, where the broker has
[its file](#the-model-budget-of-a-project): what the project may spend in a day and
the address of its dashboard, and never what it spent.

**The projects** are the ones the broker manages, until their release, and the
ones that it reports as claimed in git. A platform team that withholds those
withholds what they made too.

**A report.** The broker sends one `ProjectObjectsReport` for each project on
`holos.console.broker.objects`, with all of the project's lists: at its start,
within seconds of a change, and once an hour. A project that changes without end
gets ten reports at once, and then one each 30 seconds. All reports together
are at most 128 KiB each second, after a first 512 KiB. The broker sends none
while the uplink is down.

**Its limits.** A list has at most 500 objects, a report 256 KiB, a text 1024
characters and a field 200 entries. The broker leaves out the objects that were
made first, and reports how many there are.

**Its number** is made as that of a set of capabilities, for each project. The
broker keeps the highest in `project-objects.json`.

**The rights.** The broker needs get, list and watch on each kind that a list
names. `holos-broker.yaml` grants none. In the distribution the package of the
capability brings a ClusterRole for its own kinds, which the broker's role takes
in by its label. Without the right the broker reports the kind as not readable,
says so in `ProjectObjectsReported`, and tries again each minute. A kind whose
objects are in no namespace is not readable either.

## What the projects made, in numbers

The platform team and the product teams want to know who relies on what. The
broker counts, for each project, the objects of each kind that a capability
offers, its `spec.resources`. It knows nothing else of the kind, so a count is the
same for every capability, but for one: of Istio's `AuthorizationPolicy` it leaves out those
that the platform wrote in the project.

**A count.** The broker counts each minute, in the namespaces of the projects. It
keeps the highest number of each day in UTC, by its own clock. An object that is
there for less than a minute may not be in it.

**What leaves the cluster**: the ID of the project, the capability, the kind and
the number. No name and no field of an object does. The broker asks the API
server for the metadata of the objects alone, and keeps none of it.

**The projects** are the ones the broker manages, a released one until its
namespace is deleted, and the ones that it reports as claimed in git. A platform
team that withholds those withholds their counts too, also those of the days
before.

**A report.** The broker sends one `CapabilityUsageReport` for each day on
`holos.console.broker.usage`, or more when the day takes more than 256 KiB: at
its start and once an hour, for that day and the six days before it. So a gap
of less than a week is made good. The broker keeps the days in `usage.json` on its
volume, so a restart does not lose the highest number. It sends none while the
uplink is down, and counts on. All of them together are held to the pace of
[what the projects made](#what-the-projects-made). After a failure it tries again
in five minutes.

**Not counted is not zero.** Only numbers above zero are sent. For a project that
is in the report, a kind that was counted and has no number is a zero. A kind
that the broker cannot list is reported as not counted, and `UsageReported` names
it. A day has at most 500 kinds, and `UsageReported` names the ones past that.

**The rights.** The broker needs list on each kind that a capability offers.
`holos-broker.yaml` grants none. In the distribution a ClusterRole
grants the kinds of the platform's capabilities, and the broker takes it in by
its label. Kubernetes has no right for the metadata alone, so this right
reaches the whole objects, such as the email addresses that a static site is
shared with. The broker does not ask for them here.

## Adopting a namespace made by hand

A person may have made a namespace of the project's name before the cluster
had a broker. When an owner confirms in the console that the placement is
handed to the broker, the console marks the claim's record as an adoption,
in the claim `holos_adopt`. A plain claim never takes over a namespace.

For such a claim, after the claim policy and before the root, the broker
reads the namespace of the project's name. When none exists, or a root made
it, there is nothing to adopt, and the claim goes on as any other. Otherwise
it adopts the namespace only when all of these hold:

1. The namespace is not being deleted, carries no `argocd.argoproj.io/tracking-id`
   annotation, and is owned by no KRO instance; and admission admits the
   broker's label, which the distribution refuses on a reserved name and on
   what the platform keeps. The broker asks admission with a dry run.
   Otherwise it reports `REFUSED`, `NAMESPACE_NOT_ADOPTABLE`. What admission
   says is in the broker's log.
2. The namespace holds the marker: the ConfigMap `holos-project-adoption`
   whose key `placement` is `projects/{project}/placements/{cluster}`. Only a
   person who may write in the namespace can make it. Otherwise it reports
   `REFUSED`, `ADOPTION_PROOF_MISSING`. The console shows the one `kubectl`
   command that makes it, and so does the broker's log. The owner runs it and
   confirms again.

A refusal changes nothing on the cluster, and the broker does not hold it.

The broker then sets the label `console.holos.run/adopt`, with the
namespace's name, and creates the root as for any claim. The distribution's
guards let KRO take over a namespace, and what is in it, only while it
carries the label. When the cluster refuses the root, the broker takes the
label off again.

A project agent a person installed stays as it is until a release. From then on the namespace is a
root's like any other, and a release deletes it, with everything in it,
after the hold.

The broker needs, on the cluster, get and patch on Namespaces, and get on
the ConfigMap `holos-project-adoption` by its name. The distribution's
package grants them.

## Releases and the hold

Releasing a project locks people out at once and deletes nothing in a
hurry. On a release record with a counter higher than the one it holds,
the broker acts only on a root it made for a claim it acted on:

1. It stamps the root, as itself, with `spec.releasedAt`,
   `spec.releasedBy` and `spec.deleteAt`: the release time, the person who
   released, and the release time plus the claim policy's `hold`, at least
   one hour. The distribution's root definition reads `releasedAt` and
   renders nobody's access any more.
2. It cuts access itself, and does not wait for KRO, which removes a child
   only in a prune pass that runs when every apply of the root succeeds. It
   deletes the RoleBindings that give people access in the namespace,
   `{project}-owners`, `{project}-editors`, `{project}-owners-holos-api`,
   `{project}-editors-holos-api` and `{project}-viewers-holos-api`, the writes impersonator's identity grant, the ClusterRole
   `project-root-{project}-writes-identity`, and the
   `HolosAgent` of a project that still has one, whose workload KRO then
   deletes. Workloads keep running.
3. It waits until KRO marked the namespace `console.holos.run/released=true`,
   from the root's `releasedAt`. The distribution's admission policy then
   refuses every write of a person there, so nobody grants themselves
   access again. Then it lists the namespace's RoleBindings and deletes the
   ones people made by hand, before or after the claim: each one with a
   subject that is not a ServiceAccount of the namespace itself, except the
   platform's own two. This stops reads too. The broker logs the name, the
   role and the subjects of each one it deletes.
4. Only then it reports `RELEASED`, with the delete time as `purge_time`.
5. When the delete time passes, it deletes the root as itself, and KRO
   deletes the namespace.
6. Once the namespace is gone, it deletes the Secret of the certificate of
   the project's static sites, `sites-project-{project}-tls`, in the namespace
   `HOLOS_BROKER_SITES_NAMESPACE`. KRO deleted the Certificate, and
   cert-manager keeps a deleted Certificate's Secret, which holds the private
   key. Then the broker reports `DELETED`, with the time it saw the namespace
   gone as `purge_time`. If it cannot delete the Secret, it logs why, does not
   report `DELETED`, and tries again.

Every 30 seconds the broker takes these steps again for each project it
released, so an access object made again meanwhile is deleted again. If the
namespace is not marked within 5 seconds, the release fails and the broker
tries it again; the console shows it as releasing until then. A namespace
of the project's name that is not the root's is never touched.

A claim of the same project before the delete time clears the stamp from
the root and makes no new root: KRO renders everyone's access again. The RoleBindings people made by hand do not come back: an owner makes
them again. A claim after `DELETED` is a new claim, which makes a new root.

A release of a project whose claim the broker refused, or of which it holds
no claim, touches no root: the broker reports `DELETED` at once. A record
missing from the bucket is never a release.

After it deleted a root, the broker keeps the placement's counter as a
tombstone for a day, so a claim signed before the release cannot make the
root again.

Not cut at release: the namespace's own ServiceAccounts, which its
workloads run as, and their RoleBindings. A person who holds a token of one
can still read what that ServiceAccount may until the token expires or the
namespace is deleted. A RoleBinding that names both such a ServiceAccount
and a person is deleted, so give a workload a RoleBinding of its own.

## Objects a person asks for

The console can ask the broker, as a person, to write one object in a
project's namespace: a `contract-write` delegation record at
`holos.console.delegations.{project}.{group}.{kind}.{name}`. The broker
writes it once it holds a live claim of the project and the root is ready,
so the namespace and the person's rights in it exist. It presents the
record to the authenticator's writes Backend, which applies the object
impersonating the person. Until the root is ready, the record waits and is
tried again.

This release writes no kind of object this way. It answers every such record
`REFUSED`, `OBJECT_MISMATCH`.

## The changes of forms

A capability can offer forms, which the console shows on a project's page. An
owner or an editor of the project fills one in, and the console signs a
`form-write` delegation record for that person and that one object. It writes the
record with the change, a `FormChangeRecord`, at
`holos.console.forms.{project}.{digest}`. The console signs a change once. The
broker tries a change that fails again until its record expires, after 10
minutes.

The broker checks for itself, and answers each refusal with its reason:

- The project is on the cluster: the broker holds a live claim of it with a
  ready root, or reports it as claimed in git.
- The person is an owner or an editor of the project here, in the role that the
  record's group gives them: on the `ProjectRoot`, or in the file of the projects
  claimed in git. A person who was removed is refused at once.
- The cluster's own `Capability` object has the form, and the form allows the
  change: its fields, the type of each value and its choices. The console can ask
  for nothing that the platform team did not offer in a form.

Then it makes the change as the person, and the audit log of the API server
names them. The broker has no right of its own to change these objects.

- **A static site.** `api.holos.run/staticsites` with an entry of `spec.viewers`:
  the broker calls `AddStaticSiteViewer` or `RemoveStaticSiteViewer` of the Holos
  API, with the person's record as the bearer token. Admission lets only the
  Holos API write its kinds, and its checks hold here too. A form of any other
  field or kind of `api.holos.run` is refused.
- **Any other kind.** The broker presents the record to the authenticator's
  Backend for forms, `HOLOS_BROKER_FORMS_BACKEND`. A form that makes an object
  creates it, with the annotation `console.holos.run/request-id`, and never
  replaces one. A form that changes an object sets the fields it names and leaves
  every other.

To share, a change names one person to add or to remove, and never the whole
list. The broker reads the object, changes the one entry, and writes it with the
version that it read, so two people who share at the same time both keep their
change.

### The deletion of an object

An owner or an editor of a project can delete an object that the project made,
also while the capability is off. The console signs an `object-delete` record for
that person and that one object, and writes it with an `ObjectDeletion` in the
same `FormChangeRecord`, at a key of its own. The broker checks the project and the
person as for a form, and then:

- Your platform team's package lets the broker delete the kind. The file
  `HOLOS_BROKER_DELETES_FILE` names the kinds, and the broker reports them to the
  console as `object_deletes`. Without the file it deletes nothing.
- The cluster's own `Capability` object lists the kind.
- Nothing makes the object again: no Argo CD Application and no other object holds
  it. The broker reads this from the object itself, not from its last report.

The person deletes the object by its name and its UID, through the Backend for
forms, or a static site through `DeleteStaticSite` of the Holos API. The broker
has no right of its own to delete one. An object that is gone counts as deleted,
and a newer one of its name stays. Finalizers and the data of the object can
take minutes more.

The file is JSON. `ownerOnly` says that the cluster lets an owner alone delete the
kind, so that the console offers it to no editor:

```json
{
  "kinds": [
    {"group": "capabilities.example.com", "resource": "databases"},
    {"group": "capabilities.example.com", "resource": "namespaces", "ownerOnly": true}
  ]
}
```

The broker takes changes of forms where both `HOLOS_BROKER_FORMS_BACKEND` and
`HOLOS_BROKER_HOLOS_API_URL` are set, and says so in the claim policy it reports
(`form_changes`). The console sends none to another broker.

## The project agent

A claim adds no agent to a project. Up to v0.18.0 the broker wrote a
`HolosAgent` for each claim and gave it a provisioning token. It does
neither now, also when an older console asks for one, and a claim after a
release brings none back. A project claimed earlier keeps the agent it has
until the project is released, which deletes the `HolosAgent`.

## The emergency update

If a serious flaw is found in the broker, Holos can move brokers to a fixed
image without waiting for each platform to merge a release. Holos reserves
this path for that one case. It is not a way to ship releases, and a
platform can opt out.

The console delivers the directive at `holos.console.broker.update`. It
names one image by digest, the broker versions it replaces, an expiry and a
reason, and an offline Holos release key signs it. The console holds no key
that can make one. The broker verifies the signature with the public key
compiled into it, and with no network call. The signature covers the image
digest, so nothing else about the image needs a check on the cluster.

The broker acts only when all of these hold:

1. The signature verifies.
2. The version the broker runs is on the directive's list. A directive read
   again from the bucket therefore cannot downgrade a newer broker.
3. The version git pins is on the list too. Otherwise git has the fix
   already, or is about to.
4. The directive has not expired.

It then sets the image of its own StatefulSet, and Kubernetes replaces its
pod. The new broker says so in its condition `ImagePinned`, in its log, in
an event on the StatefulSet, and to the console, which shows the update on
the cluster's page.

**How it gives way to git.** The distribution's package stamps what git pins
on the StatefulSet, in the annotations `console.holos.run/broker-version`
and `console.holos.run/broker-image`. Every 30 seconds the broker compares
them with the update in effect. Once git pins a version that is not on the
update's list, the broker sets its image to the pin. A second update keeps
the versions of the first on its list, so the broker never moves back to a
version either of them replaced. The expiry stops new uses only: a broker on
the image stays on it until git moves.

**How it fits Argo CD.** The broker sets an emergency image as the field
manager `holos-broker-emergency-update`, and uses that manager for nothing
else. The package's Application ignores fields that manager owns
(`ignoreDifferences` with `managedFieldsManagers`, and the sync option
`RespectIgnoreDifferences=true`). So Argo CD leaves the image alone while an
update is in effect, and sets it as always at any other time. The broker
moves back to git's pin as another field manager, which hands the field
back.

**If the emergency image does not start**, the broker cannot move itself
back. A platform engineer sets the image to the pin, which also takes the
field from the broker's manager, so Argo CD keeps it from then on. The
broker does not apply the same update again, though the directive still
stands in its bucket; it reports it as refused:

```bash
kubectl -n holos-broker set image statefulset/holos-broker "broker=$(kubectl -n holos-broker get statefulset holos-broker -o jsonpath='{.metadata.annotations.console\.holos\.run/broker-image}')"
```

**Opting out.** A broker with no right on its StatefulSet declines each
update, and reports it as declined. The distribution's site value
`broker.emergencyUpdate: false` renders the package without the right.

The broker needs get and patch on the StatefulSet `holos-broker` by its name,
and create on Events, in its own namespace.

`cmd/broker-update` signs a directive on the machine that holds the release
key, and verifies one. No release ships it. The console's runbook has the
procedure, with who may sign.

## Conditions

The broker writes its conditions to the ConfigMap `holos-broker-status`, as
`status.json`, as the project agent writes its own. They are `Enrolled`,
`UplinkConnected` and `IdentityValid`, with the agent's reasons, `Records`,
`ImagePinned`, `Publishing`, `CapabilitiesReported`, `GitProjectsReported`,
`ProjectObjectsReported` and `UsageReported`. `Records` is:

| Status | Reason | Meaning |
|---|---|---|
| `Unknown` | `Starting` | The broker has not read its bucket yet. |
| `Unknown` | `BucketUnavailable` | Machine Room has not copied the bucket down yet, or the watch of it ended. |
| `True` | `Handled` | The broker acted on every record. |
| `False` | `UnknownRecordKind` | A record is of a kind this release does not act on. The message names the kinds. |
| `False` | `HandlerFailed` | The broker could not act on a record, and tries again. |

`ImagePinned` is:

| Status | Reason | Meaning |
|---|---|---|
| `True` | `Pinned` | The broker runs the image git pins. |
| `True` | `EmergencyUpdateOff` | The platform opted out of the emergency update. |
| `True` | `EmergencyUpdateDeclined` | An update came, and the platform opted out. |
| `True` | `EmergencyUpdateRefused` | An update came that the broker did not accept. The message says why. |
| `False` | `EmergencyUpdateInEffect` | The broker runs an emergency update. The message names it, its image and its expiry. |
| `False` | `ImageNotPinned` | The StatefulSet runs an emergency image the broker holds no record of. |
| `Unknown` | `StatefulSetUnreadable` | The broker could not read its StatefulSet. It tries again. |

`Publishing` is:

| Status | Reason | Meaning |
|---|---|---|
| `True` | `Allowed` | The [allowlist](#what-the-broker-sends) denied no message since the broker started. |
| `False` | `PublishDenied` | It denied one, and the broker did not send it. The message says whether your `publishRule` did, or no rule of the release allows it. |
| `False` | `PublishRuleInvalid` | The `publishRule` is not a CEL expression that evaluates to a bool, so the broker sends nothing. The message has the error. |

`CapabilitiesReported` is:

| Status | Reason | Meaning |
|---|---|---|
| `Unknown` | `Starting` | The broker has not read the capabilities yet. It does so once it is enrolled. |
| `True` | `Reported` | The broker sent [what the cluster offers](#what-the-cluster-offers). The message has the number of capabilities. |
| `True` | `NoHolosAPI` | The cluster does not run the Holos API, and the broker reported that. |
| `False` | `CapabilitiesUnreadable` | The broker cannot read the capabilities, such as with no right to them. It tries again each minute. |
| `False` | `CapabilitiesNotSent` | The broker could not send the set, the allowlist denied a message of it, or the uplink is down. |

`GitProjectsReported` is:

| Status | Reason | Meaning |
|---|---|---|
| `Unknown` | `Starting` | The broker has not read the projects yet. It does so once it is enrolled. |
| `True` | `Reported` | The broker sent [the projects claimed in git](#the-projects-claimed-in-git). The message has their number. |
| `True` | `Withheld` | The platform team withholds them, and the broker reported that alone. |
| `True` | `NotGiven` | `HOLOS_BROKER_GIT_PROJECTS_FILE` is empty, so the broker reports none. |
| `False` | `GitProjectsUnreadable` | The broker cannot read the file, or it holds something else. It tries again each minute. |
| `False` | `GitProjectsNotSent` | The broker could not send the report, it is too large, the allowlist denied it, or the uplink is down. |

`ProjectObjectsReported` is:

| Status | Reason | Meaning |
|---|---|---|
| `Unknown` | `Starting` | The broker has not read the capabilities yet. |
| `Unknown` | `Waiting` | It has not sent the first report of each project yet. |
| `True` | `Reported` | The broker sent [what each project made](#what-the-projects-made). |
| `False` | `ObjectsUnreadable` | The broker cannot read a kind that a list names, and reported that. The message names the kinds. |
| `False` | `ObjectsNotSent` | The broker could not send a report, the allowlist denied it, or the uplink is down. |

`UsageReported` is:

| Status | Reason | Meaning |
|---|---|---|
| `Unknown` | `Starting` | The broker has not read the capabilities yet. |
| `True` | `Reported` | The broker sent [the counts](#what-the-projects-made-in-numbers) of the last days. |
| `False` | `KindsNotCounted` | The broker cannot count a kind that a capability offers. The message names the kinds. |
| `False` | `UsageNotKept` | The broker cannot write the counts to its volume, or cannot read its projects. |
| `False` | `UsageNotSent` | The broker could not send the counts, the allowlist denied them, or the uplink is down. |

`Enrolled` is `Unknown`, `ClusterIdentityUnknown`, while the broker cannot
read the namespace `kube-system`. Each message ends with its remedy, in the
words of the platform engineer who installed the broker.

## Configuration

| Variable | Meaning |
|---|---|
| `HOLOS_BROKER_CONFIG_DIR` | Machine Room's configuration directory. Default `/var/lib/holos-broker`. It must not hold white space, quotes, backslashes, `#` or `{{`. |
| `HOLOS_BROKER_NAMESPACE` | The broker's namespace, which holds its Secret and its status ConfigMap. Required. The manifest sets it from the downward API. |
| `HOLOS_BROKER_CLUSTER` | The identifier the console issued for the cluster, `organizations/<organization>/clusters/<cluster>`: the audience of the records. |
| `HOLOS_BROKER_CONSOLE_ISSUER` | The console's issuer URL, such as `https://console.holos.build`, which signs the records. |
| `HOLOS_BROKER_WRITES_BACKEND` | The base URL of the authenticator's Backend of delegated writes. |
| `HOLOS_BROKER_FIRST_WRITE_BACKEND` | The base URL of the authenticator's first-write Backend, which creates a project's root as the person. |
| `HOLOS_BROKER_FORMS_BACKEND` | The base URL of the authenticator's Backend for [the changes of forms](#the-changes-of-forms), https. Empty where the cluster takes none. It goes with `HOLOS_BROKER_HOLOS_API_URL`, and the broker does not start with one of the two. |
| `HOLOS_BROKER_HOLOS_API_URL` | The base URL of the Holos API, https, which shares a static site for a form. |
| `HOLOS_BROKER_RELEASE_KEY` | The public key the broker trusts to sign its emergency update, ed25519 in its PKIX form in base64, in place of the Holos release key compiled in. For a test key. |
| `HOLOS_BROKER_PUBLISH_RULE` | A CEL expression that narrows [what the broker sends](#what-the-broker-sends). Empty narrows nothing. |
| `HOLOS_BROKER_CONNECTOR_URL` | The address of the cluster's own connector, such as `https://holos-api.dev-east.example.com/mcp`: https, a DNS name in lower case, an optional port and an optional path. Empty is none. The broker does not start with an address in another form. |
| `HOLOS_BROKER_CONNECTOR_CLOUD_REACHABLE` | `true` where Claude's cloud can reach that address. Default `false`. |
| `HOLOS_BROKER_HOLOS_API_NAMESPACE` | The namespace of the Holos API, whose `Capability` objects the broker reports. Default `holos-api`. |
| `HOLOS_BROKER_GIT_PROJECTS_FILE` | The file of [the projects claimed in git](#the-projects-claimed-in-git), which the distribution's package mounts. Empty is none, and the broker then reports none. |
| `HOLOS_BROKER_HOST_LISTS_FILE` | The file of [the hosts that no owner can approve](#the-hosts-that-no-owner-can-approve), which the distribution's package mounts. Empty is none, and the broker then takes no approval of a host. |
| `HOLOS_BROKER_LIMITS_FILE` | The file of [the limits of a project](#the-limits-of-a-project), which the distribution's package mounts. Empty is none, and the broker then takes no raise of a limit and reports no limit. |
| `HOLOS_BROKER_MODEL_BUDGETS_FILE` | The file of [the model budget of each project](#the-model-budget-of-a-project), which the distribution's package mounts. Empty is none, and the broker then reports no budget. |
| `HOLOS_BROKER_STOP_KINDS` | The kinds of object whose controllers on the cluster obey [a stop](#claims-owners-and-reports), joined with commas, such as `Agent,Workload`. Empty is none, and the broker then takes no stop. It does not start with a kind in another form. |
| `HOLOS_BROKER_STOPS_FILE` | The file of the stops in git, which the distribution's package mounts. Empty is none, and the broker's log then has none of them. |
| `HOLOS_BROKER_MODEL_SHARE_KINDS` | The kinds of app and agent whose names the cluster's model gateway knows at a call, for [the shares of the model budget](#claims-owners-and-reports), joined with commas, such as `Agent,Workload`. Empty is none, and the broker then takes no share. It does not start with a kind in another form. |
| `HOLOS_BROKER_PATH_LISTS_FILE` | The file of [the paths that no owner can open](#the-paths-that-no-owner-can-open), which the distribution's package mounts. Empty is none, and the broker then takes no approval of a path. |
| `HOLOS_BROKER_ACCESS_APPROVALS` | `true` where a controller of the cluster acts on [the callers the owners let in](#claims-owners-and-reports). The broker takes no approval of one otherwise. |
| `HOLOS_BROKER_SITES_NAMESPACE` | The ingress gateway's namespace, where the broker deletes [the Secret of a deleted project's certificate](#releases-and-the-hold). It needs `delete` on Secrets there, which `holos-broker.yaml` does not grant and the distribution's package does, with an admission policy that holds it to those Secrets. Empty where the cluster has no static sites, and the broker then deletes none. |
| `HOLOS_BROKER_CONSTRAINED_IMPERSONATION` | `false` where the cluster's API server has no constrained impersonation, so the broker creates a root as itself. Default `true`. |
| `KUBECONFIG` | Read only outside a pod: the kubeconfig to reach the API with. In a pod the broker uses its ServiceAccount. |
| `SSL_CERT_DIR` | Set only with a CA: `/etc/ssl/certs:/etc/holos-broker/ca`, the system's certificates and the CA ConfigMap's. |

The broker acts on claims and owner changes only when
`HOLOS_BROKER_CLUSTER`, `HOLOS_BROKER_CONSOLE_ISSUER` and the two Backends are
set.

With no arguments, `holos-broker` runs the site. `holos-broker check-rule`
tries a `publishRule`. With other arguments, it passes them to Machine Room's
command line.

## Build and test

```bash
docker build --target holos-broker -t holos-broker .
go test -race ./cmd/holos-broker ./internal/broker
```

The tests of the claim and owner handlers run against a real
kube-apiserver and etcd when `KUBEBUILDER_ASSETS` names them, as CI sets it
with setup-envtest, and skip otherwise:

```bash
export KUBEBUILDER_ASSETS="$(go run sigs.k8s.io/controller-runtime/tools/setup-envtest@055e7827047772593bc0700b107ffdaa7b2ee8c7 use 1.37.0 -p path)"
go test -race ./internal/broker
```

They give the broker's account the rights the distribution renders, put a
fake Backend in front of the API server that records each request's verb,
path and record and then makes it as the person, and hold who creates and
changes a root with an admission policy, as the distribution does.

The smoke test builds `holos-broker`, starts it against a fake Kubernetes
API that first forbids reading `kube-system`, and checks that it says so,
reads the UID once it may, reports it, waits for its Secret in its own
words, and stops on SIGTERM. The tests of `internal/broker` run the loop
against an embedded NATS server, through a connection with the
permissions Choria gives the site's server and no more. The end-to-end
test installs the broker on kind with `holos-broker.yaml`, and checks its
rights, its status and its enrollment from the Secret.
