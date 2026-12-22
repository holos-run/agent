# The agent's rights and network

This page states, in full, what the Holos agent may do in a cluster and where
it may connect. It is written for the reviewer who decides whether the agent
may run in a namespace. It describes the objects of a release's
`holos-agent.yaml`, which a `HolosAgent` expands into too, and of its
`holos-agent-stacks-rbac.yaml`.

## Where it runs

The agent runs in one namespace, as one pod of the StatefulSet `holos-agent`,
under the ServiceAccount `holos-agent`. Every object it is installed with is
namespaced and in that namespace. It makes no cluster-scoped object, and needs
none: no ClusterRole, ClusterRoleBinding, CustomResourceDefinition or webhook.

The pod runs as user and group 65532, not root, with a read-only root
filesystem, no privilege escalation, every Linux capability dropped and the
runtime's default seccomp profile. It uses no host namespace and no hostPath.
Its one volume, from the StatefulSet's claim template, holds the site's
identity; it is deleted with the StatefulSet.

## Kubernetes rights

### admin in the namespace

The RoleBinding `holos-agent` binds the ClusterRole `admin` to the
ServiceAccount `holos-agent`, in the agent's namespace and no other:

```yaml
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: admin
subjects:
  - kind: ServiceAccount
    name: holos-agent
```

The agent is a management agent that acts for the owner of the namespace, so
it holds what the owner holds there. `admin` is Kubernetes' own role for a
namespace's owner: it reads and writes most namespaced objects, Secrets and
RBAC Roles and RoleBindings among them, but not the namespace itself, its
ResourceQuotas or anything cluster-scoped. A cluster may aggregate more into
`admin`; the agent holds that too. On Holos, `admin` also reads the
namespace's Stacks and writes its `HolosAgent`.

This release uses the Kubernetes API for one Secret, one ConfigMap and the
Stacks, in the agent's own namespace, the one `HOLOS_AGENT_NAMESPACE` names:

| Verb | Object | Why |
|---|---|---|
| `get` | the Secret `holos-agent-provisioning` | to read the provisioning token the Holos console's install URL serves, each 10 seconds |
| `delete` | the Secret `holos-agent-provisioning` | to remove the token once the site enrolled with it, or when it holds a token the site used already |
| `get` | the ConfigMap `holos-agent-status` | to learn that it exists, and its uid, before each write: the agent does not make it |
| `patch` | the ConfigMap `holos-agent-status` | to write its status, the key `status.json`, by server-side apply as the field manager `holos-agent`, when a condition changes and once a minute |
| `list`, `watch` | the Stacks, `stacks.api.holos.run` | to count the namespace's previews by their state, for its usage reports, through an informer, once the site runs enrolled |

It also asks the API's discovery whether the cluster serves
`api.holos.run/v1alpha1` before each report, so a cluster with no Stack
kind gets a report of zeros, not an error.

The write is a server-side apply that sets the key `status.json` alone, and
carries the ConfigMap's uid, so it fails rather than make a ConfigMap
deleted since the agent read it. It forces: the agent alone writes the key,
and takes it back from anyone who edited it. A `HolosAgent`, which KRO
applies with server-side apply too, and `holos-agent.yaml` both make the
ConfigMap with no data, so neither owns the key and neither conflicts with
the agent.

It reads no other object and writes none. Later releases use the rest of
`admin` to make the changes the namespace's owner sends through Holos. The pod mounts the ServiceAccount's
token (`automountServiceAccountToken: true`) and the RoleBinding grants
`admin` now, so an install does not change when they do: review them as
what the agent holds.

### Who else acts as the agent

Anyone who can run a pod in the namespace as the ServiceAccount `holos-agent`
acts with `admin` there. Kubernetes lets anyone who may create pods, or
workloads such as Deployments and Jobs, in a namespace name any ServiceAccount
of that namespace in them. The ClusterRole `edit` grants that. So a holder of
`edit` in the namespace can reach `admin` through the agent's ServiceAccount:
grant `edit` there only to whom you would grant `admin`. This is so of every
ServiceAccount bound to `admin` in a namespace, not of the agent alone.

### Reading Stacks: holos-agent-stacks-rbac.yaml

A release's `holos-agent-stacks-rbac.yaml` holds a Role and a RoleBinding,
for a cluster whose `admin` does not read the Holos API's Stacks. A
`HolosAgent` makes neither: Holos aggregates reading Stacks into `admin`.

```yaml
kind: Role
metadata:
  name: holos-agent-stacks
rules:
  - apiGroups: ["api.holos.run"]
    resources: ["stacks"]
    verbs: ["get", "list", "watch"]
```

and `holos-agent-stacks`, which binds that Role to the ServiceAccount
`holos-agent`. RBAC lets you make a Role only with rights you hold, so
whoever applies the file must read Stacks in the namespace. On a cluster that
serves no Stacks, or where you cannot read them, do not apply it; the agent
then reports 0 previews and says `StacksUnavailable`.

### What applying the files needs

`kubectl apply -n <namespace> -f holos-agent.yaml` needs `admin` in the
namespace, which the RoleBinding grants, and no more.
`holos-agent-stacks-rbac.yaml` needs reading Stacks there too. A `HolosAgent` needs only the right to write one, which Holos
aggregates into `admin`. On Holos, KRO writes the agent's objects for the
`HolosAgent`, and an admission policy holds what it writes to exactly the
objects above, by kind and name, in the instance's namespace, and the
RoleBinding to `admin` and the ServiceAccount `holos-agent` alone.

## What it sends

The agent's own code sends one message to the Holos console, the usage
report: names, IDs, a version, a time and counts of previews. An allowlist
in the image denies anything else, and the `publishRule` of the `HolosAgent`
can narrow it further.
[What the agent publishes](../README.md#what-the-agent-publishes) quotes the
rule and says what it does not cover: Choria's own facts and events, and
where the pod may connect.

## Network

### No connection in

The agent serves nothing. The NetworkPolicy `holos-agent` selects its pod and
allows no ingress, so on a cluster whose network enforces NetworkPolicy no
pod, node or outside client can connect to it.

### Out: DNS, and TCP 443 and 6443

The same NetworkPolicy allows these connections out, and no other:

| Protocol | Port | For |
|---|---|---|
| UDP and TCP | 53 | DNS |
| TCP | 443 | `enroll.holos.build`, to enroll, and `uplink.holos.build`, to replicate, which carries the usage reports up and the console's directives down, and, each minute, to probe the uplink with one short connection as the site |
| TCP | 6443 | the Kubernetes API, whose servers usually listen on 6443 |

```yaml
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: holos-agent
  policyTypes:
    - Ingress
    - Egress
  egress:
    - ports:
        - protocol: UDP
          port: 53
        - protocol: TCP
          port: 53
    - ports:
        - protocol: TCP
          port: 443
        - protocol: TCP
          port: 6443
```

A NetworkPolicy applies to a connection after the cluster translates a
Service's address, so the API's Service, `kubernetes.default` on port 443,
is reached on its servers' own port. That is usually 6443, but distributions
differ: some serve the API on 443, MicroK8s on 16443, and OpenShift's DNS
listens on 5353. Edit the policy's ports on such a cluster. With a wrong API
port the agent cannot read its provisioning Secret, and logs that it could
not, each 10 seconds.

### What the NetworkPolicy cannot say

A NetworkPolicy matches addresses and ports, never names. So the policy
allows TCP 443 and 6443 to any address, not to `enroll.holos.build` and
`uplink.holos.build` alone, and it allows DNS to any server. It cannot say
that a connection to 443 is TLS, or which name a TLS connection asks for. A
NetworkPolicy also does nothing on a cluster whose network does not enforce
it.

Where the agent connects comes from its provisioning token. Holding its
connections to the two Holos names, by name, needs a proxy that sees them,
such as a mesh's egress waypoint. That comes with a later release. Until then,
a cluster that must hold the agent to those names does so with its own
egress proxy or firewall: the names are `enroll.holos.build` and
`uplink.holos.build`, on TCP 443.

### Your own CA

If the agent's connections pass through a proxy that signs TLS with your own
CA, give the agent that CA: set `caBundle` of the `HolosAgent` to the name of
a ConfigMap in the namespace that holds the CA's PEM certificates, or edit
`holos-agent.yaml` as its comments say. The agent then trusts those
certificates beside the system's: the ConfigMap is mounted read-only at
`/etc/holos-agent/ca` and `SSL_CERT_DIR` is
`/etc/ssl/certs:/etc/holos-agent/ca`. With no `caBundle`, nothing is mounted
and `SSL_CERT_DIR` is not set.
