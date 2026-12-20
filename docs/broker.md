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
- It takes no product over the air. Machine Room checks the product list
  of its bucket against a key nobody holds, as for the project agent, so no
  product runs in the broker's pod.
- It reads every record of its bucket, and acts on each kind of record
  with a handler of its own.

## Current state

This release enrolls the broker, replicates to the uplink and reads every
record of its bucket. It acts on none yet: every record goes to the handler
of unknown kinds, which says so in the broker's log and in its condition
`Records`. Later releases add the handlers of claims, owners, seeding,
release, adoption and the emergency update, and the rights each needs.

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

## Rights

| Where | Object | Verbs |
|---|---|---|
| The cluster | Namespace `kube-system` | get |
| `holos-broker` | Secret `holos-broker-provisioning` | get, delete |
| `holos-broker` | ConfigMap `holos-broker-status` | get, patch |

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
| `holos.console.broker.update` | `emergency-update`: the emergency update directive |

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
`holos.console.delegation.answer`.

## Conditions

The broker writes its conditions to the ConfigMap `holos-broker-status`, as
`status.json`, as the project agent writes its own. They are `Enrolled`,
`UplinkConnected` and `IdentityValid`, with the agent's reasons, and
`Records`:

| Status | Reason | Meaning |
|---|---|---|
| `Unknown` | `Starting` | The broker has not read its bucket yet. |
| `Unknown` | `BucketUnavailable` | Machine Room has not copied the bucket down yet, or the watch of it ended. |
| `True` | `Handled` | The broker acted on every record. |
| `False` | `UnknownRecordKind` | A record is of a kind this release does not act on. The message names the kinds. |
| `False` | `HandlerFailed` | The broker could not act on a record, and tries again. |

`Enrolled` is `Unknown`, `ClusterIdentityUnknown`, while the broker cannot
read the namespace `kube-system`. Each message ends with its remedy, in the
words of the platform engineer who installed the broker.

## Configuration

| Variable | Meaning |
|---|---|
| `HOLOS_BROKER_CONFIG_DIR` | Machine Room's configuration directory. Default `/var/lib/holos-broker`. It must not hold white space, quotes, backslashes, `#` or `{{`. |
| `HOLOS_BROKER_NAMESPACE` | The broker's namespace, which holds its Secret and its status ConfigMap. Required. The manifest sets it from the downward API. |
| `KUBECONFIG` | Read only outside a pod: the kubeconfig to reach the API with. In a pod the broker uses its ServiceAccount. |
| `SSL_CERT_DIR` | Set only with a CA: `/etc/ssl/certs:/etc/holos-broker/ca`, the system's certificates and the CA ConfigMap's. |

## Build and test

```bash
docker build --target holos-broker -t holos-broker .
go test -race ./cmd/holos-broker ./internal/broker
```

The smoke test builds `holos-broker`, starts it against a fake Kubernetes
API that first forbids reading `kube-system`, and checks that it says so,
reads the UID once it may, reports it, waits for its Secret in its own
words, and stops on SIGTERM. The tests of `internal/broker` run the loop
against an embedded NATS server, through a connection with the
permissions Choria gives the site's server and no more. The end-to-end
test installs the broker on kind with `holos-broker.yaml`, and checks its
rights, its status and its enrollment from the Secret.
