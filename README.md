# holos-agent

The Holos agent is a [Machine Room](https://github.com/choria-io/machine-room)
site that runs in one Kubernetes namespace. A product engineer installs it into
a namespace they claimed. The namespace is the site.

The agent:

- enrolls the site through `enroll.holos.build`,
- replicates to `uplink.holos.build`,
- reports what the Holos console bills for the namespace,
- renews its own identity before it expires.

It adds five facts about the site to Machine Room's own facts: the
namespace, organization, project, agent version and delivery mode. They appear
under `machine_room.additional_facts`. Machine Room's facts about the host it
runs on are turned off.

## Current state

This release starts and waits for a provisioning token. It does not enroll,
replicate, report or renew yet. Later releases add each of those.

## What it may reach

The agent connects out to two places, over TLS on port 443:

- `enroll.holos.build`, to enroll,
- `uplink.holos.build`, to replicate,

and to the Kubernetes API, which this release does not use yet. It is
installed with a NetworkPolicy that allows no connection in, and out only DNS
on port 53 and TCP to ports 443 and 6443, the usual port of the API's
servers. A NetworkPolicy cannot name a host, so holding the agent to the two
names comes with a later release.

The agent is a management agent that acts for the owner of the namespace: its
ServiceAccount is bound to the Kubernetes `admin` ClusterRole in that
namespace, and in no other. It can do in the namespace what the namespace
owner can do, and so can anyone who may run a pod there as its
ServiceAccount. This release does not use the binding or the token it
mounts yet; they are there so an install does not change when a later
release does.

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
| `publishRule` | A CEL expression over what the agent's own code publishes. Empty publishes all of it. |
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
- The agent's own conditions, which the agent writes to the ConfigMap
  `holos-agent-status`, under the key `status.json`, as one JSON object:

```json
{
  "conditions": [
    {"type": "Enrolled", "status": "True", "reason": "Provisioned", "message": "enrolled through enroll.holos.build"}
  ]
}
```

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
they were, while `Running` and `Ready` stay current. Write the key whole, with
one update.

This release does not write the ConfigMap yet.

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

The agent waits until the configuration directory holds a provisioning token,
`provisioning.jwt`, that parses, or the configuration of an earlier
enrollment: `machine-room.conf`, `server.jwt`, `server.seed` and `nats.nkey`.
It logs what it waits for, and what is missing, once a minute. Deliver the
token by writing a temporary file in the directory and renaming it to
`provisioning.jwt`.

## Upgrade notes

From v0.1.0: the StatefulSet's `podManagementPolicy` is now `Parallel`, which
Kubernetes does not let change on an existing StatefulSet, so applying this
release over v0.1.0's `holos-agent.yaml` fails. Delete the StatefulSet
`holos-agent` first, which deletes its volume and with it the site's
identity, then apply. v0.1.0 enrolled nothing, so nothing is lost. This
release also mounts the ServiceAccount's token and binds it to `admin`.

## Verify a release

Each release image is signed keyless with cosign by the release workflow, and
carries an SBOM and a provenance attestation. The release notes give the image
digest. Verify it:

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
```

The tests include a smoke test that builds `holos-agent`, starts it with an
empty configuration directory, and stops it with SIGTERM.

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
go run ./scripts/check-manifest dist/holos-agent.yaml dist/holos-agent-stacks-rbac.yaml
go run ./scripts/check-rgd dist/holos-agent.yaml dist/holos-agent-rgd.yaml
```

The end-to-end test makes a kind cluster, installs KRO v0.10.0, builds the
image, and checks what a `HolosAgent` and `kubectl apply -n` of
`holos-agent.yaml` make, as a namespace owner. It does not check the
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
| `HOLOS_AGENT_ORGANIZATION` | The organization the namespace belongs to. The manifests leave it empty: enrollment will set it from the provisioning token. |
| `HOLOS_AGENT_PROJECT` | The project the namespace belongs to. The manifests leave it empty: enrollment will set it from the provisioning token. |
| `HOLOS_AGENT_DELIVERY_MODE` | `OverTheAir`, the default, or `ChangeTicket`. A `HolosAgent` sets it from `deliveryMode`. |
| `HOLOS_AGENT_PUBLISH_RULE` | A CEL expression over what the agent publishes. A `HolosAgent` sets it from `publishRule`. This release ignores it; a later one applies it. |
| `SSL_CERT_DIR` | Set only with a CA: `/etc/ssl/certs:/etc/holos-agent/ca`, the system's certificates and the CA ConfigMap's. |

With no arguments, `holos-agent` runs the site. With arguments, it passes them
to Machine Room's command line, as `holos-agent --help` shows.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
