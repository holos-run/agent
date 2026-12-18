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

The agent is meant to connect out to two places, over TLS on port 443:

- `enroll.holos.build`, to enroll,
- `uplink.holos.build`, to replicate.

This release does not enforce that. Where it connects comes from the
provisioning token it is given. Limits on its egress, such as a
NetworkPolicy, come with later releases.

On Holos, the agent is a management agent that acts for the owner of the
namespace: Holos binds its ServiceAccount to the Kubernetes `admin` ClusterRole
in that namespace, and in no other. It can do in the namespace what the
namespace owner can do. This release makes no such binding itself, does not
use the Kubernetes API, and mounts no ServiceAccount token.

## Install

Apply the release's `holos-agent.yaml` to your namespace:

```bash
kubectl apply -n <namespace> -f https://github.com/holos-run/agent/releases/download/<tag>/holos-agent.yaml
```

It holds a ServiceAccount and a StatefulSet of one replica, with one volume.
It makes no cluster-scoped objects and sets no namespace. The image is pinned
by digest.

The volume holds Machine Room's configuration directory, `/var/lib/holos-agent`,
and its data directory, `/var/lib/choria/machine-room`. The configuration
directory holds the site's identity. The volume is deleted with the
StatefulSet.

The agent waits until the configuration directory holds a provisioning token,
`provisioning.jwt`, that parses, or the configuration of an earlier
enrollment: `machine-room.conf`, `server.jwt`, `server.seed` and `nats.nkey`.
It logs what it waits for, and what is missing, once a minute. Deliver the
token by writing a temporary file in the directory and renaming it to
`provisioning.jwt`.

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

Check the manifest the release renders, with a dummy digest:

```bash
mkdir -p dist
scripts/render-manifest "ghcr.io/holos-run/agent@sha256:$(printf '0%.0s' {1..64})" > dist/holos-agent.yaml
go run ./scripts/check-manifest dist/holos-agent.yaml
```

## Configuration

| Variable | Meaning |
|---|---|
| `HOLOS_AGENT_CONFIG_DIR` | Machine Room's configuration directory. Default `/var/lib/holos-agent`. It must not hold white space, quotes, backslashes, `#` or `{{`. |
| `HOLOS_AGENT_NAMESPACE` | The namespace of the site. Required. The manifest sets it from the downward API. |
| `HOLOS_AGENT_ORGANIZATION` | The organization the namespace belongs to. |
| `HOLOS_AGENT_PROJECT` | The project the namespace belongs to. |
| `HOLOS_AGENT_DELIVERY_MODE` | `OverTheAir`, the default, or `ChangeTicket`. |

With no arguments, `holos-agent` runs the site. With arguments, it passes them
to Machine Room's command line, as `holos-agent --help` shows.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
