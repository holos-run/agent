#!/usr/bin/env bash
# run.sh runs the end-to-end test of the agent's manifests on a new kind
# cluster.
#
#   test/e2e/run.sh
#
# It starts a registry, makes the cluster, builds the agent from this
# checkout and pushes it, renders the release's manifests pinned by the
# pushed digest, as a release does, and installs KRO at the
# version Holos pins. Then it checks, as a namespace owner with only the
# rights of their namespace:
#
#   - a HolosAgent expands into the ServiceAccount, the RoleBinding to admin,
#     the status ConfigMap, the NetworkPolicy and the StatefulSet, whose claim
#     template makes the volume, and the agent runs and is Ready;
#   - a second HolosAgent in the namespace is refused;
#   - the agent writes its own conditions to the status ConfigMap, as the
#     field manager holos-agent, and they reach the instance; KRO's
#     reconcile leaves the key to the agent;
#   - the spec sets the delivery mode, the publish rule and the CA, and
#     keeps the volume;
#   - a misnamed CA stops the agent, its conditions turn Unknown, and naming
#     the CA again starts it;
#   - deleting the HolosAgent deletes the agent and its volume, and the
#     agent does not make the status ConfigMap again;
#   - kubectl apply -n of holos-agent.yaml installs the agent with admin
#     alone, and applying it again leaves the key the agent wrote;
#   - the agent waits for the provisioning Secret, says why it does not
#     enroll with an expired token or one whose enroll address has a
#     certificate it does not trust, enrolls with a token whose address
#     answers, and says ProvisioningFailed when that token expires, since no
#     hub enrolls it, in its log and in the status ConfigMap;
#   - the site enrolls as an identity of its own, which Machine Room runs
#     as, a restart keeps and a new install replaces;
#   - holos-agent-stacks-rbac.yaml applies only for an owner who reads
#     Stacks, and lets the agent read them;
#   - kubectl apply of holos-broker.yaml, as a cluster admin, installs the
#     broker in its own namespace, with no right but reading kube-system
#     across the cluster; the broker reports the cluster's kube-system UID,
#     waits for the Secret holos-broker-provisioning and says so in
#     holos-broker-status with conditions of its own, refuses an expired
#     token and enrolls with one whose address answers.
#
# It does not check what the platform's admission policies admit, that the
# NetworkPolicy is enforced, or that the agent trusts the CA.
#
# It deletes the cluster and the registry when it ends, unless E2E_KEEP=1.
# It needs docker, kind, kubectl, helm, jq and go.
#
#   KIND_CLUSTER       the cluster's name (holos-agent-e2e)
#   E2E_REGISTRY_PORT  the registry's port on 127.0.0.1 (5001)
#   E2E_KEEP           1 keeps the cluster, the registry and dist/e2e
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"

cluster="${KIND_CLUSTER:-holos-agent-e2e}"
port="${E2E_REGISTRY_PORT:-5001}"
registry="${cluster}-registry"
node="${cluster}-control-plane"
work="$root/dist/e2e"

# registry:3 from mirror.gcr.io, pinned by digest.
registry_image="mirror.gcr.io/library/registry:3@sha256:41d26afe8fcc6a4207477775043700b6a3af939268b9d5b44b8af9bd6aeef2c0"
# KRO v0.10.0, the version Holos pins.
kro_chart="oci://registry.k8s.io/kro/charts/kro"
kro_version="0.10.0"

# The namespaces of two projects the owner claimed: one for a HolosAgent, one
# for the plain YAML. The owner is a user with admin there, and nothing else.
kro_ns="e2e-kro"
plain_ns="e2e-plain"
owner="e2e-owner"

rm -rf "$work"
mkdir -p "$work"
export KUBECONFIG="$work/kubeconfig"

cleanup() {
  local status=$?
  if [[ $status -ne 0 ]]; then
    echo "::group::diagnostics"
    kubectl get pods,pvc -A -o wide || true
    for ns in "$kro_ns" "$plain_ns"; do
      kubectl -n "$ns" get holosagents,all,configmaps,networkpolicies,rolebindings -o yaml || true
      kubectl -n "$ns" describe pods || true
      kubectl -n "$ns" logs statefulset/holos-agent --tail=50 || true
    done
    kubectl -n holos-broker get all,configmaps,networkpolicies,roles,rolebindings -o yaml || true
    kubectl -n holos-broker logs statefulset/holos-broker --tail=50 || true
    kubectl -n kro-system logs deployment/kro --tail=100 || true
    echo "::endgroup::"
  fi
  if [[ "${E2E_KEEP:-0}" != 1 ]]; then
    kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
    docker rm -f "$registry" >/dev/null 2>&1 || true
    rm -rf "$work"
  fi
  exit "$status"
}
trap cleanup EXIT

step() { echo "==> $*"; }
fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# eventually runs its arguments each two seconds until they succeed, for up
# to the seconds given, and fails the test with the description if they do
# not.
eventually() {
  local what="$1" seconds="$2"
  shift 2
  local deadline=$((SECONDS + seconds))
  until "$@" >/dev/null 2>&1; do
    if ((SECONDS >= deadline)); then
      fail "$what (after ${seconds}s)"
    fi
    sleep 2
  done
}

# equals fails the test unless its first two arguments are equal.
equals() {
  local what="$1" got="$2" want="$3"
  [[ "$got" == "$want" ]] || fail "$what: got $got, want $want"
}

# condition prints the status and reason of the instance's condition of the
# type given.
condition() {
  kubectl -n "$kro_ns" get holosagent holos-agent \
    -o jsonpath="{.status.conditions[?(@.type==\"$1\")].status} {.status.conditions[?(@.type==\"$1\")].reason}"
}
has_condition() { [[ "$(condition "$1")" == "$2" ]]; }

# agent_condition prints the status and reason of the condition of the type
# given that the agent wrote to the status ConfigMap of the namespace.
agent_condition() {
  status_json "$1" | jq -r --arg t "$2" '.conditions[] | select(.type == $t) | "\(.status) \(.reason)"'
}
has_agent_condition() { [[ "$(agent_condition "$1" "$2")" == "$3" ]]; }

# key_owners prints the field managers that own a field of the status
# ConfigMap's data, each with the fields it owns there.
key_owners() {
  kubectl -n "$1" get configmap holos-agent-status --show-managed-fields -o json |
    jq -c '[.metadata.managedFields[] | select(.fieldsV1["f:data"]) | {manager, operation, keys: (.fieldsV1["f:data"] | keys)}]'
}

# logged succeeds once the agent's log in the namespace holds the text, in
# its container now or the one before it. It reads the log whole before it
# looks, since grep -q stopping early would fail kubectl under pipefail.
logged() {
  local out
  out="$(kubectl -n "$1" logs holos-agent-0 2>/dev/null || true)"
  grep -qF -- "$2" <<<"$out" && return 0
  out="$(kubectl -n "$1" logs holos-agent-0 --previous 2>/dev/null || true)"
  grep -qF -- "$2" <<<"$out"
}

# site_identity prints the site identity the agent in the namespace last
# logged.
site_identity() {
  kubectl -n "$1" logs holos-agent-0 2>/dev/null | grep -oE 'identity (is )?site-[a-z2-7]{26}' | tail -n 1 | awk '{print $NF}' || true
}

# provisioning applies the provisioning Secret the console's install URL
# serves, as the namespace's owner, with a token of the id, enroll address
# and validity given. No hub enrolls it.
provisioning() {
  local ns="$1" id="$2" url="$3" validity="$4" token
  token="$(go run ./test/e2e/mint-token -id "$id" -url "$url" -validity "$validity")"
  kubectl -n "$ns" create secret generic holos-agent-provisioning \
    --from-literal=token="$token" --from-literal=token-id="$id" --dry-run=client -o yaml |
    kubectl -n "$ns" "${as_owner[@]}" apply -f -
}

status_json() {
  kubectl -n "$1" get configmap holos-agent-status -o jsonpath='{.data.status\.json}'
}

step "registry $registry on 127.0.0.1:$port"
for i in 1 2 3; do
  docker rm -f "$registry" >/dev/null 2>&1 || true
  docker run -d --name "$registry" -p "127.0.0.1:$port:5000" "$registry_image" >/dev/null && break
  [[ $i -eq 3 ]] && exit 1
  sleep 5
done

step "kind cluster $cluster"
# Pull the node image first, with retries, so a slow mirror does not fail
# kind create.
node_image="$(sed -n 's/^ *image: //p' test/e2e/kind.yaml)"
for i in 1 2 3; do
  docker pull -q "$node_image" >/dev/null && break
  [[ $i -eq 3 ]] && exit 1
  sleep 10
done
kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
kind create cluster --name "$cluster" --config test/e2e/kind.yaml --kubeconfig "$KUBECONFIG" --wait 120s
docker network connect kind "$registry" 2>/dev/null || true
docker exec "$node" mkdir -p "/etc/containerd/certs.d/localhost:$port"
printf '[host."http://%s:5000"]\n' "$registry" |
  docker exec -i "$node" cp /dev/stdin "/etc/containerd/certs.d/localhost:$port/hosts.toml"

step "build and push the agent"
agent="localhost:$port/holos-agent"
docker build -q -t "$agent:e2e" --build-arg VERSION=e2e . >/dev/null
docker push -q "$agent:e2e" >/dev/null
agent_ref="$(docker inspect --format '{{index .RepoDigests 0}}' "$agent:e2e")"
echo "agent: $agent_ref"

step "build and push the broker"
broker="localhost:$port/holos-broker"
docker build -q --target holos-broker -t "$broker:e2e" --build-arg VERSION=e2e . >/dev/null
docker push -q "$broker:e2e" >/dev/null
broker_ref="$(docker inspect --format '{{index .RepoDigests 0}}' "$broker:e2e")"
echo "broker: $broker_ref"

step "render the release's manifests as the release does"
scripts/render-manifest "$agent_ref" >"$work/holos-agent.yaml"
scripts/render-manifest "$agent_ref" holos-agent-rgd.yaml >"$work/holos-agent-rgd.yaml"
scripts/render-manifest "$broker_ref" holos-broker.yaml >"$work/holos-broker.yaml"
cp deploy/holos-agent-stacks-rbac.yaml "$work/holos-agent-stacks-rbac.yaml"
go run ./scripts/check-manifest "$work/holos-agent.yaml" "$work/holos-agent-stacks-rbac.yaml" "$work/holos-broker.yaml"
go run ./scripts/check-rgd "$work/holos-agent.yaml" "$work/holos-agent-rgd.yaml"

step "KRO $kro_version and the HolosAgent kind"
helm install kro "$kro_chart" --version "$kro_version" \
  --namespace kro-system --create-namespace --wait --timeout 180s
kubectl apply -f "$work/holos-agent-rgd.yaml"
eventually "KRO makes the HolosAgent CRD" 120 kubectl get crd holosagents.console.holos.run
kubectl wait --for condition=established --timeout=60s crd/holosagents.console.holos.run

step "the owner of $kro_ns and $plain_ns"
# As on Holos, admin may write a HolosAgent.
kubectl apply -f - <<'EOF'
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: holos-agent-admin
  labels:
    rbac.authorization.k8s.io/aggregate-to-admin: "true"
rules:
  - apiGroups: ["console.holos.run"]
    resources: ["holosagents"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
EOF
for ns in "$kro_ns" "$plain_ns"; do
  kubectl create namespace "$ns"
  kubectl -n "$ns" create rolebinding owner --clusterrole admin --user "$owner"
done
as_owner=(--as "$owner")
eventually "admin aggregates the HolosAgent kind" 30 \
  kubectl -n "$kro_ns" auth can-i create holosagents.console.holos.run "${as_owner[@]}"

step "a HolosAgent expands into the agent"
kubectl -n "$kro_ns" "${as_owner[@]}" apply -f - <<'EOF'
apiVersion: console.holos.run/v1alpha1
kind: HolosAgent
metadata:
  name: holos-agent
EOF
eventually "KRO makes the StatefulSet" 120 kubectl -n "$kro_ns" get statefulset holos-agent
kubectl -n "$kro_ns" rollout status statefulset/holos-agent --timeout=180s
kubectl -n "$kro_ns" get serviceaccount holos-agent >/dev/null
equals "the RoleBinding's role" \
  "$(kubectl -n "$kro_ns" get rolebinding holos-agent -o jsonpath='{.roleRef.kind}/{.roleRef.name}')" "ClusterRole/admin"
equals "the RoleBinding's subjects" \
  "$(kubectl -n "$kro_ns" get rolebinding holos-agent -o jsonpath='{.subjects}')" \
  "[{\"kind\":\"ServiceAccount\",\"name\":\"holos-agent\",\"namespace\":\"$kro_ns\"}]"
equals "the NetworkPolicy's policy types" \
  "$(kubectl -n "$kro_ns" get networkpolicy holos-agent -o jsonpath='{.spec.policyTypes}')" '["Ingress","Egress"]'
equals "the volume" "$(kubectl -n "$kro_ns" get pvc state-holos-agent-0 -o jsonpath='{.status.phase}')" "Bound"
pvc_uid="$(kubectl -n "$kro_ns" get pvc state-holos-agent-0 -o jsonpath='{.metadata.uid}')"
pod_spec="$(kubectl -n "$kro_ns" get pod holos-agent-0 -o json)"
equals "the delivery mode" \
  "$(jq -r '.spec.containers[0].env[] | select(.name == "HOLOS_AGENT_DELIVERY_MODE") | .value' <<<"$pod_spec")" "OverTheAir"
equals "SSL_CERT_DIR with no caBundle" \
  "$(jq -r '[.spec.containers[0].env[] | select(.name == "SSL_CERT_DIR")] | length' <<<"$pod_spec")" "0"
equals "the CA volume with no caBundle" \
  "$(jq -r '[.spec.volumes[] | select(.name == "ca")] | length' <<<"$pod_spec")" "0"
equals "the token is mounted" "$(jq -r '.spec.automountServiceAccountToken' <<<"$pod_spec")" "true"
eventually "the agent waits for a provisioning token" 60 logged "$kro_ns" reason=ProvisioningTokenMissing
eventually "the HolosAgent is Running" 60 has_condition Running "True PodReady"
eventually "the HolosAgent is Ready" 60 has_condition Ready "True AgentRunning"

step "a second HolosAgent is refused"
if out="$(kubectl -n "$kro_ns" "${as_owner[@]}" create -f - 2>&1 <<'EOF'
apiVersion: console.holos.run/v1alpha1
kind: HolosAgent
metadata:
  name: second
EOF
)"; then
  fail "a second HolosAgent was admitted: $out"
fi
grep -q 'supported values: "holos-agent"' <<<"$out" || fail "a second HolosAgent was refused for another reason: $out"
echo "refused: $out"

step "the agent's conditions reach the HolosAgent"
eventually "the HolosAgent says the agent waits for a token" 60 has_condition Enrolled "False ProvisioningTokenMissing"
equals "UplinkConnected before the site enrolls" "$(condition UplinkConnected)" "Unknown NotEnrolled"
equals "Reporting before the site enrolls" "$(condition Reporting)" "Unknown NotEnrolled"
equals "IdentityValid before the site enrolls" "$(condition IdentityValid)" "Unknown NotEnrolled"
equals "ResourcesReady, which the agent may not write" "$(condition ResourcesReady)" " "
status_json "$kro_ns" | jq -e '.lastProbeTime | fromdateiso8601' >/dev/null || fail "the status has no lastProbeTime: $(status_json "$kro_ns")"
grep -q 'Remedy: open the project' <<<"$(status_json "$kro_ns")" || fail "the message has no remedy: $(status_json "$kro_ns")"
owners='[{"manager":"holos-agent","operation":"Apply","keys":["f:status.json"]}]'
equals "the owners of the status ConfigMap's data" "$(key_owners "$kro_ns")" "$owners"
# KRO applies the ConfigMap again in each reconcile. A change to the spec
# makes one, which ends when the conditions observe the new generation.
kubectl -n "$kro_ns" "${as_owner[@]}" patch holosagent holos-agent --type merge -p '{"spec":{"publishRule":"false"}}'
observed() {
  local g
  g="$(kubectl -n "$kro_ns" get holosagent holos-agent -o jsonpath='{.metadata.generation}')"
  [[ "$(kubectl -n "$kro_ns" get holosagent holos-agent -o jsonpath='{.status.conditions[?(@.type=="Running")].observedGeneration}')" == "$g" ]]
}
eventually "KRO reconciles the new generation" 60 observed
equals "the owners after KRO's reconcile" "$(key_owners "$kro_ns")" "$owners"
equals "Enrolled after KRO's reconcile" "$(agent_condition "$kro_ns" Enrolled)" "False ProvisioningTokenMissing"

step "the spec sets the delivery mode, the publish rule and the CA"
kubectl -n "$kro_ns" "${as_owner[@]}" create configmap corp-ca --from-literal=ca.crt=placeholder
kubectl -n "$kro_ns" "${as_owner[@]}" patch holosagent holos-agent --type merge \
  -p '{"spec":{"deliveryMode":"ChangeTicket","publishRule":"true","caBundle":"corp-ca"}}'
eventually "the StatefulSet mounts the CA" 120 sh -c \
  "kubectl -n $kro_ns get statefulset holos-agent -o jsonpath='{.spec.template.spec.volumes[?(@.name==\"ca\")].configMap.name}' | grep -qx corp-ca"
kubectl -n "$kro_ns" rollout status statefulset/holos-agent --timeout=180s
pod_spec="$(kubectl -n "$kro_ns" get pod holos-agent-0 -o json)"
env_of() { jq -r --arg n "$1" '.spec.containers[0].env[] | select(.name == $n) | .value' <<<"$pod_spec"; }
equals "the delivery mode" "$(env_of HOLOS_AGENT_DELIVERY_MODE)" "ChangeTicket"
equals "the publish rule" "$(env_of HOLOS_AGENT_PUBLISH_RULE)" "true"
kubectl -n "$kro_ns" exec holos-agent-0 -- /holos-agent check-rule 'message.active_preview_count < 100' ||
  fail "check-rule in the pod"
equals "SSL_CERT_DIR" "$(env_of SSL_CERT_DIR)" "/etc/ssl/certs:/etc/holos-agent/ca"
equals "the volume, kept" "$(kubectl -n "$kro_ns" get pvc state-holos-agent-0 -o jsonpath='{.metadata.uid}')" "$pvc_uid"
equals "the owners, kept" "$(key_owners "$kro_ns")" "$owners"
eventually "the new pod writes its conditions" 60 has_condition Enrolled "False ProvisioningTokenMissing"

step "the agent's conditions are Unknown while it does not run"
kubectl -n "$kro_ns" "${as_owner[@]}" patch holosagent holos-agent --type merge -p '{"spec":{"caBundle":"missing-ca"}}'
eventually "the HolosAgent is not Running" 120 has_condition Running "False PodNotReady"
eventually "Enrolled is Unknown" 60 has_condition Enrolled "Unknown AgentNotRunning"
equals "Ready while the agent does not run" "$(condition Ready)" "False AgentNotRunning"
# Parallel pod management replaces the pod that never started.
kubectl -n "$kro_ns" "${as_owner[@]}" patch holosagent holos-agent --type merge -p '{"spec":{"caBundle":"corp-ca"}}'
eventually "the StatefulSet mounts the CA again" 120 sh -c \
  "kubectl -n $kro_ns get statefulset holos-agent -o jsonpath='{.spec.template.spec.volumes[?(@.name==\"ca\")].configMap.name}' | grep -qx corp-ca"
kubectl -n "$kro_ns" rollout status statefulset/holos-agent --timeout=180s
eventually "the HolosAgent is Running again" 60 has_condition Running "True PodReady"
eventually "Enrolled is the agent's again" 60 has_condition Enrolled "False ProvisioningTokenMissing"

step "deleting the HolosAgent deletes the agent and its volume"
kubectl -n "$kro_ns" "${as_owner[@]}" delete holosagent holos-agent --timeout=120s
kubectl -n "$kro_ns" wait --for=delete pvc/state-holos-agent-0 --timeout=120s
for obj in serviceaccount/holos-agent rolebinding/holos-agent configmap/holos-agent-status \
  networkpolicy/holos-agent statefulset/holos-agent pod/holos-agent-0; do
  eventually "$obj is deleted" 60 sh -c "! kubectl -n $kro_ns get $obj"
done
# An agent that wrote its status while it stopped would make the ConfigMap
# again.
kubectl -n "$kro_ns" get configmap holos-agent-status >/dev/null 2>&1 && fail "the status ConfigMap is back"

step "kubectl apply -n of holos-agent.yaml, as an owner with admin alone"
kubectl -n "$plain_ns" "${as_owner[@]}" apply -f "$work/holos-agent.yaml"
kubectl -n "$plain_ns" rollout status statefulset/holos-agent --timeout=180s
equals "the volume" "$(kubectl -n "$plain_ns" get pvc state-holos-agent-0 -o jsonpath='{.status.phase}')" "Bound"
eventually "the agent writes its status" 60 has_agent_condition "$plain_ns" Enrolled "False ProvisioningTokenMissing"
kubectl -n "$plain_ns" "${as_owner[@]}" apply -f "$work/holos-agent.yaml"
equals "the owners after a re-apply" "$(key_owners "$plain_ns")" "$owners"
equals "Enrolled after a re-apply" "$(agent_condition "$plain_ns" Enrolled)" "False ProvisioningTokenMissing"

step "the agent enrolls from the provisioning Secret"
eventually "the agent waits for the Secret" 60 logged "$plain_ns" reason=ProvisioningTokenMissing
provisioning "$plain_ns" e2e-expired wss://enroll.invalid:443 -1h
eventually "the agent refuses the expired token" 60 logged "$plain_ns" reason=ProvisioningTokenExpired
eventually "the status says the token expired" 30 has_agent_condition "$plain_ns" Enrolled "False ProvisioningTokenExpired"
# The API's certificate is signed by the cluster's CA, which the agent does
# not trust.
provisioning "$plain_ns" e2e-untrusted wss://kubernetes.default.svc:443 1h
eventually "the agent does not trust the enroll address" 60 logged "$plain_ns" reason=CAUntrusted
eventually "the status says the CA is untrusted" 30 has_agent_condition "$plain_ns" Enrolled "False CAUntrusted"
# A nats address is checked by a TCP connection alone, so the agent writes
# the token and Machine Room tries to enroll with it, which no hub answers.
# It is valid long enough that a slow runner still sees Enrolling.
provisioning "$plain_ns" e2e-unenrollable nats://kubernetes.default.svc:443 3m
eventually "the agent enrolls with the token" 60 logged "$plain_ns" "Enrolling with token e2e-unenrollable"
eventually "the status says the agent enrolls" 30 has_agent_condition "$plain_ns" Enrolled "False Enrolling"
eventually "the agent makes the site's identity" 30 logged "$plain_ns" "Made a new site identity site-"
first_identity="$(site_identity "$plain_ns")"
[[ -n "$first_identity" ]] || fail "the agent logged no site identity"
echo "site identity: $first_identity"
eventually "Machine Room enrolls as the site's identity" 60 logged "$plain_ns" "identity=$first_identity"
kubectl -n "$plain_ns" delete pod holos-agent-0 --wait=true
kubectl -n "$plain_ns" rollout status statefulset/holos-agent --timeout=180s
eventually "a restart keeps the site's identity" 60 logged "$plain_ns" "Site identity is $first_identity"
eventually "the agent says the enrollment failed" 300 logged "$plain_ns" reason=ProvisioningFailed
eventually "the status says the enrollment failed" 30 has_agent_condition "$plain_ns" Enrolled "False ProvisioningFailed"
equals "UplinkConnected with no identity" "$(agent_condition "$plain_ns" UplinkConnected)" "Unknown NotEnrolled"
equals "the Secret of the failed token" \
  "$(kubectl -n "$plain_ns" get secret holos-agent-provisioning -o jsonpath='{.data.token-id}' | base64 -d)" "e2e-unenrollable"

step "a new install of the agent enrolls as a new identity"
kubectl -n "$plain_ns" "${as_owner[@]}" delete -f "$work/holos-agent.yaml" --wait=true
kubectl -n "$plain_ns" wait --for=delete pvc/state-holos-agent-0 --timeout=120s
kubectl -n "$plain_ns" "${as_owner[@]}" apply -f "$work/holos-agent.yaml"
kubectl -n "$plain_ns" rollout status statefulset/holos-agent --timeout=180s
provisioning "$plain_ns" e2e-reinstalled nats://kubernetes.default.svc:443 3m
eventually "the new install enrolls with the token" 60 logged "$plain_ns" "Enrolling with token e2e-reinstalled"
eventually "the new install makes a site identity" 30 logged "$plain_ns" "Made a new site identity site-"
second_identity="$(site_identity "$plain_ns")"
[[ -n "$second_identity" ]] || fail "the new install logged no site identity"
echo "site identity: $second_identity"
[[ "$second_identity" != "$first_identity" ]] ||
  fail "the new install enrolls as $first_identity, the first install's identity"

step "kubectl apply -n of holos-agent-stacks-rbac.yaml, as an owner who reads Stacks"
if out="$(kubectl -n "$plain_ns" "${as_owner[@]}" apply -f "$work/holos-agent-stacks-rbac.yaml" 2>&1)"; then
  fail "an owner who does not read Stacks granted reading them: $out"
fi
# Where admin does not read Stacks, the owner reads them by a Role of their
# own, so they may grant the agent the Role holos-agent-stacks. kubectl
# create role refuses a resource the cluster does not serve.
kubectl -n "$plain_ns" apply -f - <<'EOF'
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: stacks-reader
rules:
  - apiGroups: ["api.holos.run"]
    resources: ["stacks"]
    verbs: ["get", "list", "watch"]
EOF
kubectl -n "$plain_ns" create rolebinding stacks-reader --role stacks-reader --user "$owner"
kubectl -n "$plain_ns" "${as_owner[@]}" apply -f "$work/holos-agent-stacks-rbac.yaml"
# kubectl auth can-i cannot ask about a resource the cluster does not serve.
allowed="$(kubectl create -o jsonpath='{.status.allowed}' -f - <<EOF
apiVersion: authorization.k8s.io/v1
kind: SubjectAccessReview
spec:
  user: system:serviceaccount:$plain_ns:holos-agent
  groups: ["system:serviceaccounts", "system:serviceaccounts:$plain_ns", "system:authenticated"]
  resourceAttributes:
    namespace: $plain_ns
    verb: list
    group: api.holos.run
    resource: stacks
EOF
)"
equals "the agent reads Stacks" "$allowed" "true"

step "kubectl apply of holos-broker.yaml, as a cluster admin"
bns=holos-broker
kubectl apply -f "$work/holos-broker.yaml"
kubectl -n "$bns" rollout status statefulset/holos-broker --timeout=180s
equals "the broker's volume" "$(kubectl -n "$bns" get pvc state-holos-broker-0 -o jsonpath='{.status.phase}')" "Bound"
broker_logged() {
  local out
  out="$(kubectl -n "$bns" logs holos-broker-0 2>/dev/null || true)"
  grep -qF -- "$1" <<<"$out" && return 0
  out="$(kubectl -n "$bns" logs holos-broker-0 --previous 2>/dev/null || true)"
  grep -qF -- "$1" <<<"$out"
}
broker_condition() {
  kubectl -n "$bns" get configmap holos-broker-status -o jsonpath='{.data.status\.json}' |
    jq -r --arg t "$1" '.conditions[] | select(.type == $t) | "\(.status) \(.reason)"'
}
has_broker_condition() { [[ "$(broker_condition "$1")" == "$2" ]]; }
kube_system_uid="$(kubectl get namespace kube-system -o jsonpath='{.metadata.uid}')"
eventually "the broker reads the cluster's identity" 60 broker_logged "Cluster identity, the UID of the namespace kube-system, is $kube_system_uid"
eventually "the broker waits for its Secret" 60 broker_logged reason=ProvisioningTokenMissing
eventually "the broker's status says it waits" 60 has_broker_condition Enrolled "False ProvisioningTokenMissing"
equals "UplinkConnected before the broker enrolls" "$(broker_condition UplinkConnected)" "Unknown NotEnrolled"
equals "IdentityValid before the broker enrolls" "$(broker_condition IdentityValid)" "Unknown NotEnrolled"
equals "Records before the broker enrolls" "$(broker_condition Records)" "Unknown Starting"
equals "ImagePinned with no right on the StatefulSet" "$(broker_condition ImagePinned)" "True EmergencyUpdateOff"
equals "Reporting, which the broker does not have" "$(broker_condition Reporting)" ""
equals "Publishing with no message denied" "$(broker_condition Publishing)" "True Allowed"
equals "CapabilitiesReported before the broker enrolls" "$(broker_condition CapabilitiesReported)" "Unknown Starting"
equals "GitProjectsReported before the broker enrolls" "$(broker_condition GitProjectsReported)" "Unknown Starting"
equals "ProjectObjectsReported before the broker enrolls" "$(broker_condition ProjectObjectsReported)" "Unknown Starting"
equals "UsageReported before the broker enrolls" "$(broker_condition UsageReported)" "Unknown Starting"
grep -q 'broker token' <<<"$(kubectl -n "$bns" get configmap holos-broker-status -o jsonpath='{.data.status\.json}')" ||
  fail "the broker's remedy does not name a broker token"
equals "the owners of the broker's status" \
  "$(kubectl -n "$bns" get configmap holos-broker-status --show-managed-fields -o json |
    jq -c '[.metadata.managedFields[] | select(.fieldsV1["f:data"]) | {manager, operation, keys: (.fieldsV1["f:data"] | keys)}]')" \
  '[{"manager":"holos-broker","operation":"Apply","keys":["f:status.json"]}]'

step "the broker holds no right but its own"
as_broker=(--as "system:serviceaccount:$bns:holos-broker")
can() { [[ "$(kubectl auth can-i "$@" "${as_broker[@]}" 2>/dev/null)" == yes ]]; }
can get namespace/kube-system || fail "the broker may not get kube-system"
can get namespace/default && fail "the broker may get another namespace"
can list namespaces && fail "the broker may list namespaces"
can -n "$bns" get secret/holos-broker-provisioning || fail "the broker may not read its Secret"
can -n "$bns" delete secret/holos-broker-provisioning || fail "the broker may not delete its Secret"
can -n "$bns" get secret/other && fail "the broker may read another Secret"
can -n "$plain_ns" get secret/holos-broker-provisioning && fail "the broker may read a Secret in another namespace"
can -n "$bns" patch configmap/holos-broker-status || fail "the broker may not write its status"
can -n "$bns" patch configmap/holos-broker-placements || fail "the broker may not keep its placements"
can -n "$bns" patch configmap/other && fail "the broker may write another ConfigMap"
can -n "$bns" create configmaps && fail "the broker may create a ConfigMap"
can create namespaces && fail "the broker may create a namespace"

step "the broker enrolls from holos-broker-provisioning"
broker_provisioning() {
  local id="$1" url="$2" validity="$3" token
  token="$(go run ./test/e2e/mint-token -id "$id" -url "$url" -validity "$validity")"
  kubectl -n "$bns" create secret generic holos-broker-provisioning \
    --from-literal=token="$token" --from-literal=token-id="$id" --from-literal=cluster=e2e \
    --dry-run=client -o yaml | kubectl apply -f -
}
broker_provisioning e2e-broker-expired wss://enroll.invalid:443 -1h
eventually "the broker refuses the expired token" 60 broker_logged reason=ProvisioningTokenExpired
eventually "the broker's status says the token expired" 30 has_broker_condition Enrolled "False ProvisioningTokenExpired"
broker_provisioning e2e-broker nats://kubernetes.default.svc:443 3m
eventually "the broker enrolls with the token" 60 broker_logged "Enrolling with token e2e-broker"
eventually "the broker's status says it enrolls" 30 has_broker_condition Enrolled "False Enrolling"
eventually "the broker makes the site's identity" 30 broker_logged "Made a new site identity site-"

step "kubectl delete of holos-broker.yaml removes the broker"
kubectl delete -f "$work/holos-broker.yaml" --ignore-not-found --wait=true --timeout=180s
for obj in clusterrole/holos-broker clusterrolebinding/holos-broker namespace/holos-broker; do
  kubectl get "$obj" >/dev/null 2>&1 && fail "$obj is left behind"
done

echo "PASS"
