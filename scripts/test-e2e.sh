#!/bin/sh

set -eu

error() {
	echo "test-e2e: $*" >&2
	exit 1
}

script_dir=$(CDPATH=; cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(dirname "$script_dir")
cd "$repo_root"

: "${KUBERNETES_VERSION:?KUBERNETES_VERSION is required}"
: "${GARAGE_VERSION:?GARAGE_VERSION is required}"

KIND=${KIND:-kind}
KUBECTL=${KUBECTL:-kubectl}
HELM=${HELM:-helm}
JQ=${JQ:-jq}
CURL=${CURL:-curl}
MAKE=${MAKE:-make}
E2E_ARTIFACT_DIR=${E2E_ARTIFACT_DIR:-dist/e2e}
E2E_IMAGE=${E2E_IMAGE:-garage-controller:e2e}
E2E_NAMESPACE=${E2E_NAMESPACE:-garage-operator}
E2E_RELEASE=${E2E_RELEASE:-garage-controller}
E2E_BUCKET=${E2E_BUCKET:-garage-controller-e2e-bucket}
E2E_TIMEOUT_SECONDS=${E2E_TIMEOUT_SECONDS:-180}
E2E_RESTRICTED_NAMESPACE=${E2E_RESTRICTED_NAMESPACE:-${E2E_NAMESPACE}-restricted}
E2E_EXTERNAL_NAMESPACE=${E2E_EXTERNAL_NAMESPACE:-${E2E_NAMESPACE}-external}
E2E_EXTERNAL_RELEASE=${E2E_EXTERNAL_RELEASE:-${E2E_RELEASE}-external}
controller_name=garage-controller
phase_namespace=$E2E_NAMESPACE

case "$E2E_TIMEOUT_SECONDS" in
	''|*[!0-9]*) error "E2E_TIMEOUT_SECONDS must be a positive integer" ;;
esac
[ "$E2E_TIMEOUT_SECONDS" -gt 0 ] || error "E2E_TIMEOUT_SECONDS must be a positive integer"

chart_package=${E2E_CHART_PACKAGE:-}
if [ -n "$chart_package" ]; then
	: "${E2E_RELEASE_IMAGE:?release image required with E2E_CHART_PACKAGE}"
	[ -f "$chart_package" ] || error "missing release package $chart_package"
fi

mkdir -p "$E2E_ARTIFACT_DIR"
run_artifact_dir=$(mktemp -d "$E2E_ARTIFACT_DIR/run.XXXXXX")
work_dir=$(mktemp -d)
kubeconfig="$work_dir/kubeconfig"
cluster_name=${KIND_CLUSTER_NAME:-garage-controller-e2e-$$}
cluster_created=false
port_forward_pid=''
admin_port=''

cleanup() {
	status=$?
	trap - EXIT INT TERM
	set +e

	if [ -n "$port_forward_pid" ]; then
		kill "$port_forward_pid" 2>/dev/null || true
		wait "$port_forward_pid" 2>/dev/null || true
	fi

	if [ "$status" -ne 0 ] && [ "$cluster_created" = true ]; then
		echo "test-e2e: collecting diagnostics in $run_artifact_dir" >&2
		"$KUBECTL" --kubeconfig="$kubeconfig" get pods --all-namespaces -o wide >"$run_artifact_dir/pods.txt" 2>&1 || true
		"$KUBECTL" --kubeconfig="$kubeconfig" get events --all-namespaces --sort-by=.lastTimestamp >"$run_artifact_dir/events.txt" 2>&1 || true
		"$KUBECTL" --kubeconfig="$kubeconfig" get all --all-namespaces >"$run_artifact_dir/resources.txt" 2>&1 || true
		"$KUBECTL" --kubeconfig="$kubeconfig" -n "$phase_namespace" describe job/garage-operator-bootstrap >"$run_artifact_dir/bootstrap-job.txt" 2>&1 || true
		"$KUBECTL" --kubeconfig="$kubeconfig" -n "$phase_namespace" logs job/garage-operator-bootstrap --all-containers=true --timestamps=true >"$run_artifact_dir/bootstrap-logs.txt" 2>&1 || true
		"$KUBECTL" --kubeconfig="$kubeconfig" -n "$phase_namespace" describe job/garage-operator-bootstrap-cleanup >"$run_artifact_dir/bootstrap-cleanup-job.txt" 2>&1 || true
		"$KUBECTL" --kubeconfig="$kubeconfig" -n "$phase_namespace" logs job/garage-operator-bootstrap-cleanup --all-containers=true --timestamps=true >"$run_artifact_dir/bootstrap-cleanup-logs.txt" 2>&1 || true
		"$KUBECTL" --kubeconfig="$kubeconfig" -n "$phase_namespace" describe deployment "$controller_name" >"$run_artifact_dir/controller-deployment.txt" 2>&1 || true
		"$KUBECTL" --kubeconfig="$kubeconfig" -n "$phase_namespace" logs deployment/"$controller_name" --all-containers=true --timestamps=true >"$run_artifact_dir/controller-logs.txt" 2>&1 || true
		"$KUBECTL" --kubeconfig="$kubeconfig" -n garage describe deployment garage >"$run_artifact_dir/garage-deployment.txt" 2>&1 || true
		"$KUBECTL" --kubeconfig="$kubeconfig" -n garage logs deployment/garage --all-containers=true --timestamps=true >"$run_artifact_dir/garage-logs.txt" 2>&1 || true
		if [ -f "$work_dir/port-forward.log" ]; then
			cp "$work_dir/port-forward.log" "$run_artifact_dir/port-forward.txt"
		fi
	fi

	if [ "$cluster_created" = true ]; then
		"$KIND" delete cluster --name "$cluster_name" --kubeconfig "$kubeconfig" >/dev/null 2>&1 || true
	fi
	rm -rf -- "$work_dir"
	if [ "$status" -eq 0 ]; then
		rm -rf -- "$run_artifact_dir"
	fi
	exit "$status"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

crd_identities() {
	"$KUBECTL" get crd garageaccesskeys.garage.artisanslopware.github.io garagebuckets.garage.artisanslopware.github.io \
		garagebucketpermissions.garage.artisanslopware.github.io garagelayouts.garage.artisanslopware.github.io \
		-o json | "$JQ" -er '.items | sort_by(.metadata.name) | map(.metadata.uid) | select(length == 4)'
}

helm_with_values() {
	if [ -z "${E2E_CHART_PACKAGE:-}" ]; then
		set -- "$@" --set-string "controller.image.repository=${E2E_IMAGE%:*}" --set-string "controller.image.tag=${E2E_IMAGE##*:}"
	fi
	"$HELM" "$@"
}

create_restricted_namespace() {
	namespace=$1
	"$KUBECTL" --kubeconfig="$kubeconfig" create namespace "$namespace" >/dev/null
	"$KUBECTL" --kubeconfig="$kubeconfig" label namespace "$namespace" \
		pod-security.kubernetes.io/enforce=restricted \
		pod-security.kubernetes.io/audit=restricted \
		pod-security.kubernetes.io/warn=restricted >/dev/null
}

wait_for_secret_absent() {
	remaining=$("$KUBECTL" -n "$1" get secret "$2" --ignore-not-found -o name)
	[ -z "$remaining" ] || error "Secret $1/$2 survived cleanup"
}

assert_generated_secret_ownership() {
	namespace=$1
	release=$2
	secret_json=$3
	owner_name=$(printf '%s' "$secret_json" | "$JQ" -er '.metadata.annotations["garage.artisanslopware.github.io/bootstrap-release-name"]')
	owner_namespace=$(printf '%s' "$secret_json" | "$JQ" -er '.metadata.annotations["garage.artisanslopware.github.io/bootstrap-release-namespace"]')
	[ "$owner_name" = "$release" ] || error "generated Secret has unexpected release ownership"
	[ "$owner_namespace" = "$namespace" ] || error "generated Secret has unexpected namespace ownership"
}

capture_job_diagnostics() {
	namespace=$1
	job_name=$2
	artifact_prefix=$3
	"$KUBECTL" --kubeconfig="$kubeconfig" -n "$namespace" describe "job/$job_name" >"$run_artifact_dir/$artifact_prefix-job.txt" 2>&1
	"$KUBECTL" --kubeconfig="$kubeconfig" -n "$namespace" logs "job/$job_name" --all-containers=true --timestamps=true >"$run_artifact_dir/$artifact_prefix-logs.txt" 2>&1
}

assert_no_token_in_file() {
	file=$1
	token=$2
	encoded_token=$3
	if grep -F -e "$token" -e "$encoded_token" "$file" >/dev/null; then
		error "bearer token found in e2e diagnostics"
	else
		[ "$?" -eq 1 ] || error "could not scan $file"
	fi
}

secret_snapshot() {
	"$KUBECTL" -n "$1" get secret garage-admin -o json
}

secret_identity() {
	snapshot=${2:-}
	if [ -z "$snapshot" ]; then
		snapshot=$(secret_snapshot "$1")
	fi
	printf '%s' "$snapshot" | "$JQ" -ce '[.metadata.uid, .data, .metadata.annotations]'
}

token_ids() {
	response=$("$CURL" --fail --silent --show-error --max-time 10 \
		-H "Authorization: Bearer $fixture_token" "$garage_endpoint/v2/ListAdminTokens")
	printf '%s' "$response" | "$JQ" -ce 'select(type == "array" and length > 0 and all(.[]; has("id"))) | map(.id) | sort'
}

start_garage_port_forward() {
	if [ -n "$port_forward_pid" ]; then
		kill "$port_forward_pid" 2>/dev/null || true
		wait "$port_forward_pid" 2>/dev/null || true
	fi
	port_forward_log="$work_dir/port-forward.log"
	: >"$port_forward_log"
	garage_pod=$("$KUBECTL" --kubeconfig="$kubeconfig" -n garage get pods \
		-l app.kubernetes.io/name=garage -o json | "$JQ" -r '.items[] | select(.status.phase == "Running" and (.metadata.deletionTimestamp // null) == null) | .metadata.name' | head -n 1)
	[ -n "$garage_pod" ] || error "no running Garage Pod is available for port-forward"
	"$KUBECTL" --kubeconfig="$kubeconfig" -n garage port-forward --address 127.0.0.1 pod/"$garage_pod" :3903 \
		>"$port_forward_log" 2>&1 &
	port_forward_pid=$!
	elapsed=0
	while [ "$elapsed" -lt "$E2E_TIMEOUT_SECONDS" ]; do
		admin_port=$(sed -n 's/.*127\.0\.0\.1:\([0-9][0-9]*\).*/\1/p' "$port_forward_log" | head -n 1)
		if [ -n "$admin_port" ]; then
			garage_endpoint="http://127.0.0.1:$admin_port"
			return 0
		fi
		if ! kill -0 "$port_forward_pid" 2>/dev/null; then
			cat "$port_forward_log" >&2
			error "Garage Admin API port-forward stopped"
		fi
		sleep 1
		elapsed=$((elapsed + 1))
	done
	error "timed out waiting for the Garage Admin API port-forward"
}

wait_for_layout_version() {
	token=$1
	wanted=$2
	elapsed=0
	while [ "$elapsed" -lt "$E2E_TIMEOUT_SECONDS" ]; do
		status_json=$("$CURL" --silent --show-error --max-time 10 \
			-H "Authorization: Bearer $token" "$garage_endpoint/v2/GetClusterStatus" 2>/dev/null || true)
		version=$(printf '%s' "$status_json" | "$JQ" -r '.layoutVersion // empty' 2>/dev/null || true)
		if [ "$version" = "$wanted" ]; then
			return 0
		fi
		sleep 1
		elapsed=$((elapsed + 1))
	done
	error "timed out waiting for Garage layout version $wanted (last version $version)"
}

wait_for_layout_binding() {
	node_id=$1
	elapsed=0
	while [ "$elapsed" -lt "$E2E_TIMEOUT_SECONDS" ]; do
		layout_json=$($KUBECTL --kubeconfig="$kubeconfig" get garagelayout cluster -o json 2>/dev/null || true)
		if printf '%s' "$layout_json" | "$JQ" -e --arg id "$node_id" \
			".status.nodeID == \$id and .status.owned == true and ([.status.conditions[]? | select(.type == \"Ready\" and .status == \"True\")] | length > 0)" \
			>/dev/null 2>&1; then
			return 0
		fi
		sleep 1
		elapsed=$((elapsed + 1))
	done
	error "timed out waiting for GarageLayout/cluster binding $node_id"
}

reset_garage_to_version_zero() {
	echo "test-e2e: resetting Garage to a normal version-zero server"
	"$KUBECTL" --kubeconfig="$kubeconfig" -n garage delete deployment garage --wait=true --timeout="${E2E_TIMEOUT_SECONDS}s"
	./scripts/render-garage-fixture.sh testdata/garage/zero-node.yaml "$GARAGE_VERSION" |
		"$KUBECTL" --kubeconfig="$kubeconfig" apply -f -
	elapsed=0
	while [ "$elapsed" -lt "$E2E_TIMEOUT_SECONDS" ]; do
		garage_pod=$("$KUBECTL" --kubeconfig="$kubeconfig" -n garage get pods \
			-l app.kubernetes.io/name=garage -o json 2>/dev/null | "$JQ" -r '.items[] | select(.status.phase == "Running" and (.metadata.deletionTimestamp // null) == null) | .metadata.name' | head -n 1 || true)
		if [ -n "$garage_pod" ] && [ "$("$KUBECTL" --kubeconfig="$kubeconfig" -n garage get pod "$garage_pod" -o jsonpath='{.status.phase}' 2>/dev/null || true)" = Running ]; then
			break
		fi
		sleep 1
		elapsed=$((elapsed + 1))
	done
	[ -n "$garage_pod" ] || error "timed out waiting for a running normal Garage Pod"
	start_garage_port_forward
	fixture_token=$("$KUBECTL" --kubeconfig="$kubeconfig" -n garage get secret garage-admin -o json | "$JQ" -er '.data.GARAGE_ADMIN_TOKEN | @base64d')
	wait_for_layout_version "$fixture_token" 0
	zero_node_id=$("$CURL" --fail --silent --show-error --max-time 10 \
		-H "Authorization: Bearer $fixture_token" "$garage_endpoint/v2/GetClusterStatus" |
		"$JQ" -er '.nodes | select(length == 1) | .[0].id')
}

run_layout_bootstrap_paths() {
	preexisting_zone=preexisting-zone
	seeded_zone=seeded-zone
	preexisting_capacity=1073741824
	seeded_capacity=9007199254740993

	echo "test-e2e: exercising an authoritative pre-existing GarageLayout"
	"$HELM" uninstall "$E2E_RELEASE" --namespace "$E2E_NAMESPACE" --wait --timeout="${E2E_TIMEOUT_SECONDS}s"
	wait_for_secret_absent "$E2E_NAMESPACE" garage-admin
	reset_garage_to_version_zero
	"$KUBECTL" --kubeconfig="$kubeconfig" apply -f - <<EOF
apiVersion: garage.artisanslopware.github.io/v1alpha1
kind: GarageLayout
metadata:
  name: cluster
spec:
  zone: $preexisting_zone
  capacity: $preexisting_capacity
EOF
	helm_with_values upgrade --install "$E2E_RELEASE" "$chart_package" \
		--namespace "$E2E_NAMESPACE" \
		-f "$work_dir/resources.yaml" \
		--set-string bootstrap.layout.zone=ignored-by-authoritative-cr \
		--set-string bootstrap.layout.capacity=9223372036854775807 \
		--wait \
		--timeout "${E2E_TIMEOUT_SECONDS}s"
	"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" rollout status \
		deployment/"$controller_name" --timeout="${E2E_TIMEOUT_SECONDS}s"
	garage_admin_token=$("$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" get secret garage-admin -o json |
		"$JQ" -er '.data.GARAGE_ADMIN_TOKEN | @base64d')
	wait_for_layout_version "$garage_admin_token" 1
	preexisting_layout=$("$CURL" --fail --silent --show-error --max-time 10 \
		-H "Authorization: Bearer $garage_admin_token" "$garage_endpoint/v2/GetClusterLayout")
	[ "$(printf '%s' "$preexisting_layout" | "$JQ" -er --arg id "$zero_node_id" ".roles[] | select(.id == \$id) | .zone")" = "$preexisting_zone" ] ||
		error "authoritative GarageLayout declaration was not applied"
	wait_for_layout_binding "$zero_node_id"
	"$KUBECTL" --kubeconfig="$kubeconfig" delete garagelayout cluster --wait=false
	"$KUBECTL" --kubeconfig="$kubeconfig" wait --for=delete --timeout="${E2E_TIMEOUT_SECONDS}s" garagelayout/cluster
	preexisting_layout_after_delete=$("$CURL" --fail --silent --show-error --max-time 10 \
		-H "Authorization: Bearer $garage_admin_token" "$garage_endpoint/v2/GetClusterLayout")
	[ "$(printf '%s' "$preexisting_layout_after_delete" | "$JQ" -er --arg id "$zero_node_id" ".roles[] | select(.id == \$id) | .zone")" = "$preexisting_zone" ] ||
		error "Retain deletion removed the authoritative Garage role"
	"$HELM" uninstall "$E2E_RELEASE" --namespace "$E2E_NAMESPACE" --wait --timeout="${E2E_TIMEOUT_SECONDS}s"

	echo "test-e2e: exercising values seeding of a missing GarageLayout"
	reset_garage_to_version_zero
	helm_with_values upgrade --install "$E2E_RELEASE" "$chart_package" \
		--namespace "$E2E_NAMESPACE" \
		-f "$work_dir/resources.yaml" \
		--set-string bootstrap.layout.zone="$seeded_zone" \
		--set-string bootstrap.layout.capacity="$seeded_capacity" \
		--wait \
		--timeout "${E2E_TIMEOUT_SECONDS}s"
	"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" rollout status \
		deployment/"$controller_name" --timeout="${E2E_TIMEOUT_SECONDS}s"
	garage_admin_token=$("$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" get secret garage-admin -o json |
		"$JQ" -er '.data.GARAGE_ADMIN_TOKEN | @base64d')
	wait_for_layout_version "$garage_admin_token" 1
	seeded_layout=$("$CURL" --fail --silent --show-error --max-time 10 \
		-H "Authorization: Bearer $garage_admin_token" "$garage_endpoint/v2/GetClusterLayout")
	[ "$(printf '%s' "$seeded_layout" | "$JQ" -er --arg id "$zero_node_id" ".roles[] | select(.id == \$id) | .zone")" = "$seeded_zone" ] ||
		error "values-seeded Garage role has the wrong zone"
	[ "$(printf '%s' "$seeded_layout" | "$JQ" -er --arg id "$zero_node_id" ".roles[] | select(.id == \$id) | .capacity")" = "$seeded_capacity" ] ||
		error "values-seeded Garage role has the wrong exact capacity"
	wait_for_layout_binding "$zero_node_id"
}

assert_failed_job() {
	"$KUBECTL" -n "$1" wait --for=condition=Failed "job/$2" --timeout=30s
	capture_job_diagnostics "$1" "$2" "$3"
	grep -Fq -- "$4" "$run_artifact_dir/$3-logs.txt" || error "missing expected Job failure in $3"
}

run_fault_injection() {
	fault_namespace=$E2E_NAMESPACE
	fault_release=$E2E_RELEASE
	foreign_token='garage-controller-fault-foreign-token'
	foreign_token_encoded=$(printf '%s' "$foreign_token" | base64 | tr -d '\n')
	phase_namespace=$fault_namespace

	echo "test-e2e: injecting a failed bootstrap"
	"$KUBECTL" --kubeconfig="$kubeconfig" -n "$fault_namespace" create secret generic garage-admin \
		--from-literal=GARAGE_ADMIN_TOKEN="$foreign_token" >/dev/null
	before=$(secret_identity "$fault_namespace")
	ids_before=$(token_ids)
	if helm_with_values upgrade --install "$fault_release" "$chart_package" \
		--namespace "$fault_namespace" \
		--wait \
		--timeout "${E2E_TIMEOUT_SECONDS}s"; then
		error "bootstrap unexpectedly succeeded with a foreign Secret"
	fi
	assert_failed_job "$fault_namespace" garage-operator-bootstrap fault-bootstrap "secret garage-admin already exists and is not owned by this release"
	controller_proxy="/api/v1/namespaces/$fault_namespace/services/http:$controller_name:http/proxy"
	"$KUBECTL" get --raw "$controller_proxy/readyz" >/dev/null
	controller_instance() {
		"$KUBECTL" -n "$fault_namespace" get pods -l "app.kubernetes.io/instance=$fault_release,app.kubernetes.io/name=$controller_name" \
			-o json | "$JQ" -er '.items | select(length == 1) | .[0].status.containerStatuses[0].containerID | select(. != null)'
	}
	waiting_instance=$(controller_instance)
	"$KUBECTL" -n "$fault_namespace" apply -f - <<EOF
apiVersion: garage.artisanslopware.github.io/v1alpha1
kind: GarageBucket
metadata:
  name: awaiting-credential
spec:
  globalAlias: awaiting-credential
  deletionPolicy: Delete
EOF
	assert_no_token_in_file "$run_artifact_dir/fault-bootstrap-logs.txt" "$foreign_token" "$foreign_token_encoded"
	assert_no_token_in_file "$run_artifact_dir/fault-bootstrap-job.txt" "$foreign_token" "$foreign_token_encoded"

	after=$(secret_identity "$fault_namespace")
	ids_after=$(token_ids)
	[ "$before" = "$after" ] && [ "$ids_before" = "$ids_after" ] || error "foreign Secret or token IDs changed"
	"$KUBECTL" --kubeconfig="$kubeconfig" -n "$fault_namespace" delete secret garage-admin >/dev/null

	echo "test-e2e: retrying bootstrap after removing the foreign Secret"
	helm_with_values upgrade --install "$fault_release" "$chart_package" \
		--namespace "$fault_namespace" \
		--wait \
		--timeout "${E2E_TIMEOUT_SECONDS}s"
	"$KUBECTL" --kubeconfig="$kubeconfig" -n "$fault_namespace" rollout status \
		deployment/"$controller_name" --timeout="${E2E_TIMEOUT_SECONDS}s"
	"$KUBECTL" -n "$fault_namespace" wait --for=condition=Ready garagebucket/awaiting-credential --timeout="${E2E_TIMEOUT_SECONDS}s"
	[ "$(controller_instance)" = "$waiting_instance" ] || error "controller restarted during credential publication"
	"$KUBECTL" -n "$fault_namespace" delete garagebucket awaiting-credential --timeout="${E2E_TIMEOUT_SECONDS}s"
	snapshot=$(secret_snapshot "$fault_namespace")
	assert_generated_secret_ownership "$fault_namespace" "$fault_release" "$snapshot"
	before=$(secret_identity "$fault_namespace" "$snapshot")
	fault_generated_token=$(printf '%s' "$snapshot" | "$JQ" -er '.data.GARAGE_ADMIN_TOKEN | @base64d')
	fault_generated_token_encoded=$(printf '%s' "$fault_generated_token" | base64 | tr -d '\n')

	echo "test-e2e: injecting a failed cleanup"
	"$KUBECTL" --kubeconfig="$kubeconfig" apply -f - <<EOF
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicy
metadata:
  name: deny-cleanup
spec:
  matchConstraints:
    resourceRules:
      - apiGroups: [""]
        apiVersions: ["v1"]
        operations: ["DELETE"]
        resources: ["secrets"]
  matchConditions:
    - name: cleanup
      expression: "request.userInfo.username == 'system:serviceaccount:$fault_namespace:garage-operator-bootstrap-cleanup' && request.namespace == '$fault_namespace' && request.name == 'garage-admin'"
  validations:
    - expression: "false"
      reason: Forbidden
      message: "injected cleanup denial"
---
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingAdmissionPolicyBinding
metadata:
  name: deny-cleanup
spec:
  policyName: deny-cleanup
  validationActions: [Deny]
EOF
	if "$HELM" uninstall "$fault_release" --namespace "$fault_namespace" --wait --timeout "${E2E_TIMEOUT_SECONDS}s"; then
		error "cleanup unexpectedly succeeded despite the admission policy"
	fi
	assert_failed_job "$fault_namespace" garage-operator-bootstrap-cleanup fault-cleanup "delete Secret $fault_namespace/garage-admin: HTTP 403"
	assert_no_token_in_file "$run_artifact_dir/fault-cleanup-logs.txt" "$fault_generated_token" "$fault_generated_token_encoded"
	assert_no_token_in_file "$run_artifact_dir/fault-cleanup-job.txt" "$fault_generated_token" "$fault_generated_token_encoded"
	after=$(secret_identity "$fault_namespace")
	[ "$before" = "$after" ] || error "denied cleanup changed Secret"
	[ "$(token_ids)" = "$ids_before" ] || error "cleanup did not restore the original Garage token IDs"
	"$KUBECTL" delete validatingadmissionpolicybinding deny-cleanup
	"$KUBECTL" delete validatingadmissionpolicy deny-cleanup

	echo "test-e2e: retrying cleanup after removing admission denial"
	"$HELM" uninstall "$fault_release" --namespace "$fault_namespace" --wait --timeout "${E2E_TIMEOUT_SECONDS}s"
	wait_for_secret_absent "$fault_namespace" garage-admin
	[ "$(token_ids)" = "$ids_before" ] || error "uninstall did not restore original Garage token IDs"

	echo "test-e2e: verifying finalizer protects admin Secret during accidental deletion"
	helm_with_values upgrade --install "$fault_release" "$chart_package" \
		--namespace "$fault_namespace" \
		--wait \
		--timeout "${E2E_TIMEOUT_SECONDS}s"
	"$KUBECTL" --kubeconfig="$kubeconfig" -n "$fault_namespace" delete secret garage-admin --wait=false >/dev/null
	secret_json=$("$KUBECTL" --kubeconfig="$kubeconfig" -n "$fault_namespace" get secret garage-admin -o json)
	[ "$(printf '%s' "$secret_json" | "$JQ" -er '.metadata.deletionTimestamp != null')" = true ] ||
		error "deleted admin Secret did not enter terminating state"
	printf '%s' "$secret_json" | "$JQ" -e '.metadata.finalizers | index("garage.artisanslopware.github.io/bootstrap-token-cleanup") != null' >/dev/null ||
		error "admin Secret is missing bootstrap-token-cleanup finalizer"
	"$HELM" uninstall "$fault_release" --namespace "$fault_namespace" --wait --timeout "${E2E_TIMEOUT_SECONDS}s"
	wait_for_secret_absent "$fault_namespace" garage-admin
	[ "$(token_ids)" = "$ids_before" ] || error "uninstall after accidental Secret deletion left Garage tokens behind"
}

assert_denied() {
	if answer=$("$KUBECTL" auth can-i --as="$cleanup_subject" "$@"); then
		error "cleanup has unexpected permission: $*"
	else
		[ "$answer" = no ] || error "authorization check failed: $*"
	fi
}

inventory_install_hooks() {
	prefix=$1
	for ns in "$phase_namespace" garage; do
		"$KUBECTL" -n "$ns" get jobs,serviceaccounts,roles,rolebindings \
			-l "app.kubernetes.io/instance=$quota_release" -o name >"$run_artifact_dir/$prefix-$ns.txt"
	done
	"$KUBECTL" get clusterrole,clusterrolebinding \
		-l "app.kubernetes.io/instance=$quota_release" -o name >"$run_artifact_dir/$prefix-cluster.txt"
	for name in serviceaccount/garage-operator-bootstrap role.rbac.authorization.k8s.io/garage-operator-bootstrap-secret rolebinding.rbac.authorization.k8s.io/garage-operator-bootstrap-secret; do
		grep -Fxq "$name" "$run_artifact_dir/$prefix-$phase_namespace.txt" || error "missing $name"
	done
	for kind in role rolebinding; do
		grep -Fxq "$kind.rbac.authorization.k8s.io/garage-operator-bootstrap-garage" "$run_artifact_dir/$prefix-garage.txt" || error "missing Garage $kind"
	done
	for kind in clusterrole clusterrolebinding; do
		grep -Fxq "$kind.rbac.authorization.k8s.io/garage-operator-bootstrap-layout" "$run_artifact_dir/$prefix-cluster.txt" || error "missing cluster $kind"
	done
}

assert_no_bootstrap_rbac() {
	prefix=$1
	for ns in "$phase_namespace" garage; do
		"$KUBECTL" -n "$ns" get jobs,serviceaccounts,roles,rolebindings \
			-l "app.kubernetes.io/instance=$quota_release" -o name >"$run_artifact_dir/$prefix-$ns.txt"
	done
	"$KUBECTL" get clusterrole,clusterrolebinding \
		-l "app.kubernetes.io/instance=$quota_release" -o name >"$run_artifact_dir/$prefix-cluster.txt"
	for name in \
		serviceaccount/garage-operator-bootstrap \
		serviceaccount/garage-operator-bootstrap-cleanup \
		role.rbac.authorization.k8s.io/garage-operator-bootstrap-secret \
		rolebinding.rbac.authorization.k8s.io/garage-operator-bootstrap-secret \
		role.rbac.authorization.k8s.io/garage-operator-bootstrap-cleanup-secret \
		rolebinding.rbac.authorization.k8s.io/garage-operator-bootstrap-cleanup-secret; do
		if grep -Fxq "$name" "$run_artifact_dir/$prefix-$phase_namespace.txt"; then
			error "residual bootstrap RBAC in $phase_namespace: $name"
		fi
	done
	for name in \
		role.rbac.authorization.k8s.io/garage-operator-bootstrap-garage \
		rolebinding.rbac.authorization.k8s.io/garage-operator-bootstrap-garage \
		role.rbac.authorization.k8s.io/garage-operator-bootstrap-cleanup-garage \
		rolebinding.rbac.authorization.k8s.io/garage-operator-bootstrap-cleanup-garage; do
		if grep -Fxq "$name" "$run_artifact_dir/$prefix-garage.txt"; then
			error "residual bootstrap RBAC in garage: $name"
		fi
	done
	for name in \
		clusterrole.rbac.authorization.k8s.io/garage-operator-bootstrap-layout \
		clusterrolebinding.rbac.authorization.k8s.io/garage-operator-bootstrap-layout \
		clusterrole.rbac.authorization.k8s.io/garage-operator-bootstrap-cleanup-layout \
		clusterrolebinding.rbac.authorization.k8s.io/garage-operator-bootstrap-cleanup-layout; do
		if grep -Fxq "$name" "$run_artifact_dir/$prefix-cluster.txt"; then
			error "residual cluster bootstrap RBAC: $name"
		fi
	done
}

run_aborted_install() {
	phase_namespace=$E2E_NAMESPACE
	quota_release=$E2E_RELEASE
	"$KUBECTL" -n "$phase_namespace" create quota reject-jobs --hard=count/jobs.batch=0
	if helm_with_values install "$quota_release" "$chart_package" -n "$phase_namespace" \
		>"$run_artifact_dir/quota-install.txt" 2>&1; then
		error "Job quota allowed install"
	fi
	grep -Fq 'garage-operator-bootstrap' "$run_artifact_dir/quota-install.txt"
	grep -Fq 'exceeded quota: reject-jobs' "$run_artifact_dir/quota-install.txt"
	inventory_install_hooks rejected
	"$KUBECTL" -n "$phase_namespace" delete quota reject-jobs
	helm_with_values template "$quota_release" "$chart_package" -n "$phase_namespace" \
		--show-only templates/bootstrap-rbac.yaml >"$work_dir/rbac.yaml"
	awk 'BEGIN {RS="---"; ORS=""} /helm.sh\/hook: pre-delete/ {print "---", $0}' \
		"$work_dir/rbac.yaml" | "$KUBECTL" create -f -
	cleanup_subject="system:serviceaccount:$phase_namespace:garage-operator-bootstrap-cleanup"
	for verb in get patch delete; do
		"$KUBECTL" auth can-i "$verb" secret/garage-admin -n "$phase_namespace" --as="$cleanup_subject"
	done
	for verb in get create; do
		"$KUBECTL" auth can-i "$verb" pods --subresource=exec -n garage --as="$cleanup_subject"
	done
	assert_denied create pods -n garage
	assert_denied create secrets -n "$phase_namespace"
	assert_denied patch secret/other -n "$phase_namespace"
	assert_denied delete role/other -n garage
	assert_denied delete clusterrole/other

	"$KUBECTL" -n "$phase_namespace" create secret generic garage-admin --from-literal=fixture=value
	"$KUBECTL" -n "$phase_namespace" annotate secret garage-admin \
		"garage.artisanslopware.github.io/bootstrap-release-name=$quota_release" \
		"garage.artisanslopware.github.io/bootstrap-release-namespace=$phase_namespace"
	"$KUBECTL" -n "$phase_namespace" annotate --overwrite secret garage-admin garage.artisanslopware.github.io/bootstrap-release-name=transferred
	before=$(secret_identity "$phase_namespace")
	"$HELM" uninstall "$quota_release" -n "$phase_namespace" --wait --timeout="${E2E_TIMEOUT_SECONDS}s"
	after=$(secret_identity "$phase_namespace")
	[ "$before" = "$after" ] || error "cleanup changed transferred Secret"
	assert_no_bootstrap_rbac residual
}

run_persistence_failure() {
	go test -v ./internal/bootstrap -run '^TestEnsureAdminTokenReportsPersistenceFailure$' -count=1 \
		>"$run_artifact_dir/persistence.txt" 2>&1
	grep -Fq "persist the token in Secret garage-admin" "$run_artifact_dir/persistence.txt"
	for diagnostic in "$run_artifact_dir"/*.txt; do
		assert_no_token_in_file "$diagnostic" "created-id.secret" "Y3JlYXRlZC1pZC5zZWNyZXQ="
	done
}

echo "test-e2e: creating kind cluster $cluster_name with Kubernetes v$KUBERNETES_VERSION"
cluster_created=true
"$KIND" create cluster \
	--name "$cluster_name" \
	--image "kindest/node:v$KUBERNETES_VERSION" \
	--kubeconfig "$kubeconfig" \
	--wait "${E2E_TIMEOUT_SECONDS}s"
export KUBECONFIG="$kubeconfig"

node_arch=$("$KUBECTL" --kubeconfig="$kubeconfig" get nodes -o jsonpath='{.items[0].status.nodeInfo.architecture}')
case "$node_arch" in
	amd64|arm64) ;;
	*) error "unsupported kind node architecture: $node_arch" ;;
esac

if [ -n "$chart_package" ]; then
	image=$E2E_RELEASE_IMAGE
else
	case "$E2E_IMAGE" in
		?*:?*) ;;
		*) error "E2E_IMAGE must include a tag" ;;
	esac

	echo "test-e2e: building and loading $E2E_IMAGE for $node_arch"
	"$MAKE" build GOOS=linux GOARCH="$node_arch"
	"$MAKE" image IMAGE_REPOSITORY="${E2E_IMAGE%:*}" TAG="${E2E_IMAGE##*:}" BINARY_PATH=dist/linux DOCKER_ARCH="$node_arch"

	package_dir="$work_dir/chart"
	mkdir -p "$package_dir"
	"$MAKE" helm-package HELM_OUTPUT_DIR="$package_dir" HELM_APP_VERSION=0.0.0 HELM_CHART_VERSION=0.0.0
	chart_package="$package_dir/garage-controller-0.0.0.tgz"
	[ -f "$chart_package" ] || error "Helm package was not created"
	image=$E2E_IMAGE
fi
# Export a single-platform archive so containerd-backed Docker image stores do not
# include unpulled sibling platform or attestation digests when loading into kind.
docker save --platform "linux/$node_arch" "$image" -o "$work_dir/image.tar"
"$KIND" load image-archive "$work_dir/image.tar" --name "$cluster_name"

echo "test-e2e: deploying Garage v$GARAGE_VERSION"
./scripts/render-garage-fixture.sh testdata/garage/single-node.yaml "$GARAGE_VERSION" |
	"$KUBECTL" --kubeconfig="$kubeconfig" apply -f -
"$KUBECTL" --kubeconfig="$kubeconfig" -n garage rollout status deployment/garage --timeout="${E2E_TIMEOUT_SECONDS}s"

echo "test-e2e: installing the default chart in a Restricted namespace"
phase_namespace=$E2E_RESTRICTED_NAMESPACE
controller_name=$(helm_with_values template "$E2E_RELEASE" "$chart_package" --show-only templates/deployment.yaml |
	"$KUBECTL" create --dry-run=client -f - -o jsonpath='{.metadata.name}')
create_restricted_namespace "$E2E_RESTRICTED_NAMESPACE"
restricted_release=${E2E_RELEASE}-restricted
helm_with_values upgrade --install "$restricted_release" "$chart_package" \
	--namespace "$E2E_RESTRICTED_NAMESPACE" \
	--wait \
	--timeout "${E2E_TIMEOUT_SECONDS}s"
"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_RESTRICTED_NAMESPACE" rollout status \
	deployment/"$controller_name" --timeout="${E2E_TIMEOUT_SECONDS}s"
snapshot=$(secret_snapshot "$E2E_RESTRICTED_NAMESPACE")
assert_generated_secret_ownership "$E2E_RESTRICTED_NAMESPACE" "$restricted_release" "$snapshot"
original_crds=$(crd_identities)
"$KUBECTL" -n "$E2E_RESTRICTED_NAMESPACE" apply -f - <<EOF
apiVersion: garage.artisanslopware.github.io/v1alpha1
kind: GarageBucket
metadata:
  name: retained
spec:
  globalAlias: retained
  deletionPolicy: Delete
EOF
"$KUBECTL" -n "$E2E_RESTRICTED_NAMESPACE" wait --for=condition=Ready garagebucket/retained --timeout="${E2E_TIMEOUT_SECONDS}s"
retained_bucket() {
	"$KUBECTL" -n "$E2E_RESTRICTED_NAMESPACE" get garagebucket retained -o json |
		"$JQ" -ec 'select(.status.bucketID != null) | [.metadata.uid, .spec, .status.bucketID]'
}
original_bucket=$(retained_bucket)
assert_retained() {
	[ "$(crd_identities)" = "$original_crds" ] || error "CRD identities changed after $1"
	[ "$(retained_bucket)" = "$original_bucket" ] || error "bucket identity or binding changed after $1"
}

echo "test-e2e: upgrading a previous schema in place"
mkdir "$work_dir/previous"
tar -xzf "$chart_package" -C "$work_dir/previous"
previous="$work_dir/previous/garage-controller"
bucket_schema="$previous/files/crds/garage.artisanslopware.github.io_garagebuckets.yaml"
sed 's/minLength: 1$/minLength: 0/' "$bucket_schema" > "$bucket_schema.tmp"
mv "$bucket_schema.tmp" "$bucket_schema"
bucket_min_length() {
	"$KUBECTL" get crd garagebuckets.garage.artisanslopware.github.io \
		-o jsonpath='{.spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.globalAlias.minLength}'
}
helm_with_values upgrade "$restricted_release" "$previous" -n "$E2E_RESTRICTED_NAMESPACE" --wait --timeout="${E2E_TIMEOUT_SECONDS}s"
[ "$(bucket_min_length)" = 0 ] || error "previous schema missing"
helm_with_values upgrade "$restricted_release" "$chart_package" -n "$E2E_RESTRICTED_NAMESPACE" --wait --timeout="${E2E_TIMEOUT_SECONDS}s"
[ "$(bucket_min_length)" = 1 ] || error "schema upgrade failed"
assert_retained upgrade

"$KUBECTL" -n "$E2E_RESTRICTED_NAMESPACE" delete secret garage-admin --wait=false >/dev/null
"$HELM" uninstall "$restricted_release" --namespace "$E2E_RESTRICTED_NAMESPACE" --wait --timeout="${E2E_TIMEOUT_SECONDS}s"
wait_for_secret_absent "$E2E_RESTRICTED_NAMESPACE" garage-admin
assert_retained uninstall

echo "test-e2e: verifying field ownership across a GitOps handoff"
helm_with_values template "$restricted_release" "$previous" -n "$E2E_RESTRICTED_NAMESPACE" \
	--show-only templates/crds.yaml > "$work_dir/previous-crds.yaml"
if "$KUBECTL" apply --server-side --field-manager=garage-gitops -f "$work_dir/previous-crds.yaml" \
	>"$work_dir/conflict.log" 2>&1; then
	error "unexpectedly overwrote the Helm-managed schema"
fi
grep -iq conflict "$work_dir/conflict.log" || error "expected an SSA conflict"
[ "$(bucket_min_length)" = 1 ] || error "conflict overwrote the schema"
# Transfer the conflicting field only in the disposable cluster after checking the conflict.
"$KUBECTL" apply --server-side --field-manager=garage-gitops --force-conflicts -f "$work_dir/previous-crds.yaml"
[ "$(bucket_min_length)" = 0 ] || error "schema handoff failed"
assert_retained handoff

echo "test-e2e: repeatedly applying the offline chart over retained CRDs"
"$KUBECTL" -n garage get secret garage-admin -o json |
	"$JQ" '{apiVersion, kind, metadata: {name: .metadata.name}, data}' |
	"$KUBECTL" -n "$E2E_RESTRICTED_NAMESPACE" create -f -
for pass in 1 2; do
	helm_with_values template "$restricted_release" "$chart_package" -n "$E2E_RESTRICTED_NAMESPACE" \
		--set bootstrap.createAdminToken=false > "$work_dir/gitops.yaml"
	"$KUBECTL" -n "$E2E_RESTRICTED_NAMESPACE" apply --server-side --field-manager=garage-gitops -f "$work_dir/gitops.yaml"
	[ "$(bucket_min_length)" = 1 ] || error "GitOps did not upgrade the schema"
	"$KUBECTL" -n "$E2E_RESTRICTED_NAMESPACE" rollout status deployment/"$controller_name" --timeout="${E2E_TIMEOUT_SECONDS}s"
	assert_retained "GitOps apply $pass"
done
helm_with_values template "$restricted_release" "$chart_package" -n "$E2E_RESTRICTED_NAMESPACE" \
	--set bootstrap.createAdminToken=false --set crds.install=false > "$work_dir/workloads.yaml"
"$KUBECTL" -n "$E2E_RESTRICTED_NAMESPACE" delete -f "$work_dir/workloads.yaml" --wait
"$KUBECTL" -n "$E2E_RESTRICTED_NAMESPACE" delete secret garage-admin
helm_with_values upgrade --install "$restricted_release" "$chart_package" \
	--namespace "$E2E_RESTRICTED_NAMESPACE" --wait --timeout="${E2E_TIMEOUT_SECONDS}s"
assert_retained reinstall
"$KUBECTL" -n "$E2E_RESTRICTED_NAMESPACE" delete garagebucket retained --timeout="${E2E_TIMEOUT_SECONDS}s"

echo "test-e2e: removing CRDs on explicit opt-in"
helm_with_values upgrade "$restricted_release" "$chart_package" -n "$E2E_RESTRICTED_NAMESPACE" --set crds.keep=false --wait --timeout="${E2E_TIMEOUT_SECONDS}s"
"$HELM" uninstall "$restricted_release" --namespace "$E2E_RESTRICTED_NAMESPACE" --wait --timeout="${E2E_TIMEOUT_SECONDS}s"
"$KUBECTL" wait --for=delete --timeout="${E2E_TIMEOUT_SECONDS}s" \
	crd/garageaccesskeys.garage.artisanslopware.github.io crd/garagebuckets.garage.artisanslopware.github.io \
	crd/garagebucketpermissions.garage.artisanslopware.github.io crd/garagelayouts.garage.artisanslopware.github.io

phase_namespace=$E2E_NAMESPACE
create_restricted_namespace "$E2E_NAMESPACE"
"$KUBECTL" -n "$E2E_NAMESPACE" create quota controller-resources \
	--hard=requests.cpu=2,requests.memory=1Gi,limits.cpu=2,limits.memory=1Gi
cat >"$work_dir/resources.yaml" <<'EOF'
controller:
  resources: &resources
    requests: {cpu: 10m, memory: 32Mi}
    limits: {cpu: 500m, memory: 192Mi}
bootstrap:
  resources: *resources
EOF
echo "test-e2e: installing the chart"
helm_with_values upgrade --install "$E2E_RELEASE" "$chart_package" \
	--namespace "$E2E_NAMESPACE" \
	-f "$work_dir/resources.yaml" \
	--wait \
	--timeout "${E2E_TIMEOUT_SECONDS}s"
"$KUBECTL" --kubeconfig="$kubeconfig" wait \
	--for=condition=Established \
	--timeout="${E2E_TIMEOUT_SECONDS}s" \
	crd/garageaccesskeys.garage.artisanslopware.github.io crd/garagebuckets.garage.artisanslopware.github.io \
	crd/garagebucketpermissions.garage.artisanslopware.github.io
"$KUBECTL" --kubeconfig="$kubeconfig" wait \
	--for=condition=Established \
	--timeout="${E2E_TIMEOUT_SECONDS}s" \
	crd/garagelayouts.garage.artisanslopware.github.io
"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" rollout status \
	deployment/"$controller_name" --timeout="${E2E_TIMEOUT_SECONDS}s"

secret_json=$("$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" get secret garage-admin -o json)
if ! garage_admin_token=$(printf '%s' "$secret_json" | "$JQ" -er '.data.GARAGE_ADMIN_TOKEN | @base64d'); then
	error "failed to read the generated Garage admin token Secret"
fi
[ -n "$garage_admin_token" ] || error "generated Garage admin token is empty"
assert_generated_secret_ownership "$E2E_NAMESPACE" "$E2E_RELEASE" "$secret_json"

deployed_image=$("$KUBECTL" -n "$E2E_NAMESPACE" get deployment "$controller_name" -o jsonpath='{.spec.template.spec.containers[?(@.name=="controller")].image}')
[ "$deployed_image" = "$image" ] || error "deployment image is $deployed_image, expected $image"

echo "test-e2e: forwarding the Garage Admin API"
start_garage_port_forward

fixture_token=$("$KUBECTL" -n garage get secret garage-admin -o json | "$JQ" -er '.data.GARAGE_ADMIN_TOKEN | @base64d')
get_garage_bucket() {
	global_alias=${1:-$E2E_BUCKET}
	"$CURL" --silent --show-error --max-time 10 \
		--header "Authorization: Bearer $garage_admin_token" \
		"$garage_endpoint/v2/GetBucketInfo?globalAlias=$global_alias"
}

wait_for_bucket_ready() {
	elapsed=0
	while [ "$elapsed" -lt "$E2E_TIMEOUT_SECONDS" ]; do
		bucket_json=$("$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" get garagebucket "$E2E_BUCKET" -o json 2>/dev/null || true)
		ready_status=$(printf '%s' "$bucket_json" | "$JQ" -r '([.status.conditions[]? | select(.type == "Ready") | .status] | last) // empty' 2>/dev/null || true)
		if [ "$ready_status" = True ]; then
			return 0
		fi
		sleep 1
		elapsed=$((elapsed + 1))
	done
	error "timed out waiting for GarageBucket/$E2E_BUCKET to become Ready"
}

wait_for_bucket_absent_from_garage() {
	global_alias=${1:-$E2E_BUCKET}
	elapsed=0
	response_body="$work_dir/bucket-info.json"
	response_code=''
	while [ "$elapsed" -lt "$E2E_TIMEOUT_SECONDS" ]; do
		if response_code=$("$CURL" --silent --show-error --max-time 10 \
			--output "$response_body" --write-out '%{http_code}' \
			--header "Authorization: Bearer $garage_admin_token" \
			"$garage_endpoint/v2/GetBucketInfo?globalAlias=$global_alias" 2>/dev/null) &&
			[ "$response_code" = 404 ] &&
			"$JQ" -e '.code == "NoSuchBucket"' "$response_body" >/dev/null 2>&1; then
			return 0
		fi
		sleep 1
		elapsed=$((elapsed + 1))
	done
	error "timed out waiting for Garage bucket $global_alias to be deleted (last HTTP status $response_code)"
}

wait_for_bucket_conflict() {
	global_alias=$1
	elapsed=0
	while [ "$elapsed" -lt "$E2E_TIMEOUT_SECONDS" ]; do
		bucket_json=$("$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" get garagebucket "$global_alias" -o json 2>/dev/null || true)
		ready_reason=$(printf '%s' "$bucket_json" | "$JQ" -r '([.status.conditions[]? | select(.type == "Ready") | .reason] | last) // empty' 2>/dev/null || true)
		ready_status=$(printf '%s' "$bucket_json" | "$JQ" -r '([.status.conditions[]? | select(.type == "Ready") | .status] | last) // empty' 2>/dev/null || true)
		if [ "$ready_status" = False ] && [ "$ready_reason" = BucketAlreadyExists ]; then
			return 0
		fi
		sleep 1
		elapsed=$((elapsed + 1))
	done
	error "timed out waiting for GarageBucket/$global_alias to report BucketAlreadyExists"
}

run_layout_bootstrap_paths

echo "test-e2e: verifying GarageAccessKey provisioning and cleanup"
"$KUBECTL" -n "$E2E_NAMESPACE" apply -f - <<EOF
apiVersion: garage.artisanslopware.github.io/v1alpha1
kind: GarageAccessKey
metadata:
  name: e2e-key
spec:
  secretName: e2e-s3
EOF
"$KUBECTL" -n "$E2E_NAMESPACE" wait --for=condition=Ready --timeout="${E2E_TIMEOUT_SECONDS}s" garageaccesskey/e2e-key
access_id=$("$KUBECTL" -n "$E2E_NAMESPACE" get garageaccesskey e2e-key -o jsonpath='{.status.accessKeyID}')
[ -n "$access_id" ] || error "missing Garage access key ID"
{
	"$KUBECTL" -n "$E2E_NAMESPACE" get secret e2e-s3 -o json
	"$CURL" --silent --show-error --fail --max-time 10 --header "Authorization: Bearer $garage_admin_token" \
		"$garage_endpoint/v2/GetKeyInfo?id=$access_id&showSecretKey=true"
} | "$JQ" -es '
	(.[0].immutable == true) and (.[0].data.AWS_ACCESS_KEY_ID | @base64d) == .[1].accessKeyId and
	(.[1].secretAccessKey | length > 0) and
	(.[0].data.AWS_SECRET_ACCESS_KEY | @base64d) == .[1].secretAccessKey
' >/dev/null || error "Garage credentials do not match the generated Secret"
echo "test-e2e: creating GarageBucket/$E2E_BUCKET"
"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" apply -f - <<EOF
apiVersion: garage.artisanslopware.github.io/v1alpha1
kind: GarageBucket
metadata:
  name: $E2E_BUCKET
spec:
  globalAlias: $E2E_BUCKET
  deletionPolicy: Delete
EOF
wait_for_bucket_ready

bucket_id=$("$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" get garagebucket "$E2E_BUCKET" -o jsonpath='{.status.bucketID}')
[ -n "$bucket_id" ] || error "GarageBucket status did not report a bucket ID"
api_bucket_id=$(get_garage_bucket | "$JQ" -r '.id')
[ "$api_bucket_id" = "$bucket_id" ] || error "Garage bucket ID = $api_bucket_id, want GarageBucket status ID $bucket_id"

echo "test-e2e: granting and revoking Garage bucket permissions"
"$KUBECTL" -n "$E2E_NAMESPACE" apply -f - <<EOF
apiVersion: garage.artisanslopware.github.io/v1alpha1
kind: GarageBucketPermission
metadata:
  name: e2e-grant
spec:
  bucketRef: $E2E_BUCKET
  accessKeyRef: e2e-key
  permissions:
    read: true
    write: true
EOF
"$KUBECTL" -n "$E2E_NAMESPACE" wait --for=condition=Ready --timeout="${E2E_TIMEOUT_SECONDS}s" garagebucketpermission/e2e-grant
permission_for_key() {
	get_garage_bucket | "$JQ" -c --arg key "$access_id" \
		"[.keys[] | select(.accessKeyId == \$key) | .permissions]"
}
permission_for_key | "$JQ" -e '. == [{"read":true,"write":true,"owner":false}]' >/dev/null ||
	error "unexpected Garage bucket permissions"

echo "test-e2e: reapplying the same chart and checking resource identity"
ids_before=$(token_ids)
admin_before=$(secret_identity "$E2E_NAMESPACE")
helm_with_values upgrade "$E2E_RELEASE" "$chart_package" --reuse-values \
	--namespace "$E2E_NAMESPACE" --wait --timeout="${E2E_TIMEOUT_SECONDS}s"
"$KUBECTL" -n "$E2E_NAMESPACE" rollout status deployment/"$controller_name" --timeout="${E2E_TIMEOUT_SECONDS}s"
[ "$(token_ids)" = "$ids_before" ] || error "Garage token IDs changed on reapply"
[ "$(secret_identity "$E2E_NAMESPACE")" = "$admin_before" ] || error "admin Secret changed on reapply"
[ "$("$KUBECTL" -n "$E2E_NAMESPACE" get garagebucket "$E2E_BUCKET" -o jsonpath='{.status.bucketID}')" = "$bucket_id" ] ||
	error "bucket binding changed on reapply"
[ "$(get_garage_bucket | "$JQ" -er '.id')" = "$bucket_id" ] || error "Garage bucket changed on reapply"
[ "$("$KUBECTL" -n "$E2E_NAMESPACE" get garageaccesskey e2e-key -o jsonpath='{.status.accessKeyID}')" = "$access_id" ] ||
	error "key binding changed on reapply"
permission_for_key | "$JQ" -e '. == [{"read":true,"write":true,"owner":false}]' >/dev/null ||
	error "Garage permissions changed on reapply"
wait_for_layout_version "$garage_admin_token" 1
wait_for_layout_binding "$zero_node_id"

"$KUBECTL" -n "$E2E_NAMESPACE" patch garagebucketpermission e2e-grant --type=merge -p '{"spec":{"permissions":{"write":false}}}'
"$KUBECTL" -n "$E2E_NAMESPACE" wait --for=jsonpath='{.status.owned.write}'=false --timeout="${E2E_TIMEOUT_SECONDS}s" garagebucketpermission/e2e-grant
permission_for_key | "$JQ" -e '. == [{"read":true,"write":false,"owner":false}]' >/dev/null ||
	error "write revocation changed unrelated permissions"
"$KUBECTL" -n "$E2E_NAMESPACE" delete garagebucketpermission e2e-grant --timeout="${E2E_TIMEOUT_SECONDS}s"
permission_for_key | "$JQ" -e '. == []' >/dev/null || error "Garage bucket grant survived deletion"

"$KUBECTL" -n "$E2E_NAMESPACE" delete garageaccesskey e2e-key --timeout="${E2E_TIMEOUT_SECONDS}s"
wait_for_secret_absent "$E2E_NAMESPACE" e2e-s3
"$CURL" --silent --show-error --max-time 10 --header "Authorization: Bearer $garage_admin_token" \
	"$garage_endpoint/v2/GetKeyInfo?id=$access_id" |
	"$JQ" -e '.code == "NoSuchAccessKey"' >/dev/null || error "Garage access key deletion unconfirmed"

conflict_alias=${E2E_BUCKET}-preexisting
echo "test-e2e: rejecting pre-existing Garage bucket $conflict_alias"
conflict_bucket_json=$("$CURL" --fail --silent --show-error --max-time 10 \
	-H "Authorization: Bearer $garage_admin_token" \
	-H 'Content-Type: application/json' \
	-X POST --data "{\"globalAlias\":\"$conflict_alias\"}" \
	"$garage_endpoint/v2/CreateBucket")
conflict_bucket_id=$(printf '%s' "$conflict_bucket_json" | "$JQ" -er '.id')
[ -n "$conflict_bucket_id" ] || error "failed to create pre-existing conflict bucket"
"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" apply -f - <<EOF
apiVersion: garage.artisanslopware.github.io/v1alpha1
kind: GarageBucket
metadata:
  name: $conflict_alias
spec:
  globalAlias: $conflict_alias
  deletionPolicy: Delete
EOF
wait_for_bucket_conflict "$conflict_alias"
conflict_status_bucket_id=$("$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" get garagebucket "$conflict_alias" -o jsonpath='{.status.bucketID}')
[ -z "$conflict_status_bucket_id" ] || error "conflict GarageBucket unexpectedly recorded bucket ID $conflict_status_bucket_id"
"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" delete garagebucket "$conflict_alias" --wait=false
"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" wait \
	--for=delete \
	--timeout="${E2E_TIMEOUT_SECONDS}s" \
	garagebucket/"$conflict_alias"
conflict_api_bucket_id=$(get_garage_bucket "$conflict_alias" | "$JQ" -er '.id')
[ "$conflict_api_bucket_id" = "$conflict_bucket_id" ] || error "pre-existing Garage bucket ID changed: $conflict_api_bucket_id"
"$CURL" --fail --silent --show-error --max-time 10 \
	-H "Authorization: Bearer $garage_admin_token" \
	-X POST "$garage_endpoint/v2/DeleteBucket?id=$conflict_bucket_id" >/dev/null

echo "test-e2e: deleting GarageBucket/$E2E_BUCKET"
"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" delete garagebucket "$E2E_BUCKET" --wait=false
"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_NAMESPACE" wait \
	--for=delete \
	--timeout="${E2E_TIMEOUT_SECONDS}s" \
	garagebucket/"$E2E_BUCKET"
wait_for_bucket_absent_from_garage

echo "test-e2e: uninstalling the chart"
"$HELM" uninstall "$E2E_RELEASE" --namespace "$E2E_NAMESPACE" --wait --timeout "${E2E_TIMEOUT_SECONDS}s"
wait_for_secret_absent "$E2E_NAMESPACE" garage-admin
status=$("$CURL" --silent --show-error --max-time 10 -o /dev/null -w '%{http_code}' \
	-H "Authorization: Bearer $garage_admin_token" "$garage_endpoint/v2/GetClusterStatus")
[ "$status" = 403 ] || [ "$status" = 401 ] || error "saved token returned HTTP $status after uninstall"

echo "test-e2e: installing externally managed Secret mode"
garage_admin_token=$fixture_token
phase_namespace=$E2E_EXTERNAL_NAMESPACE
create_restricted_namespace "$E2E_EXTERNAL_NAMESPACE"
"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_EXTERNAL_NAMESPACE" create secret generic garage-admin \
	--from-literal=GARAGE_ADMIN_TOKEN="$garage_admin_token" >/dev/null
external_before=$(secret_identity "$E2E_EXTERNAL_NAMESPACE")
helm_with_values upgrade --install "$E2E_EXTERNAL_RELEASE" "$chart_package" \
	--namespace "$E2E_EXTERNAL_NAMESPACE" \
	--wait \
	--timeout "${E2E_TIMEOUT_SECONDS}s" \
	--set bootstrap.createAdminToken=false --set crds.install=false
"$KUBECTL" --kubeconfig="$kubeconfig" -n "$E2E_EXTERNAL_NAMESPACE" rollout status \
	deployment/"$controller_name" --timeout="${E2E_TIMEOUT_SECONDS}s"
external_after=$(secret_identity "$E2E_EXTERNAL_NAMESPACE")
[ "$external_before" = "$external_after" ] || error "external Secret changed during install"
"$KUBECTL" -n "$E2E_EXTERNAL_NAMESPACE" apply -f - <<EOF
apiVersion: garage.artisanslopware.github.io/v1alpha1
kind: GarageBucket
metadata:
  name: $E2E_BUCKET
spec:
  globalAlias: $E2E_BUCKET
  deletionPolicy: Delete
EOF
"$KUBECTL" -n "$E2E_EXTERNAL_NAMESPACE" wait --for=condition=Ready "garagebucket/$E2E_BUCKET" --timeout="${E2E_TIMEOUT_SECONDS}s"
"$KUBECTL" -n "$E2E_EXTERNAL_NAMESPACE" delete "garagebucket/$E2E_BUCKET" --timeout="${E2E_TIMEOUT_SECONDS}s"
wait_for_bucket_absent_from_garage
"$HELM" uninstall "$E2E_EXTERNAL_RELEASE" --namespace "$E2E_EXTERNAL_NAMESPACE" --wait --timeout="${E2E_TIMEOUT_SECONDS}s"
external_after=$(secret_identity "$E2E_EXTERNAL_NAMESPACE")
[ "$external_before" = "$external_after" ] || error "external Secret changed during uninstall"

"$KUBECTL" -n "$E2E_NAMESPACE" delete quota controller-resources
main_crds=$(crd_identities)
run_fault_injection
[ "$(crd_identities)" = "$main_crds" ] || error "CRD identities changed during bootstrap recovery"
run_aborted_install
[ "$(crd_identities)" = "$main_crds" ] || error "aborted install removed CRDs"
run_persistence_failure

kubernetes_server_version=$("$KUBECTL" --kubeconfig="$kubeconfig" version -o json | "$JQ" -r '.serverVersion.gitVersion')
garage_server_image=$("$KUBECTL" --kubeconfig="$kubeconfig" -n garage get deployment garage -o jsonpath='{.spec.template.spec.containers[?(@.name=="garage")].image}')
garage_server_version=${garage_server_image##*:}
helm_cli_version=$("$HELM" version --template '{{.Version}}')
[ -n "$kubernetes_server_version" ] || error "Kubernetes server version was not reported"
[ -n "$garage_server_version" ] || error "Garage server version was not reported"
[ -n "$helm_cli_version" ] || error "Helm CLI version was not reported"

printf '%s\n' \
	"KUBERNETES_VERSION=$kubernetes_server_version" \
	"GARAGE_VERSION=$garage_server_version" \
	"HELM_VERSION=$helm_cli_version" >"$E2E_ARTIFACT_DIR/compatibility.env"
echo "test-e2e: passed with Kubernetes $kubernetes_server_version, Garage $garage_server_version, Helm $helm_cli_version"
