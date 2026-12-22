#!/usr/bin/env bash
set -euo pipefail

chart=$1
yq=$2
operator_namespace=operator-test

assert_coo_writer_rbac() {
	local monitoring_namespace=$1
	shift

	echo "Checking COO writer RBAC in ${monitoring_namespace}"
	helm template odh-observability "$chart" \
		--namespace "$operator_namespace" --set "operatorNamespace=$operator_namespace" "$@" |
		"$yq" eval -o=json -I=0 '.' - |
		jq -es --arg operator "$operator_namespace" --arg monitoring "$monitoring_namespace" '
            "authorization.observability.openshift.io" as $group |
            "odh-observability-coo-writer" as $name |
            map(select(.metadata.name == $name and .kind == "Role")) as $roles |
            map(select(.kind == "RoleBinding" and .roleRef.name == $name)) as $bindings |
            ($roles | length == 1) and
            ($bindings | length == 1) and
            ($roles[0].metadata.namespace == $monitoring) and
            ($bindings[0].metadata.namespace == $monitoring) and
            ($bindings[0].roleRef == {apiGroup: "rbac.authorization.k8s.io", kind: "Role", name: $name}) and
            ($bindings[0].subjects == [{kind: "ServiceAccount", name: "odh-observability", namespace: $operator}]) and
            ($roles[0].rules | map(.resources |= sort | .verbs |= sort) | sort_by(.resources[0])) == [
                {
                    apiGroups: [$group],
                    resources: ["monitoringstacks", "perses", "persesdashboards", "persesdatasources", "servicemonitors"],
                    verbs: ["create", "delete", "update"]
                },
                {
                    apiGroups: [$group],
                    resources: ["servicemonitors/bearertokenfile"],
                    verbs: ["create", "update"]
                }
            ] and
            (all(.[] | select(.kind == "ClusterRole") | .rules[]?; (.apiGroups | index($group)) == null))
        '
}

assert_coo_writer_rbac "$operator_namespace"
assert_coo_writer_rbac monitoring-test --set monitoringNamespace=monitoring-test
