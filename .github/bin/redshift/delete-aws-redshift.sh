#!/usr/bin/env bash

set -uo pipefail

REDSHIFT_SCRIPTS_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REDSHIFT_CLUSTER_IDENTIFIER_FILE="${REDSHIFT_SCRIPTS_DIR}/.cluster-identifier"
REDSHIFT_PASSWORD_FILE_PREFIX="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/trino-redshift-cluster-password"

if [[ ! -f "${REDSHIFT_CLUSTER_IDENTIFIER_FILE}" ]]; then
    echo "Missing file ${REDSHIFT_CLUSTER_IDENTIFIER_FILE}"
    exit 0
fi

REDSHIFT_CLUSTER_IDENTIFIER=$(<"${REDSHIFT_CLUSTER_IDENTIFIER_FILE}")
rm -f "${REDSHIFT_PASSWORD_FILE_PREFIX}-${REDSHIFT_CLUSTER_IDENTIFIER}"

request_delete() {
    local output
    if output=$(aws redshift delete-cluster --cluster-identifier "${REDSHIFT_CLUSTER_IDENTIFIER}" --skip-final-cluster-snapshot) && [[ -n "${output}" ]]; then
        rm -f "${REDSHIFT_CLUSTER_IDENTIFIER_FILE}"
        echo "Requested deletion of Amazon Redshift cluster ${REDSHIFT_CLUSTER_IDENTIFIER}"
        return 0
    fi
    return 1
}

read_cluster_status() {
    local err_file status exit_code
    err_file=$(mktemp)
    status=$(aws redshift describe-clusters --cluster-identifier "${REDSHIFT_CLUSTER_IDENTIFIER}" --query 'Clusters[0].ClusterStatus' --output text 2>"${err_file}")
    exit_code=$?
    if [[ "${exit_code}" -ne 0 && "$(<"${err_file}")" == *"ClusterNotFound"* ]]; then
        rm -f "${err_file}"
        CLUSTER_STATUS="not-found"
        return 0
    fi
    rm -f "${err_file}"
    if [[ "${exit_code}" -eq 0 ]]; then
        CLUSTER_STATUS="${status}"
    else
        CLUSTER_STATUS=""
    fi
}

echo "Deleting Amazon Redshift cluster ${REDSHIFT_CLUSTER_IDENTIFIER}"
if request_delete; then
    exit 0
fi

CLUSTER_STATUS=""
read_cluster_status
if [[ "${CLUSTER_STATUS}" == "not-found" ]]; then
    rm -f "${REDSHIFT_CLUSTER_IDENTIFIER_FILE}"
    echo "Amazon Redshift cluster ${REDSHIFT_CLUSTER_IDENTIFIER} does not exist"
    exit 0
fi

if [[ "${CLUSTER_STATUS}" == "available" ]]; then
    if request_delete; then
        exit 0
    fi
elif [[ "${CLUSTER_STATUS}" == "creating" || "${CLUSTER_STATUS}" == "modifying" || "${CLUSTER_STATUS}" == "rebooting" ]]; then
    echo "Amazon Redshift cluster ${REDSHIFT_CLUSTER_IDENTIFIER} is in '${CLUSTER_STATUS}' state; waiting for it to become available before deleting"
    if aws redshift wait cluster-available --cluster-identifier "${REDSHIFT_CLUSTER_IDENTIFIER}" && request_delete; then
        exit 0
    fi
elif [[ "${CLUSTER_STATUS}" == "deleting" ]]; then
    rm -f "${REDSHIFT_CLUSTER_IDENTIFIER_FILE}"
    echo "Amazon Redshift cluster ${REDSHIFT_CLUSTER_IDENTIFIER} is already deleting"
    exit 0
fi

read_cluster_status
echo "WARNING: Failed to delete Amazon Redshift cluster ${REDSHIFT_CLUSTER_IDENTIFIER} (status: ${CLUSTER_STATUS:-unknown})" >&2
exit 0
