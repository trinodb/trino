#!/usr/bin/env bash
# Usage:
#   setup-aws-redshift.sh --create       Create an ephemeral cluster and store its ID and password for --wait.
#   source setup-aws-redshift.sh --wait  Wait for the cluster and export connection variables to the caller.
# The password is passed between steps via a mode-0600 file in RUNNER_TEMP (or TMPDIR).

set -euo pipefail

REDSHIFT_SCRIPTS_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REDSHIFT_CLUSTER_IDENTIFIER_FILE="${REDSHIFT_SCRIPTS_DIR}/.cluster-identifier"
REDSHIFT_PASSWORD_FILE_PREFIX="${RUNNER_TEMP:-${TMPDIR:-/tmp}}/trino-redshift-cluster-password"

MODE="${1:-}"
case "${MODE}" in
    --create|--wait)
        ;;
    *)
        echo "Usage: ${BASH_SOURCE[0]} <--create|--wait>" >&2
        exit 1
        ;;
esac

if [[ "${MODE}" == "--create" ]]; then
    # Redshift requires passwords containing at least a digit, a lower case letter and a upper case letter.
    # Having no warranty that openssl will output a string following the above mentioned password policy,
    # add explicitly the string 'Red1!' to the password
    REDSHIFT_PASSWORD="$(openssl rand -base64 16 | tr -dc 'a-zA-Z0-9')Red1!"
    if [[ -n "${GITHUB_ACTIONS:-}" ]]; then
        echo "::add-mask::${REDSHIFT_PASSWORD}"
    fi

    REDSHIFT_CLUSTER_IDENTIFIER="trino-redshift-ci-cluster-$(openssl rand -hex 8)"
    REDSHIFT_PASSWORD_FILE="${REDSHIFT_PASSWORD_FILE_PREFIX}-${REDSHIFT_CLUSTER_IDENTIFIER}"

    REDSHIFT_CLUSTER_TTL=$(date -u -d "+2 hours" +"%Y-%m-%dT%H:%M:%SZ" 2>/dev/null || date -u -v "+2H" +"%Y-%m-%dT%H:%M:%SZ")

    echo "Creating the Amazon Redshift cluster ${REDSHIFT_CLUSTER_IDENTIFIER} on the region ${AWS_REGION}."
    echo "${REDSHIFT_CLUSTER_IDENTIFIER}" > "${REDSHIFT_CLUSTER_IDENTIFIER_FILE}"
    read -r -a REDSHIFT_IAM_ROLES_ARRAY <<< "${REDSHIFT_IAM_ROLES}"
    REDSHIFT_CREATE_CLUSTER_OUTPUT=$(aws redshift create-cluster \
      --db-name testdb \
      --region "${AWS_REGION}" \
      --node-type ra3.large \
      --number-of-nodes 1 \
      --master-username admin \
      --master-user-password "${REDSHIFT_PASSWORD}" \
      --cluster-identifier "${REDSHIFT_CLUSTER_IDENTIFIER}" \
      --cluster-subnet-group-name "${REDSHIFT_SUBNET_GROUP_NAME}" \
      --cluster-type single-node \
      --vpc-security-group-ids "${REDSHIFT_VPC_SECURITY_GROUP_IDS}" \
      --iam-roles "${REDSHIFT_IAM_ROLES_ARRAY[@]}" \
      --automated-snapshot-retention-period 1 \
      --publicly-accessible \
      --tags Key=cloud,Value=aws Key=environment,Value=test Key=project,Value=trino-redshift "Key=ttl,Value=${REDSHIFT_CLUSTER_TTL}")

    if [[ -z "${REDSHIFT_CREATE_CLUSTER_OUTPUT}" ]]; then
        echo "ERROR: Failed to create Amazon Redshift cluster ${REDSHIFT_CLUSTER_IDENTIFIER}: empty output" >&2
        exit 1
    fi

    rm -f "${REDSHIFT_PASSWORD_FILE}"
    (umask 077 && set -C && printf '%s' "${REDSHIFT_PASSWORD}" > "${REDSHIFT_PASSWORD_FILE}")
    exit 0
fi

if [[ ! -f "${REDSHIFT_CLUSTER_IDENTIFIER_FILE}" ]]; then
    echo "ERROR: Missing file ${REDSHIFT_CLUSTER_IDENTIFIER_FILE}" >&2
    exit 1
fi
REDSHIFT_CLUSTER_IDENTIFIER=$(<"${REDSHIFT_CLUSTER_IDENTIFIER_FILE}")
REDSHIFT_PASSWORD_FILE="${REDSHIFT_PASSWORD_FILE_PREFIX}-${REDSHIFT_CLUSTER_IDENTIFIER}"
if [[ ! -f "${REDSHIFT_PASSWORD_FILE}" ]]; then
    echo "ERROR: Missing Redshift password file ${REDSHIFT_PASSWORD_FILE}" >&2
    exit 1
fi
REDSHIFT_PASSWORD=$(<"${REDSHIFT_PASSWORD_FILE}")
rm -f "${REDSHIFT_PASSWORD_FILE}"

echo "Waiting for the Amazon Redshift cluster ${REDSHIFT_CLUSTER_IDENTIFIER} on the region ${AWS_REGION} to be available."

# Wait for the cluster to become available
aws redshift wait cluster-available \
  --cluster-identifier "${REDSHIFT_CLUSTER_IDENTIFIER}"

echo "The Amazon Redshift cluster ${REDSHIFT_CLUSTER_IDENTIFIER} on the region ${AWS_REGION} reports available status."

REDSHIFT_CLUSTER_DESCRIPTION=$(aws redshift describe-clusters --cluster-identifier "${REDSHIFT_CLUSTER_IDENTIFIER}")

REDSHIFT_ENDPOINT=$(echo "${REDSHIFT_CLUSTER_DESCRIPTION}" | jq -r '.Clusters[0].Endpoint.Address')
REDSHIFT_PORT=$(echo "${REDSHIFT_CLUSTER_DESCRIPTION}" | jq -r '.Clusters[0].Endpoint.Port')
REDSHIFT_CLUSTER_DATABASE_NAME=$(echo "${REDSHIFT_CLUSTER_DESCRIPTION}" | jq -r '.Clusters[0].DBName')
REDSHIFT_USER=$(echo "${REDSHIFT_CLUSTER_DESCRIPTION}" | jq -r '.Clusters[0].MasterUsername')
export REDSHIFT_ENDPOINT REDSHIFT_PORT REDSHIFT_CLUSTER_DATABASE_NAME REDSHIFT_USER REDSHIFT_PASSWORD

# The AWS API status "available" doesn't guarantee the endpoint is accepting connections yet.
# Poll the actual TCP port until Redshift is truly ready.
echo "Waiting for the Redshift endpoint ${REDSHIFT_ENDPOINT}:${REDSHIFT_PORT} to accept connections..."
MAX_RETRIES=30
RETRY_INTERVAL_SECONDS=10
for ((i=1; i<=MAX_RETRIES; i++)); do
    if nc -z -w 5 "${REDSHIFT_ENDPOINT}" "${REDSHIFT_PORT}" 2>/dev/null; then
        echo "The Amazon Redshift cluster ${REDSHIFT_CLUSTER_IDENTIFIER} on the region ${AWS_REGION} is accepting connections."
        break
    fi
    if [ "$i" -eq "$MAX_RETRIES" ]; then
        echo "ERROR: Redshift endpoint ${REDSHIFT_ENDPOINT}:${REDSHIFT_PORT} did not become reachable after $((MAX_RETRIES * RETRY_INTERVAL_SECONDS)) seconds."
        exit 1
    fi
    echo "  Attempt ${i}/${MAX_RETRIES}: endpoint not ready yet, retrying in ${RETRY_INTERVAL_SECONDS}s..."
    sleep ${RETRY_INTERVAL_SECONDS}
done
