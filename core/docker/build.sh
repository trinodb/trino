#!/usr/bin/env bash

set -euo pipefail

usage() {
    cat <<EOF 1>&2
Usage: $0 [-h] [-a <ARCHITECTURES>] [-r <VERSION>] [options]
Builds the Trino Docker image

-h                   Display help
-a                   Build the specified comma-separated architectures, defaults to amd64,arm64
-p                   Use the specified server package (artifact id), for example: trino-server (default), trino-server-core
-t                   Image tag prefix, defaults to trino
-r                   Build the specified Trino release version, downloads all required artifacts
-j                   Build the Trino release with specified JDK distribution
-x                   Skip image tests
--base-only          Build only the base stage (OS, JDK, utilities, jvmkill)
--base-image <image> Build the final stage on a prebuilt base image
--keep-plugins <csv> Keep only the specified comma-separated plugins in the server image
--exact-tag <tag>    Exact Docker image tag (requires a single architecture)
--no-pull            Do not pass --pull to docker build
EOF
}

validate_opt_value() {
    local opt="$1"
    local val="$2"
    if [[ -z "${val}" || "${val}" == -* ]]; then
        echo "Missing or invalid value for ${opt}${val:+: ${val}}" >&2
        usage
        exit 1
    fi
}

# Retrieve the script directory.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
cd "${SCRIPT_DIR}" || exit 2

SOURCE_DIR="${SCRIPT_DIR}/../.."

SUPPORTED_ARCHITECTURES=(amd64 arm64)
ARCHITECTURES=("${SUPPORTED_ARCHITECTURES[@]}")
TRINO_VERSION=
TAG_PREFIX=trino
EXACT_TAG=
SERVER_ARTIFACT=trino-server
SKIP_TESTS=false
BASE_ONLY=false
BASE_IMAGE=
KEEP_PLUGINS=
PULL=true

while getopts ":a:hr:p:t:j:x-:" o; do
    case "${o}" in
        a)
            validate_opt_value "-a" "${OPTARG}"
            IFS=, read -ra ARCH_ARG <<< "${OPTARG}"
            for arch in "${ARCH_ARG[@]}"; do
                if [[ " ${SUPPORTED_ARCHITECTURES[*]} " != *" ${arch} "* ]]; then
                    echo "Unsupported architecture: ${arch}" >&2
                    usage
                    exit 1
                fi
            done
            ARCHITECTURES=("${ARCH_ARG[@]}")
            ;;
        r)
            validate_opt_value "-r" "${OPTARG}"
            TRINO_VERSION="${OPTARG}"
            ;;
        p)
            validate_opt_value "-p" "${OPTARG}"
            SERVER_ARTIFACT="${OPTARG}"
            ;;
        t)
            validate_opt_value "-t" "${OPTARG}"
            TAG_PREFIX="${OPTARG}"
            ;;
        h)
            usage
            exit 0
            ;;
        j)
            validate_opt_value "-j" "${OPTARG}"
            JDK_RELEASE="${OPTARG}"
            ;;
        x)
            SKIP_TESTS=true
            ;;
        -)
            case "${OPTARG}" in
                help)
                    usage
                    exit 0
                    ;;
                base-only)
                    BASE_ONLY=true
                    ;;
                no-pull)
                    PULL=false
                    ;;
                base-image|keep-plugins|exact-tag)
                    val=""
                    if [[ ${OPTIND} -le $# ]]; then
                        val="${!OPTIND}"
                    fi
                    validate_opt_value "--${OPTARG}" "${val}"
                    case "${OPTARG}" in
                        base-image) BASE_IMAGE="${val}" ;;
                        keep-plugins) KEEP_PLUGINS="${val}" ;;
                        exact-tag) EXACT_TAG="${val}" ;;
                    esac
                    OPTIND=$((OPTIND + 1))
                    ;;
                *)
                    echo "Unknown option: --${OPTARG}" >&2
                    usage
                    exit 1
                    ;;
            esac
            ;;
        :)
            echo "Missing value for -${OPTARG}" >&2
            usage
            exit 1
            ;;
        \?)
            echo "Unknown option: -${OPTARG}" >&2
            usage
            exit 1
            ;;
    esac
done
shift $((OPTIND - 1))

if [[ "${BASE_ONLY}" == "true" ]]; then
    if [[ -n "${BASE_IMAGE}" || -n "${KEEP_PLUGINS}" || -n "${TRINO_VERSION}" ]]; then
        echo "--base-only cannot be combined with --base-image, --keep-plugins, or -r" >&2
        exit 1
    fi
fi

if [[ -n "${EXACT_TAG}" && ${#ARCHITECTURES[@]} -ne 1 ]]; then
    echo "--exact-tag requires a single architecture, got: ${ARCHITECTURES[*]}" >&2
    exit 1
fi

function check_environment() {
    if [[ "${SKIP_TESTS}" != "true" && "${BASE_ONLY}" != "true" ]]; then
        if ! command -v jq &> /dev/null; then
            echo >&2 "Please install jq"
            exit 1
        fi
    fi
}

function read_corretto_release() {
    local release
    release=$(sed -n '/<corretto\.release>/{s/.*<corretto\.release>\(.*\)<\/corretto\.release>.*/\1/p;q;}' "${SOURCE_DIR}/pom.xml")
    if [[ -z "${release}" ]]; then
        echo "Failed to read corretto.release from pom.xml" >&2
        return 1
    fi
    echo "${release}"
}

function corretto_download_uri() {
    local release="${1}"
    local arch

    case "${2}" in
        arm64) arch=aarch64 ;;
        amd64) arch=x64 ;;
        *)
            echo "Unsupported architecture: ${2}" >&2
            return 1
            ;;
    esac

    echo "https://corretto.aws/downloads/resources/${release}/amazon-corretto-${release}-linux-${arch}.tar.gz"
}

check_environment

CORRETTO_RELEASE=
if [[ -z "${BASE_IMAGE}" ]]; then
    CORRETTO_RELEASE="$(read_corretto_release)"
fi

if [[ "${BASE_ONLY}" == "true" ]]; then
    for arch in "${ARCHITECTURES[@]}"; do
        image_tag="${EXACT_TAG:-${TAG_PREFIX}-base:${CORRETTO_RELEASE}-${arch}}"
        JDK_DOWNLOAD_LINK="$(corretto_download_uri "${CORRETTO_RELEASE}" "${arch}")"
        echo "🫙  Building the base image ${image_tag} for ${arch} with JDK ${JDK_DOWNLOAD_LINK}"
        build_args=(
            --progress=plain
            --target base
            --build-arg JDK_VERSION="${CORRETTO_RELEASE}"
            --build-arg JDK_DOWNLOAD_LINK="${JDK_DOWNLOAD_LINK}"
            --platform "linux/${arch}"
            -t "${image_tag}"
        )
        if [[ "${PULL}" == "true" ]]; then
            build_args+=(--pull)
        fi
        docker build . "${build_args[@]}"
    done
    exit 0
fi

if [ -n "$TRINO_VERSION" ]; then
    echo "🎣 Downloading server and client artifacts for release version ${TRINO_VERSION}"
    for artifactId in "io.trino:${SERVER_ARTIFACT}:${TRINO_VERSION}:tar.gz" io.trino:trino-cli:"${TRINO_VERSION}":jar:executable; do
        "${SOURCE_DIR}/mvnw" -C dependency:get -Dtransitive=false -Dartifact="$artifactId"
    done
    local_repo=$("${SOURCE_DIR}/mvnw" -B help:evaluate -Dexpression=settings.localRepository -q -DforceStdout --raw-streams)
    trino_server="$local_repo/io/trino/${SERVER_ARTIFACT}/${TRINO_VERSION}/${SERVER_ARTIFACT}-${TRINO_VERSION}.tar.gz"
    trino_client="$local_repo/io/trino/trino-cli/${TRINO_VERSION}/trino-cli-${TRINO_VERSION}-executable.jar"
elif [ -n "${EXACT_TAG}" ]; then
    shopt -s nullglob
    server_glob="${SOURCE_DIR}/core/${SERVER_ARTIFACT}/target/${SERVER_ARTIFACT}-*.tar.gz"
    server_tarballs=("${SOURCE_DIR}/core/${SERVER_ARTIFACT}/target/${SERVER_ARTIFACT}"-*.tar.gz)
    cli_glob="${SOURCE_DIR}/client/trino-cli/target/trino-cli-*-executable.jar"
    cli_jars=("${SOURCE_DIR}/client/trino-cli/target/trino-cli-"*-executable.jar)
    shopt -u nullglob
    if [[ ${#server_tarballs[@]} -ne 1 ]]; then
        echo "Expected 1 server tarball matching ${server_glob}, found ${#server_tarballs[@]}: ${server_tarballs[*]:-(none)}" >&2
        exit 1
    fi
    if [[ ${#cli_jars[@]} -ne 1 ]]; then
        echo "Expected 1 CLI jar matching ${cli_glob}, found ${#cli_jars[@]}: ${cli_jars[*]:-(none)}" >&2
        exit 1
    fi
    trino_server="${server_tarballs[0]}"
    trino_client="${cli_jars[0]}"
    echo "🎯 Using locally built artifacts ${trino_server} and ${trino_client}"
else
    TRINO_VERSION=$("${SOURCE_DIR}/mvnw" -f "${SOURCE_DIR}/pom.xml" --quiet help:evaluate -Dexpression=project.version -DforceStdout --raw-streams)
    echo "🎯 Using currently built artifacts from the core/${SERVER_ARTIFACT} and client/trino-cli modules and version ${TRINO_VERSION}"
    trino_server="${SOURCE_DIR}/core/${SERVER_ARTIFACT}/target/${SERVER_ARTIFACT}-${TRINO_VERSION}.tar.gz"
    trino_client="${SOURCE_DIR}/client/trino-cli/target/trino-cli-${TRINO_VERSION}-executable.jar"
fi

echo "🧱 Preparing the image build context directory"
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT

tar -C "${WORK_DIR}" -xzf "${trino_server}"
if [ -n "${TRINO_VERSION}" ]; then
    mv "${WORK_DIR}/${SERVER_ARTIFACT}-${TRINO_VERSION}" "${WORK_DIR}/trino-server"
else
    shopt -s nullglob
    extracted_dirs=("${WORK_DIR}/${SERVER_ARTIFACT}"-*)
    shopt -u nullglob
    if [[ ${#extracted_dirs[@]} -ne 1 ]]; then
        echo "Expected 1 extracted directory matching ${WORK_DIR}/${SERVER_ARTIFACT}-*, found ${#extracted_dirs[@]}: ${extracted_dirs[*]:-(none)}" >&2
        exit 1
    fi
    mv "${extracted_dirs[0]}" "${WORK_DIR}/trino-server"
fi

# Full extraction precedes plugin deletion so cross-plugin tar hardlinks remain intact.
if [[ -n "${KEEP_PLUGINS}" ]]; then
    keep_padded=",${KEEP_PLUGINS},"
    kept=0
    removed=0
    for entry in "${WORK_DIR}/trino-server/plugin"/*; do
        [[ -e "${entry}" ]] || continue
        name="$(basename "${entry}")"
        if [[ "${keep_padded}" == *",${name},"* ]]; then
            kept=$((kept + 1))
        else
            rm -rf "${entry}"
            removed=$((removed + 1))
        fi
    done
    missing=()
    IFS=, read -ra requested_plugins <<< "${KEEP_PLUGINS}"
    for plugin in "${requested_plugins[@]}"; do
        if [[ -z "${plugin}" || ! -e "${WORK_DIR}/trino-server/plugin/${plugin}" ]]; then
            missing+=("${plugin:-<empty>}")
        fi
    done
    if [[ ${#missing[@]} -gt 0 ]]; then
        echo "Requested plugin(s) not found in server tarball: ${missing[*]}" >&2
        exit 1
    fi
    echo "Kept ${kept} plugins (${KEEP_PLUGINS}), pruned ${removed} unused plugins"
fi

cp "${trino_client}" "${WORK_DIR}/trino-cli.jar"
chmod +x "${WORK_DIR}/trino-cli.jar"
cp -R bin "${WORK_DIR}/trino-server"
cp -R default "${WORK_DIR}/"
if [ "${SERVER_ARTIFACT}" != "trino-server" ]; then
    rm -rf "${WORK_DIR}"/default/etc/catalog/*.properties
fi

for arch in "${ARCHITECTURES[@]}"; do
    image_tag="${EXACT_TAG:-${TAG_PREFIX}:${TRINO_VERSION}-${arch}}"
    build_args=(
        --progress=plain
        --build-arg ARCH="${arch}"
        --platform "linux/${arch}"
        -f Dockerfile
        -t "${image_tag}"
    )
    if [[ -n "${BASE_IMAGE}" ]]; then
        echo "🫙  Building the image ${image_tag} for ${arch} on prebuilt base ${BASE_IMAGE}"
        build_args+=(--build-arg RUNTIME_BASE="${BASE_IMAGE}")
    else
        JDK_DOWNLOAD_LINK="$(corretto_download_uri "${CORRETTO_RELEASE}" "${arch}")"
        echo "🫙  Building the image ${image_tag} for ${arch} with JDK ${JDK_DOWNLOAD_LINK}"
        if [[ "${PULL}" == "true" ]]; then
            build_args+=(--pull)
        fi
        build_args+=(
            --build-arg JDK_VERSION="${CORRETTO_RELEASE}"
            --build-arg JDK_DOWNLOAD_LINK="${JDK_DOWNLOAD_LINK}"
        )
    fi
    docker build "${WORK_DIR}" "${build_args[@]}"
done

echo "🧹 Cleaning up the build context directory"
rm -rf "${WORK_DIR}"
trap - EXIT

echo -n "🏃 Testing built images"
if [[ "${SKIP_TESTS}" == "true" ]]; then
    echo " (skipped)"
else
    echo
    source container-test.sh
    for arch in "${ARCHITECTURES[@]}"; do
        image_tag="${EXACT_TAG:-${TAG_PREFIX}:${TRINO_VERSION}-${arch}}"
        test_container "${image_tag}" "linux/${arch}"
        docker image inspect -f '🚀 Built {{.RepoTags}} {{.Id}}' "${image_tag}"
    done
fi
