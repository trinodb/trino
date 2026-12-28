#!/usr/bin/env bash

set -euo pipefail

usage() {
    cat <<'EOF'
Usage: .github/bin/check-changed.sh [options]

Run fast, changed-files-scoped static checks (airstyle, checkstyle, incremental
Error Prone, and optionally full module verify) without wiping target/.

Options:
  --base <ref>    Git ref to diff against (default: merge-base with upstream/master,
                  origin/master, or master; falls back to HEAD)
  --format        Run airstyle:format instead of airstyle:check
  --no-errorprone Skip incremental Error Prone compilation
  --verify        Also run `verify -DskipTests -P ci` on changed modules (with
                  airstyle and checkstyle scoped to changed files)
  --online        Allow Maven online dependency checks (default: offline `-o`)
  -h, --help      Show this help message
EOF
}

BASE_REF=""
FORMAT=false
RUN_ERRORPRONE=true
RUN_VERIFY=false
OFFLINE_FLAG="-o"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --base)
            BASE_REF="${2:?--base requires a git ref}"
            shift 2
            ;;
        --format)
            FORMAT=true
            shift
            ;;
        --no-errorprone)
            RUN_ERRORPRONE=false
            shift
            ;;
        --verify)
            RUN_VERIFY=true
            shift
            ;;
        --online)
            OFFLINE_FLAG=""
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

REPO_ROOT="$(git rev-parse --show-toplevel)"
cd "$REPO_ROOT"

if [[ -n "$BASE_REF" ]]; then
    MERGE_BASE="$(git merge-base "$BASE_REF" HEAD)"
else
    MERGE_BASE=""
    for candidate in upstream/master origin/master master; do
        if git rev-parse --verify --quiet "$candidate" >/dev/null 2>&1; then
            MERGE_BASE="$(git merge-base "$candidate" HEAD)"
            break
        fi
    done
    if [[ -z "$MERGE_BASE" ]]; then
        MERGE_BASE="HEAD"
    fi
fi

MVN="mvnd"
if ! command -v mvnd >/dev/null 2>&1; then
    MVN="./mvnw"
fi

# Collect changed and untracked files (excluding deleted files)
CHANGED_FILES=()
while IFS= read -r file; do
    if [[ -n "$file" && -f "$file" ]]; then
        CHANGED_FILES+=("$file")
    fi
done < <(
    {
        git diff --name-only --diff-filter=ACMRT "$MERGE_BASE"
        git ls-files --others --exclude-standard
    } | sort -u
)

if [[ ${#CHANGED_FILES[@]} -eq 0 ]]; then
    echo "No changed files found relative to $MERGE_BASE."
    exit 0
fi

# Group changed Java files and pom.xml files by their owning Maven module
JAVA_FILES=()
POM_MODULES=()
ALL_MODULES=()

find_module_for_file() {
    local dir
    dir="$(dirname "$1")"
    while [[ "$dir" != "." && "$dir" != "/" ]]; do
        if [[ -f "$dir/pom.xml" ]]; then
            echo "$dir"
            return 0
        fi
        dir="$(dirname "$dir")"
    done
    echo "."
}

for file in "${CHANGED_FILES[@]}"; do
    mod="$(find_module_for_file "$file")"
    if [[ "$file" == *.java ]]; then
        JAVA_FILES+=("$file")
        if [[ "$mod" != "." ]]; then
            ALL_MODULES+=("$mod")
        fi
    elif [[ "$(basename "$file")" == "pom.xml" ]]; then
        POM_MODULES+=("$mod")
        if [[ "$mod" != "." ]]; then
            ALL_MODULES+=("$mod")
        fi
    fi
done

UNIQUE_MODULES=()
if [[ ${#ALL_MODULES[@]} -gt 0 ]]; then
    while IFS= read -r m; do
        [[ -n "$m" ]] && UNIQUE_MODULES+=("$m")
    done < <(printf '%s\n' "${ALL_MODULES[@]}" | sort -u)
fi

UNIQUE_POM_MODULES=()
if [[ ${#POM_MODULES[@]} -gt 0 ]]; then
    while IFS= read -r m; do
        [[ -n "$m" ]] && UNIQUE_POM_MODULES+=("$m")
    done < <(printf '%s\n' "${POM_MODULES[@]}" | sort -u)
fi

MVN_ARGS=()
if [[ -n "$OFFLINE_FLAG" ]]; then
    MVN_ARGS+=("$OFFLINE_FLAG")
fi

# 1. Verify pom.xml ordering if any pom.xml changed
if [[ ${#UNIQUE_POM_MODULES[@]} -gt 0 ]]; then
    echo "==> Checking pom.xml sorting (${#UNIQUE_POM_MODULES[@]} module(s))"
    for pmod in "${UNIQUE_POM_MODULES[@]}"; do
        if [[ "$pmod" == "." ]]; then
            "$MVN" "${MVN_ARGS[@]}" -N sortpom:verify
        else
            "$MVN" "${MVN_ARGS[@]}" -f "$pmod/pom.xml" sortpom:verify
        fi
    done
fi

if [[ ${#JAVA_FILES[@]} -eq 0 ]]; then
    echo "No changed Java files found."
    exit 0
fi

AIRSTYLE_GOAL="airstyle:check"
if [[ "$FORMAT" == "true" ]]; then
    AIRSTYLE_GOAL="airstyle:format"
fi

# 2. Run scoped airstyle and checkstyle per changed module
for mod in "${UNIQUE_MODULES[@]}"; do
    MOD_INCLUDES=()
    for file in "${JAVA_FILES[@]}"; do
        if [[ "$file" == "$mod/"* ]]; then
            rel="${file#"$mod/"}"
            # Strip src/{main,test}/java/ prefix for checkstyle/airstyle Ant-style patterns
            rel="${rel#src/main/java/}"
            rel="${rel#src/test/java/}"
            MOD_INCLUDES+=("$rel")
        fi
    done

    if [[ ${#MOD_INCLUDES[@]} -eq 0 ]]; then
        continue
    fi

    INCLUDES_CSV="$(IFS=,; echo "${MOD_INCLUDES[*]}")"
    echo "==> Running $AIRSTYLE_GOAL and checkstyle:check on $mod (${#MOD_INCLUDES[@]} file(s))"
    "$MVN" "${MVN_ARGS[@]}" -f "$mod/pom.xml" \
        "$AIRSTYLE_GOAL" checkstyle:check \
        "-Dairstyle.includes=$INCLUDES_CSV" \
        "-Dcheckstyle.includes=$INCLUDES_CSV"
done

MODULES_CSV="$(IFS=,; echo "${UNIQUE_MODULES[*]}")"

# 3. Run incremental Error Prone on changed Java files without wiping target/
if [[ "$RUN_ERRORPRONE" == "true" && -n "$MODULES_CSV" ]]; then
    echo "==> Running incremental Error Prone on ${#JAVA_FILES[@]} changed file(s) across $MODULES_CSV"
    # Update mtimes on changed .java files so javac recompiles them with Error Prone
    # even if they were already compiled without -P errorprone-compiler
    touch "${JAVA_FILES[@]}"
    "$MVN" "${MVN_ARGS[@]}" test-compile \
        -Dair.check.skip-all=true \
        -Dmaven.compiler.useIncrementalCompilation=false \
        -P errorprone-compiler \
        -pl "$MODULES_CSV"
fi

# 4. Optional full module verify (enforcer, license, dependency, duplicate-finder, modernizer, javadoc)
if [[ "$RUN_VERIFY" == "true" && -n "$MODULES_CSV" ]]; then
    ALL_INCLUDES=()
    for file in "${JAVA_FILES[@]}"; do
        rel="${file#*/src/main/java/}"
        rel="${rel#*/src/test/java/}"
        ALL_INCLUDES+=("**/$rel")
    done
    ALL_INCLUDES_CSV="$(IFS=,; echo "${ALL_INCLUDES[*]}")"
    echo "==> Running verify -DskipTests -P ci on $MODULES_CSV (scoped airstyle/checkstyle)"
    "$MVN" "${MVN_ARGS[@]}" verify -DskipTests -P ci \
        -Dmaven.compiler.useIncrementalCompilation=false \
        "-Dairstyle.includes=$ALL_INCLUDES_CSV" \
        "-Dcheckstyle.includes=$ALL_INCLUDES_CSV" \
        -pl "$MODULES_CSV"
fi
