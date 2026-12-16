#!/usr/bin/env bash
# Runs the default fault-tolerant test profile in a loop until a run hangs, then collects diagnostics.

set -euo pipefail

module=testing/trino-faulttolerant-tests
budget_minutes=${REPRO_BUDGET_MINUTES:-300}
hang_minutes=${REPRO_HANG_MINUTES:-20}
dump_wait_minutes=${REPRO_DUMP_WAIT_MINUTES:-15}
iteration_minutes=$((hang_minutes + dump_wait_minutes + 5))
logs="${PWD}/logs"

mkdir -p "${logs}"
deadline=$((SECONDS + budget_minutes * 60))
iteration=0
failed=0

collect_diagnostics() {
    for pid in $(jps -l | awk '/surefire/ {print $1}'); do
        echo "Collecting thread and heap dumps of surefire JVM ${pid}"
        jcmd "${pid}" Thread.print -l > "${logs}/threads-${pid}-1.txt" || true
        sleep 30
        jcmd "${pid}" Thread.print -l > "${logs}/threads-${pid}-2.txt" || true
        jcmd "${pid}" GC.heap_dump "${logs}/heap-${pid}.hprof" || true
    done
    gzip "${logs}"/*.hprof || true
}

while ((SECONDS + iteration_minutes * 60 < deadline)); do
    iteration=$((iteration + 1))
    log="${logs}/iteration-${iteration}.log"
    start=${SECONDS}
    # shellcheck disable=SC2086
    $MAVEN test ${MAVEN_TEST} -pl "${module}" -P default > "${log}" 2>&1 &
    maven_pid=$!

    while kill -0 "${maven_pid}" 2> /dev/null; do
        if ((SECONDS - start > hang_minutes * 60)); then
            echo "::error::Iteration ${iteration} did not finish in ${hang_minutes} minutes"
            # stalled schedulers repeat their debug info every 10 minutes, so wait for a dump taken during the hang
            dumps=$(grep -c 'Node allocator debug info END' "${log}" || true)
            wait_deadline=$((SECONDS + dump_wait_minutes * 60))
            until (($(grep -c 'Node allocator debug info END' "${log}" || true) > dumps)) || ((SECONDS > wait_deadline)); do
                sleep 15
            done
            collect_diagnostics
            kill "${maven_pid}" || true
            echo "Scheduler stall reports:"
            grep -E 'Scheduler debug info for .* START' "${log}" | head -100 || true
            echo "Node allocator debug info:"
            awk '/Node allocator debug info START/,/Node allocator debug info END/' "${log}" | head -5000 || true
            cp -r "${module}/target/surefire-reports" "${logs}/iteration-${iteration}-surefire-reports" || true
            exit 1
        fi
        sleep 10
    done

    if wait "${maven_pid}"; then
        echo "Iteration ${iteration} passed in $((SECONDS - start)) s"
        rm -f "${log}"
    else
        failed=$((failed + 1))
        echo "::warning::Iteration ${iteration} failed in $((SECONDS - start)) s"
        cp -r "${module}/target/surefire-reports" "${logs}/iteration-${iteration}-surefire-reports" || true
    fi
done

echo "No hang in ${iteration} iterations, ${failed} failed"
