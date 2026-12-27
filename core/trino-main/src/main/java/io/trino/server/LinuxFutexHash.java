/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.server;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.log.Logger;

import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.util.OptionalInt;

import static com.google.common.base.StandardSystemProperty.OS_NAME;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/// The kernel hash table that holds the parked threads of this process.
///
/// Linux 6.17 gives every process a table of its own, with about four slots for each CPU. A server
/// parks many thousands of threads, so each slot has a long list, and waking a thread searches one
/// list while holding the lock of the slot. The table that all processes of the host share has 256
/// slots for each CPU. Older kernels have only that one.
final class LinuxFutexHash
{
    private static final Logger log = Logger.get(LinuxFutexHash.class);

    // From linux/prctl.h
    private static final int PR_FUTEX_HASH = 78;
    private static final long PR_FUTEX_HASH_SET_SLOTS = 1;
    private static final long PR_FUTEX_HASH_GET_SLOTS = 2;

    private LinuxFutexHash() {}

    /// Move this process to the table of the host, if it has a table of its own. The kernel offers no
    /// way back. A server that cannot move is slower with many threads, but works.
    public static void useHostTable()
    {
        try {
            int slots = processSlots().orElse(0);
            if (slots == 0) {
                return;
            }
            // Zero slots selects the table of the host
            if (prctl(PR_FUTEX_HASH_SET_SLOTS, 0) == 0) {
                log.info("Parked threads use the futex hash table of the host instead of %s slots for this process", slots);
            }
            else {
                log.warn("Parked threads share %s futex hash slots because the kernel refused the table of the host", slots);
            }
        }
        catch (RuntimeException | LinkageError e) {
            log.warn(e, "Cannot select the futex hash table");
        }
    }

    /// Slots in the table of this process, 0 if it uses the table of the host, or empty if the system
    /// has no tables for processes or does not allow the question.
    @VisibleForTesting
    static OptionalInt processSlots()
    {
        if (!"Linux".equals(OS_NAME.value())) {
            return OptionalInt.empty();
        }
        int slots = prctl(PR_FUTEX_HASH_GET_SLOTS, 0);
        if (slots < 0) {
            return OptionalInt.empty();
        }
        return OptionalInt.of(slots);
    }

    @SuppressWarnings("restricted")
    private static int prctl(long operation, long argument)
    {
        Linker linker = Linker.nativeLinker();
        try {
            return (int) linker.downcallHandle(
                            linker.defaultLookup().findOrThrow("prctl"),
                            FunctionDescriptor.of(JAVA_INT, JAVA_INT, JAVA_LONG, JAVA_LONG, JAVA_LONG, JAVA_LONG),
                            Linker.Option.firstVariadicArg(1))
                    .invokeExact(PR_FUTEX_HASH, operation, argument, 0L, 0L);
        }
        catch (Throwable e) {
            throwIfUnchecked(e);
            throw new RuntimeException(e);
        }
    }
}
