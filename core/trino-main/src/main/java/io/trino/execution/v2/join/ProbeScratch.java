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
package io.trino.execution.v2.join;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;

/**
 * Per-prober scratch of an unchained join table probe: the lookup stages of one mini-batch of
 * {@value #BATCH_SIZE} rows, so probing allocates nothing and probers share nothing. A partitioned
 * prober passes one scratch to every partition it probes (~36 KiB).
 */
public final class ProbeScratch
{
    public static final int BATCH_SIZE = 1024;
    private static final int INSTANCE_SIZE = instanceSize(ProbeScratch.class);

    // stages of a hashed lookup: directory entries, BIGINT, INTEGER or DATE probe keys, first keys/pointers of surviving slots, surviving batch indexes, slot starts
    final long[] directoryEntries = new long[BATCH_SIZE];
    final long[] keys = new long[BATCH_SIZE];
    final long[] firstKeys = new long[BATCH_SIZE];
    final int[] firstPointers = new int[BATCH_SIZE];
    final int[] candidates = new int[BATCH_SIZE];
    final int[] slotStarts = new int[BATCH_SIZE];

    public static long retainedSizeInBytes()
    {
        return INSTANCE_SIZE +
                3L * sizeOfLongArray(BATCH_SIZE) +
                3L * sizeOfIntArray(BATCH_SIZE);
    }
}
