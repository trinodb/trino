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
package io.trino.execution.v2;

import static io.airlift.slice.SizeOf.sizeOfLongArray;

/// Rows of a radix aggregation by column. A driver reuses its batches.
final class RadixBatch
{
    static final int CAPACITY = 1024;

    int count;
    /// The hash of the key, which also stands for its first word
    final long[] hashes = new long[CAPACITY];
    /// The key words after the first
    final long[][] keyWords;
    /// The null bits of the keys and aggregations, valid only with [#hasNulls]. The word of a null key or a null state is 0.
    final long[] nulls = new long[CAPACITY];
    boolean hasNulls;
    final long[][] columns;

    RadixBatch(RadixAggregationLayout layout)
    {
        keyWords = new long[layout.keyWords() - 1][CAPACITY];
        columns = new long[layout.stateColumns()][CAPACITY];
    }

    void clear()
    {
        count = 0;
        hasNulls = false;
    }

    static long sizeInBytes(RadixAggregationLayout layout)
    {
        return (layout.keyWords() + 1L + layout.stateColumns()) * sizeOfLongArray(CAPACITY);
    }
}
