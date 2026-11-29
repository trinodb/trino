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
package io.trino.operator.aggregation.state;

import io.trino.array.BooleanBigArray;
import io.trino.array.LongBigArray;

/**
 * A grouped state whose update is long enough that the CPU cannot overlap the cache
 * misses of many rows when the states do not fit in the CPU caches. Loading the states of
 * a batch of rows in a tight loop first overlaps these misses, so that the update loop
 * finds the states in the cache.
 */
public interface PrefetchableGroupedState
{
    /**
     * Loads the states of the specified groups into the CPU caches.
     */
    void prefetch(int[] groupIds, int positionCount);

    /**
     * Loads the elements at the specified group ids, and returns a value computed from them,
     * so that the loads cannot be optimized away.
     */
    static long prefetch(LongBigArray array, int[] groupIds, int positionCount)
    {
        long sink = 0;
        for (int i = 0; i < positionCount; i++) {
            sink += array.get(groupIds[i]);
        }
        return sink;
    }

    /**
     * Same as {@link #prefetch(LongBigArray, int[], int)} for arrays storing two consecutive
     * elements per group.
     */
    static long prefetchPairs(LongBigArray array, int[] groupIds, int positionCount)
    {
        long sink = 0;
        for (int i = 0; i < positionCount; i++) {
            sink += array.get(groupIds[i] * 2L);
        }
        return sink;
    }

    static long prefetch(BooleanBigArray array, int[] groupIds, int positionCount)
    {
        long sink = 0;
        for (int i = 0; i < positionCount; i++) {
            sink += array.get(groupIds[i]) ? 1 : 0;
        }
        return sink;
    }
}
