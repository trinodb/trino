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
package io.trino.execution;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;

import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Lets several tasks of a partitioned join take the probe rows of one hot key. The task the key's build rows are
 * partitioned to gives out a copy of them, and each other task installs the copy next to its own build.
 */
public interface JoinKeySalting
{
    /**
     * Copies the build rows of a key. The future completes once the build is finished and a probe driver has gathered
     * the rows. Canceling it withdraws the request.
     *
     * @param key the partitioning arguments of the probe side, encoded by {@link io.trino.operator.output.PartitioningKeySerde}
     * @param keyOrder the join criterion of each partitioning argument, from {@link SaltableJoin#keyOrder}
     * @param maxBytes a key with more build rows than this is declined
     */
    ListenableFuture<ExtractedKey> extractKey(Slice key, List<Integer> keyOrder, long maxBytes);

    /**
     * Adds the build rows of one key, as {@link #extractKey} returned them. Installing a key again changes nothing.
     *
     * @return whether this task joins the key's probe rows from now on. Once accepted, it does until its probe side ends.
     */
    InstallationStatus installKey(Slice rows);

    /**
     * @param rows one serialized page, or empty when the key has no build rows
     */
    record ExtractedKey(ExtractionStatus status, Slice rows)
    {
        public ExtractedKey
        {
            requireNonNull(status, "status is null");
            requireNonNull(rows, "rows is null");
        }

        public static ExtractedKey extracted(Slice rows)
        {
            return new ExtractedKey(ExtractionStatus.EXTRACTED, rows);
        }

        public static ExtractedKey withoutRows(ExtractionStatus status)
        {
            return new ExtractedKey(status, Slices.EMPTY_SLICE);
        }
    }

    enum ExtractionStatus
    {
        EXTRACTED,
        /**
         * The task is not planned, its build is not finished, or no probe driver has answered yet. The caller can ask again.
         */
        NOT_READY,
        /**
         * The key's build rows exceed the size limit.
         */
        TOO_LARGE,
        /**
         * The task cannot give out the key, and asking again will not help.
         */
        UNAVAILABLE,
    }

    enum InstallationStatus
    {
        /**
         * The task joins the key's probe rows from now on.
         */
        ACCEPTED,
        /**
         * The task is not planned yet, or it has no memory for the rows at the moment. The caller can ask again.
         */
        NOT_READY,
        /**
         * The task cannot take the key, and asking again will not help.
         */
        REFUSED,
    }
}
