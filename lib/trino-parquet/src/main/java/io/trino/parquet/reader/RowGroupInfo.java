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
package io.trino.parquet.reader;

import io.trino.parquet.PrefetchedSlice;
import io.trino.parquet.metadata.PrunedBlockMetadata;
import org.apache.parquet.internal.filter2.columnindex.ColumnIndexStore;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

public record RowGroupInfo(
        PrunedBlockMetadata prunedBlockMetadata,
        long fileRowOffset,
        Optional<ColumnIndexStore> columnIndexStore,
        Optional<PrefetchedSlice> prefetchedPageIndexes)
{
    public RowGroupInfo
    {
        requireNonNull(prunedBlockMetadata, "prunedBlockMetadata is null");
        requireNonNull(columnIndexStore, "columnIndexStore is null");
        requireNonNull(prefetchedPageIndexes, "prefetchedPageIndexes is null");
    }

    public RowGroupInfo(PrunedBlockMetadata prunedBlockMetadata, long fileRowOffset, Optional<ColumnIndexStore> columnIndexStore)
    {
        this(prunedBlockMetadata, fileRowOffset, columnIndexStore, Optional.empty());
    }

    RowGroupInfo withoutPrefetchedPageIndexes()
    {
        return prefetchedPageIndexes.isEmpty() ? this : new RowGroupInfo(prunedBlockMetadata, fileRowOffset, columnIndexStore);
    }
}
