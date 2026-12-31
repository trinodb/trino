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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.SizeOf;
import io.trino.spi.connector.ConnectorSplit;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.util.Objects.requireNonNull;

/**
 * The single split of an {@link IcebergMetadataAggregationTableHandle}, which carries its rows to the page source.
 */
public record IcebergMetadataAggregationSplit(List<List<Optional<String>>> rows)
        implements ConnectorSplit
{
    private static final int INSTANCE_SIZE = instanceSize(IcebergMetadataAggregationSplit.class);

    public IcebergMetadataAggregationSplit
    {
        rows = requireNonNull(rows, "rows is null").stream()
                .map(ImmutableList::copyOf)
                .collect(toImmutableList());
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE
                + estimatedSizeOf(rows, row -> estimatedSizeOf(row, value -> sizeOf(value, SizeOf::estimatedSizeOf)));
    }

    @Override
    public String toString()
    {
        // The rows hold the query result, so leave them out
        return toStringHelper(this)
                .add("rowCount", rows.size())
                .toString();
    }
}
