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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.DoNotCall;
import io.trino.spi.connector.ConnectorTableHandle;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

/**
 * Result of an aggregation answered from the manifests of {@code table}. Each row holds one value per column,
 * serialized as {@link IcebergUtil#deserializePartitionValue} reads it, with {@link Optional#empty} for null.
 */
public final class IcebergMetadataAggregationTableHandle
        implements ConnectorTableHandle
{
    private final IcebergTableHandle table;
    private final List<IcebergColumnHandle> columns;

    // Coordinator-only, so the plan JSON does not expose the aggregate values. The split carries them to the workers.
    private final Optional<List<List<Optional<String>>>> rows;

    @JsonCreator
    @DoNotCall // For JSON deserialization only
    public static IcebergMetadataAggregationTableHandle fromJsonForDeserializationOnly(
            @JsonProperty("table") IcebergTableHandle table,
            @JsonProperty("columns") List<IcebergColumnHandle> columns)
    {
        return new IcebergMetadataAggregationTableHandle(table, columns, Optional.empty());
    }

    public IcebergMetadataAggregationTableHandle(IcebergTableHandle table, List<IcebergColumnHandle> columns, List<List<Optional<String>>> rows)
    {
        this(table, columns, Optional.of(rows));
    }

    private IcebergMetadataAggregationTableHandle(IcebergTableHandle table, List<IcebergColumnHandle> columns, Optional<List<List<Optional<String>>>> rows)
    {
        this.table = requireNonNull(table, "table is null");
        this.columns = ImmutableList.copyOf(requireNonNull(columns, "columns is null"));
        this.rows = requireNonNull(rows, "rows is null").map(values -> values.stream()
                .map(ImmutableList::copyOf)
                .collect(toImmutableList()));
        for (List<Optional<String>> row : this.rows.orElse(ImmutableList.of())) {
            checkArgument(row.size() == this.columns.size(), "row size %s does not match column count %s", row.size(), this.columns.size());
        }
    }

    @JsonProperty
    public IcebergTableHandle table()
    {
        return table;
    }

    @JsonProperty
    public List<IcebergColumnHandle> columns()
    {
        return columns;
    }

    /**
     * Coordinator-only: the handle a worker deserializes holds no rows.
     */
    @JsonIgnore
    public List<List<Optional<String>>> rows()
    {
        return rows.orElseThrow(() -> new IllegalStateException("Rows are available only on the coordinator"));
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        IcebergMetadataAggregationTableHandle that = (IcebergMetadataAggregationTableHandle) o;
        return Objects.equals(table, that.table) &&
                Objects.equals(columns, that.columns) &&
                Objects.equals(rows, that.rows);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(table, columns, rows);
    }

    @Override
    public String toString()
    {
        return table + " metadata aggregation " + columns.stream()
                .map(IcebergColumnHandle::getName)
                .collect(joining(", ", "[", "]"));
    }
}
