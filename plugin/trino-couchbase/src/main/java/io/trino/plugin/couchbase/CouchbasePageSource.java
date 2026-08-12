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
package io.trino.plugin.couchbase;

import com.couchbase.client.java.json.JsonObject;
import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.List;
import java.util.stream.Collectors;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * Reads a collection page by page. Rows are fetched with {@code LIMIT/OFFSET} ordered by the document key,
 * so a page is never larger than {@code couchbase.page-size} rows.
 */
public final class CouchbasePageSource
        implements ConnectorPageSource
{
    private final CouchbaseClient client;
    private final String collection;
    private final List<CouchbaseColumnHandle> columns;
    private final long pageSize;
    private final PageBuilder pageBuilder;

    private long offset;
    private long completedBytes;
    private long readTimeNanos;
    private boolean finished;

    public CouchbasePageSource(CouchbaseClient client, String collection, List<CouchbaseColumnHandle> columns, long pageSize)
    {
        this.client = requireNonNull(client, "client is null");
        this.collection = requireNonNull(collection, "collection is null");
        this.columns = ImmutableList.copyOf(columns);
        this.pageSize = pageSize;
        this.pageBuilder = new PageBuilder(columns.stream().map(CouchbaseColumnHandle::type).collect(toImmutableList()));
    }

    @Override
    public long getCompletedBytes()
    {
        return completedBytes;
    }

    @Override
    public long getReadTimeNanos()
    {
        return readTimeNanos;
    }

    @Override
    public boolean isFinished()
    {
        return finished;
    }

    @Override
    public SourcePage getNextSourcePage()
    {
        if (finished) {
            return null;
        }

        long start = System.nanoTime();
        List<JsonObject> rows = client.query(statement());
        readTimeNanos += System.nanoTime() - start;

        offset += rows.size();
        if (rows.size() < pageSize) {
            finished = true;
        }
        if (rows.isEmpty()) {
            return null;
        }

        pageBuilder.reset();
        for (JsonObject row : rows) {
            completedBytes += row.toString().length();
            pageBuilder.declarePosition();
            for (int channel = 0; channel < columns.size(); channel++) {
                CouchbaseColumnHandle column = columns.get(channel);
                append(pageBuilder.getBlockBuilder(channel), column.type(), row.get(column.name()));
            }
        }
        Page page = pageBuilder.build();
        return SourcePage.create(page);
    }

    private String statement()
    {
        String projection = columns.isEmpty()
                ? "1 AS `_`"
                : columns.stream()
                  .map(column -> "t." + CouchbaseClient.quote(column.name()))
                  .collect(Collectors.joining(", "));
        return "SELECT " + projection + " FROM " + client.collectionPath(collection) + " t " +
                "ORDER BY META(t).id LIMIT " + pageSize + " OFFSET " + offset;
    }

    private static void append(BlockBuilder builder, Type type, Object value)
    {
        if (value == null || value == JsonObject.NULL) {
            builder.appendNull();
        }
        else if (type == BigintType.BIGINT && value instanceof Number number) {
            BigintType.BIGINT.writeLong(builder, number.longValue());
        }
        else if (type == DoubleType.DOUBLE && value instanceof Number number) {
            DoubleType.DOUBLE.writeDouble(builder, number.doubleValue());
        }
        else if (type == BooleanType.BOOLEAN && value instanceof Boolean bool) {
            BooleanType.BOOLEAN.writeBoolean(builder, bool);
        }
        else if (type == VarcharType.VARCHAR) {
            // nested objects and arrays are exposed as their JSON text
            VarcharType.VARCHAR.writeSlice(builder, Slices.utf8Slice(value.toString()));
        }
        else {
            // a value whose JSON type does not match the declared column type
            builder.appendNull();
        }
    }

    @Override
    public void close() {}
}
