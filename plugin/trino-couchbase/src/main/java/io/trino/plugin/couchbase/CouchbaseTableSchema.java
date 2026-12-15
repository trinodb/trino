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

import com.google.common.collect.ImmutableList;
import io.trino.spi.TrinoException;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.List;
import java.util.Locale;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.util.Objects.requireNonNull;

/**
 * Mapping of a Couchbase collection to a Trino table, read from a JSON file named
 * {@code <collection>.json} in {@code couchbase.schema-folder}:
 * <pre>{"columns": [{"name": "id", "type": "varchar"}, {"name": "age", "type": "bigint"}]}</pre>
 */
public record CouchbaseTableSchema(List<Column> columns)
{
    public CouchbaseTableSchema
    {
        columns = ImmutableList.copyOf(requireNonNull(columns, "columns is null"));
    }

    public record Column(String name, String type)
    {
        public Column
        {
            requireNonNull(name, "name is null");
            requireNonNull(type, "type is null");
        }

        public CouchbaseColumnHandle toColumnHandle()
        {
            return new CouchbaseColumnHandle(name, toTrinoType(type));
        }
    }

    static Type toTrinoType(String type)
    {
        return switch (type.toLowerCase(Locale.ENGLISH)) {
            case "bigint" -> BigintType.BIGINT;
            case "double" -> DoubleType.DOUBLE;
            case "boolean" -> BooleanType.BOOLEAN;
            case "varchar" -> VarcharType.VARCHAR;
            default -> throw new TrinoException(NOT_SUPPORTED, "Unsupported Couchbase column type: " + type);
        };
    }
}
