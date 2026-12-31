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
package io.trino.plugin.base.partitionfilter;

import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;

import java.util.Collections;
import java.util.List;
import java.util.Set;

import static io.trino.spi.StandardErrorCode.QUERY_REJECTED;

public final class PartitionFilterValidator
{
    private PartitionFilterValidator() {}

    public static void validatePartitionFilterRequired(SchemaTableName tableName, List<String> partitionColumns, Set<String> filteredColumns)
    {
        if (partitionColumns.isEmpty() || !Collections.disjoint(partitionColumns, filteredColumns)) {
            return;
        }
        throw new TrinoException(
                QUERY_REJECTED,
                "Filter required on %s for at least one partition column: %s".formatted(tableName, String.join(", ", partitionColumns)));
    }

    public static void validatePartitionFilterRequired(ConnectorSession session, String schemaName, SchemaTableName tableName, List<String> partitionColumns, Set<String> filteredColumns)
    {
        if (!QueryPartitionFilterRequiredProperties.isRequiredForSchema(session, schemaName)) {
            return;
        }
        validatePartitionFilterRequired(tableName, partitionColumns, filteredColumns);
    }
}
