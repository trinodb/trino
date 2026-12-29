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

import io.trino.spi.TrinoException;
import io.trino.spi.connector.SchemaTableName;
import org.apache.iceberg.exceptions.CleanableFailure;

import static io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT;
import static java.lang.String.format;

/**
 * A replacement is built from the table metadata the replace started from, so committing it after a concurrent commit
 * would drop that commit's snapshots and references. Unlike {@link org.apache.iceberg.exceptions.CommitFailedException},
 * Iceberg does not retry this failure, since every retry would fail the same way. {@link CleanableFailure} lets Iceberg
 * delete the manifests and manifest lists the replace wrote.
 */
public class ReplaceTableConflictException
        extends TrinoException
        implements CleanableFailure
{
    public ReplaceTableConflictException(SchemaTableName tableName)
    {
        super(TRANSACTION_CONFLICT, format("Failed to replace table %s: the table was modified while it was being replaced", tableName));
    }
}
