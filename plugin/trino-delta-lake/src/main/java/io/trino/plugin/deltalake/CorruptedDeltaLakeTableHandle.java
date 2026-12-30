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
package io.trino.plugin.deltalake;

import io.trino.plugin.deltalake.metastore.DeltaTableType;
import io.trino.plugin.deltalake.metastore.VendedCredentialsHandle;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.SchemaTableName;

import static java.util.Objects.requireNonNull;

/// A table that exists but cannot be read, because its metadata is damaged or it requires a reader version or reader features
/// that are not supported. It can be unregistered. Operations that need the metadata fail with the original exception.
///
/// @param droppable false when the table is known to require a reader version or reader features that are not supported,
///         because it is not known what they mean for the files
public record CorruptedDeltaLakeTableHandle(
        SchemaTableName schemaTableName,
        boolean catalogOwned,
        DeltaTableType tableType,
        String location,
        boolean droppable,
        TrinoException originalException)
        implements LocatedTableHandle
{
    public CorruptedDeltaLakeTableHandle
    {
        requireNonNull(schemaTableName, "schemaTableName is null");
        requireNonNull(tableType, "tableType is null");
        requireNonNull(location, "location is null");
        requireNonNull(originalException, "originalException is null");
    }

    public TrinoException createException()
    {
        // Original exception originates from a different place. Create a new exception not to confuse reader with a stacktrace not matching call site.
        return new TrinoException(originalException::getErrorCode, originalException.getMessage(), originalException);
    }

    @Override
    public VendedCredentialsHandle toCredentialsHandle()
    {
        return new VendedCredentialsHandle(catalogOwned, tableType, location);
    }
}
