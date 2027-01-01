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
package io.trino.jdbc;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;

public interface TrinoRawResultSet
        extends ResultSet
{
    /**
     * Returns the current row in the same representation as {@link #getRawObject(int)}.
     * The row remains valid after advancing the result set.
     */
    List<Object> getRawRow()
            throws SQLException;

    /**
     * Returns the column value as decoded from the Trino client protocol, without converting it to JDBC types.
     * Temporal, decimal, number, and interval values are strings formatted by the server,
     * arrays are {@link List}s, maps are {@link java.util.Map}s,
     * rows are {@link Row}s, {@code varbinary} values are byte arrays, and variants are JSON strings.
     * The same representation is used for values nested in arrays, maps, and rows.
     */
    Object getRawObject(int columnIndex)
            throws SQLException;
}
