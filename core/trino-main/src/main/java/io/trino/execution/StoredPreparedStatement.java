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

import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// A prepared statement as a session stores it: its SQL and the SQL-session collation it was
/// prepared in, which executing or describing it uses, as SQL determines a prepared statement's
/// collations when it is prepared rather than when it is executed.
///
/// Clients keep a session's prepared statements and send them back verbatim, so the collation
/// travels with the statement without changing its SQL. A statement prepared without a
/// SQL-session collation is stored as its SQL. One prepared with one is stored as
/// `$collation=<descriptor>;<sql>`: no SQL statement starts with `$`, and a collation descriptor
/// does not contain `;`.
public record StoredPreparedStatement(String sql, Optional<String> sessionCollation)
{
    private static final String COLLATION_PREFIX = "$collation=";

    public StoredPreparedStatement
    {
        requireNonNull(sql, "sql is null");
        requireNonNull(sessionCollation, "sessionCollation is null");
        sessionCollation.ifPresent(collation -> checkArgument(collation.indexOf(';') < 0, "Invalid collation descriptor: %s", collation));
    }

    public static StoredPreparedStatement parse(String stored)
    {
        if (!stored.startsWith(COLLATION_PREFIX)) {
            return new StoredPreparedStatement(stored, Optional.empty());
        }
        int end = stored.indexOf(';', COLLATION_PREFIX.length());
        checkArgument(end >= 0, "Invalid stored prepared statement");
        return new StoredPreparedStatement(stored.substring(end + 1), Optional.of(stored.substring(COLLATION_PREFIX.length(), end)));
    }

    public String format()
    {
        return sessionCollation
                .map(collation -> COLLATION_PREFIX + collation + ";" + sql)
                .orElse(sql);
    }
}
