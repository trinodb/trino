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
package io.trino.plugin.cdata;

import com.google.inject.Inject;
import io.trino.plugin.jdbc.DefaultQueryBuilder;
import io.trino.plugin.jdbc.JdbcClient;
import io.trino.plugin.jdbc.JdbcColumnHandle;
import io.trino.plugin.jdbc.QueryParameter;
import io.trino.plugin.jdbc.logging.RemoteQueryModifier;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.predicate.ValueSet;

import java.sql.Connection;
import java.util.Collection;
import java.util.Optional;
import java.util.function.Consumer;

/// Renders small ranges of integer and decimal values as `IN` lists.
///
/// CData drivers translate `=` and `IN` on key columns into API lookups, but evaluate ranges
/// client-side after reading the whole table. Trino merges adjacent values, so `id IN (2, 3)`
/// arrives here as the range `[2, 3]`. Measured with the Zendesk driver on `TicketComments`:
/// one second for `TicketId IN (2, 3)`, nine minutes for `TicketId >= 2 AND TicketId <= 3`.
public class CDataQueryBuilder
        extends DefaultQueryBuilder
{
    // Each value can cost one API request. Beyond this, reading the whole table is assumed to be cheaper.
    private static final int MAX_EXPANDED_VALUES = 100;

    @Inject
    public CDataQueryBuilder(RemoteQueryModifier queryModifier)
    {
        super(queryModifier);
    }

    @Override
    protected String toPredicate(JdbcClient client, ConnectorSession session, Connection connection, JdbcColumnHandle column, ValueSet valueSet, Consumer<QueryParameter> accumulator)
    {
        if (!valueSet.isDiscreteSet()) {
            Optional<Collection<Object>> values = valueSet.tryExpandRanges(MAX_EXPANDED_VALUES);
            if (values.isPresent() && !values.get().isEmpty()) {
                valueSet = ValueSet.copyOf(valueSet.getType(), values.get());
            }
        }
        return super.toPredicate(client, session, connection, column, valueSet, accumulator);
    }
}
