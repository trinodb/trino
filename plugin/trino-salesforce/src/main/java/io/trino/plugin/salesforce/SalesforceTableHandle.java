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
package io.trino.plugin.salesforce;

import com.google.common.collect.ImmutableList;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.predicate.TupleDomain;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.plugin.salesforce.SalesforceColumnHandle.IDENTIFIER;
import static java.util.Objects.requireNonNull;

/// @param objectName API name of the Salesforce object
/// @param constraint the part of the filter that is sent to Salesforce
/// @param groupBy present when an aggregation is pushed down. Empty for an aggregation without GROUP BY
public record SalesforceTableHandle(
        String objectName,
        TupleDomain<ColumnHandle> constraint,
        List<Sort> sort,
        OptionalLong limit,
        Optional<List<String>> groupBy)
        implements ConnectorTableHandle
{
    public record Sort(String field, boolean ascending, boolean nullsFirst)
    {
        public Sort
        {
            checkArgument(IDENTIFIER.matcher(field).matches(), "Invalid Salesforce field name: %s", field);
        }
    }

    public SalesforceTableHandle
    {
        checkArgument(IDENTIFIER.matcher(objectName).matches(), "Invalid Salesforce object name: %s", objectName);
        requireNonNull(constraint, "constraint is null");
        sort = ImmutableList.copyOf(sort);
        requireNonNull(limit, "limit is null");
        groupBy = groupBy.map(ImmutableList::copyOf);
        groupBy.ifPresent(fields -> fields.forEach(field -> checkArgument(IDENTIFIER.matcher(field).matches(), "Invalid Salesforce field name: %s", field)));
    }

    public SalesforceTableHandle(String objectName)
    {
        this(objectName, TupleDomain.all(), ImmutableList.of(), OptionalLong.empty(), Optional.empty());
    }

    @Override
    public String toString()
    {
        // Shown by EXPLAIN. It is what is pushed down, and holds no credentials
        return SalesforceQueryBuilder.describe(this);
    }
}
