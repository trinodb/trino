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

import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.type.Type;

import java.util.Optional;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// A field of a Salesforce object, or the result of an aggregation that was pushed down.
///
/// @param name API name of the field, or the alias of the aggregation
/// @param fieldType Salesforce type of the field, such as `picklist`
/// @param aggregate SOQL aggregate expression such as `SUM(Amount)`
public record SalesforceColumnHandle(
        String name,
        Type type,
        String fieldType,
        boolean filterable,
        boolean sortable,
        boolean groupable,
        boolean aggregatable,
        Optional<String> aggregate)
        implements ColumnHandle
{
    static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z][A-Za-z0-9_]*");
    private static final Pattern AGGREGATE = Pattern.compile("(COUNT|COUNT_DISTINCT|SUM|MIN|MAX|AVG)\\([A-Za-z][A-Za-z0-9_]*\\)");

    public SalesforceColumnHandle
    {
        // Names become part of the SOQL text, so nothing but a plain identifier is accepted
        checkArgument(IDENTIFIER.matcher(name).matches(), "Invalid Salesforce field name: %s", name);
        requireNonNull(type, "type is null");
        requireNonNull(fieldType, "fieldType is null");
        requireNonNull(aggregate, "aggregate is null");
        aggregate.ifPresent(expression -> checkArgument(AGGREGATE.matcher(expression).matches(), "Invalid aggregate expression: %s", expression));
    }

    @Override
    public String toString()
    {
        return aggregate.orElse(name) + "::" + type;
    }
}
