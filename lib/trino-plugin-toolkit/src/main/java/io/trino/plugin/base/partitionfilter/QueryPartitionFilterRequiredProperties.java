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
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.ArrayType;

import java.util.Collection;
import java.util.Set;

import static com.google.common.base.Strings.isNullOrEmpty;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.spi.StandardErrorCode.INVALID_SESSION_PROPERTY;
import static io.trino.spi.session.PropertyMetadata.booleanProperty;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public final class QueryPartitionFilterRequiredProperties
{
    public static final String QUERY_PARTITION_FILTER_REQUIRED = "query_partition_filter_required";
    public static final String QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS = "query_partition_filter_required_schemas";

    public static final String QUERY_PARTITION_FILTER_REQUIRED_DESCRIPTION = "Require filter on partition column";
    public static final String QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS_DESCRIPTION = "List of schemas for which filter on partition column is enforced.";

    private QueryPartitionFilterRequiredProperties() {}

    public static PropertyMetadata<Boolean> requiredProperty(boolean defaultValue)
    {
        return booleanProperty(QUERY_PARTITION_FILTER_REQUIRED, QUERY_PARTITION_FILTER_REQUIRED_DESCRIPTION, defaultValue, false);
    }

    public static PropertyMetadata<?> requiredSchemasProperty(Set<String> defaultValue)
    {
        return new PropertyMetadata<>(
                QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS,
                QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS_DESCRIPTION,
                new ArrayType(VARCHAR),
                Set.class,
                defaultValue,
                false,
                object -> ((Collection<?>) object).stream()
                        .map(String.class::cast)
                        .peek(property -> {
                            if (isNullOrEmpty(property)) {
                                throw new TrinoException(INVALID_SESSION_PROPERTY, format("Invalid null or empty value in %s property", QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS));
                            }
                        })
                        .map(schema -> schema.toLowerCase(ENGLISH))
                        .collect(toImmutableSet()),
                value -> value);
    }

    public static Set<String> normalizeSchemas(Collection<String> schemas)
    {
        return schemas.stream()
                .map(schema -> schema.toLowerCase(ENGLISH))
                .collect(toImmutableSet());
    }

    public static boolean isRequired(ConnectorSession session)
    {
        return session.getProperty(QUERY_PARTITION_FILTER_REQUIRED, Boolean.class);
    }

    @SuppressWarnings("unchecked")
    public static Set<String> getRequiredSchemas(ConnectorSession session)
    {
        Set<String> schemas = (Set<String>) session.getProperty(QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS, Set.class);
        requireNonNull(schemas, "query_partition_filter_required_schemas is null");
        return schemas;
    }

    public static boolean isRequiredForSchema(ConnectorSession session, String schemaName)
    {
        Set<String> requiredSchemas = getRequiredSchemas(session);
        return isRequired(session) && (requiredSchemas.isEmpty() || requiredSchemas.contains(schemaName));
    }
}
