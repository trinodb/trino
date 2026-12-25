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

import com.google.common.collect.ImmutableSet;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.BooleanType;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Set;

import static io.trino.plugin.base.partitionfilter.QueryPartitionFilterRequiredProperties.QUERY_PARTITION_FILTER_REQUIRED;
import static io.trino.plugin.base.partitionfilter.QueryPartitionFilterRequiredProperties.QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS;
import static io.trino.spi.StandardErrorCode.INVALID_SESSION_PROPERTY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestQueryPartitionFilterRequiredProperties
{
    @Test
    void testRequiredProperty()
    {
        PropertyMetadata<Boolean> property = QueryPartitionFilterRequiredProperties.requiredProperty(true);

        assertThat(property.getName()).isEqualTo("query_partition_filter_required");
        assertThat(property.getDescription()).isEqualTo("Require filter on partition column");
        assertThat(property.getSqlType()).isEqualTo(BooleanType.BOOLEAN);
        assertThat(property.getJavaType()).isEqualTo(Boolean.class);
        assertThat(property.getDefaultValue()).isTrue();
        assertThat(property.isHidden()).isFalse();
    }

    @Test
    void testRequiredSchemasProperty()
    {
        PropertyMetadata<?> property = QueryPartitionFilterRequiredProperties.requiredSchemasProperty(ImmutableSet.of("default"));

        assertThat(property.getName()).isEqualTo("query_partition_filter_required_schemas");
        assertThat(property.getDescription()).isEqualTo("List of schemas for which filter on partition column is enforced.");
        assertThat(property.getJavaType()).isEqualTo(Set.class);
        assertThat(property.getDefaultValue()).isEqualTo(ImmutableSet.of("default"));
        assertThat(property.isHidden()).isFalse();
    }

    @Test
    void testRequiredSchemasPropertyDecoding()
    {
        PropertyMetadata<?> property = QueryPartitionFilterRequiredProperties.requiredSchemasProperty(ImmutableSet.of());

        assertThat(property.decode(List.of("Foo", "BAR", "foo")))
                .isEqualTo(ImmutableSet.of("foo", "bar"));

        assertThatThrownBy(() -> property.decode(List.of("foo", "")))
                .isInstanceOfSatisfying(TrinoException.class, e -> {
                    assertThat(e.getErrorCode()).isEqualTo(INVALID_SESSION_PROPERTY.toErrorCode());
                    assertThat(e).hasMessage("Invalid null or empty value in %s property".formatted(QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS));
                });
    }

    @Test
    void testNormalizeSchemas()
    {
        assertThat(QueryPartitionFilterRequiredProperties.normalizeSchemas(List.of("Foo", "BAR", "foo")))
                .containsExactlyInAnyOrder("foo", "bar");
        assertThat(QueryPartitionFilterRequiredProperties.normalizeSchemas(List.of()))
                .isEmpty();
    }

    @Test
    void testIsRequiredForSchema()
    {
        assertThat(QueryPartitionFilterRequiredProperties.isRequiredForSchema(session(false, ImmutableSet.of()), "tpch")).isFalse();
        assertThat(QueryPartitionFilterRequiredProperties.isRequiredForSchema(session(false, ImmutableSet.of("tpch")), "tpch")).isFalse();

        // An empty schema list means the requirement applies to all schemas
        assertThat(QueryPartitionFilterRequiredProperties.isRequiredForSchema(session(true, ImmutableSet.of()), "tpch")).isTrue();

        // A non-empty schema list only applies to the schemas it contains
        assertThat(QueryPartitionFilterRequiredProperties.isRequiredForSchema(session(true, ImmutableSet.of("other")), "tpch")).isFalse();
        assertThat(QueryPartitionFilterRequiredProperties.isRequiredForSchema(session(true, ImmutableSet.of("tpch")), "tpch")).isTrue();
        assertThat(QueryPartitionFilterRequiredProperties.isRequiredForSchema(session(true, ImmutableSet.of("tpch")), "other")).isFalse();
    }

    private static ConnectorSession session(boolean required, Set<String> requiredSchemas)
    {
        return (ConnectorSession) Proxy.newProxyInstance(
                ConnectorSession.class.getClassLoader(),
                new Class<?>[] {ConnectorSession.class},
                (_, method, args) -> {
                    if (method.getName().equals("getProperty") && args.length == 2) {
                        Object name = args[0];
                        if (name.equals(QUERY_PARTITION_FILTER_REQUIRED)) {
                            return required;
                        }
                        if (name.equals(QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS)) {
                            return requiredSchemas;
                        }
                    }
                    throw new UnsupportedOperationException(method.toString());
                });
    }
}
