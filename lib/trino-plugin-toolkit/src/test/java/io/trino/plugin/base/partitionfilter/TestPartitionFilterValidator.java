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
import io.trino.spi.connector.SchemaTableName;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Set;

import static io.trino.plugin.base.partitionfilter.QueryPartitionFilterRequiredProperties.QUERY_PARTITION_FILTER_REQUIRED;
import static io.trino.plugin.base.partitionfilter.QueryPartitionFilterRequiredProperties.QUERY_PARTITION_FILTER_REQUIRED_SCHEMAS;
import static io.trino.spi.StandardErrorCode.QUERY_REJECTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestPartitionFilterValidator
{
    private static final SchemaTableName TABLE = new SchemaTableName("tpch", "lineitem");

    @Test
    void testUnpartitionedTable()
    {
        assertThatCode(() -> PartitionFilterValidator.validatePartitionFilterRequired(TABLE, List.of(), ImmutableSet.of("x")))
                .doesNotThrowAnyException();
    }

    @Test
    void testPartitionColumnFiltered()
    {
        assertThatCode(() -> PartitionFilterValidator.validatePartitionFilterRequired(TABLE, List.of("ds", "hr"), ImmutableSet.of("ds", "x")))
                .doesNotThrowAnyException();
        assertThatCode(() -> PartitionFilterValidator.validatePartitionFilterRequired(TABLE, List.of("ds", "hr"), ImmutableSet.of("hr")))
                .doesNotThrowAnyException();
    }

    @Test
    void testNoPartitionColumnFiltered()
    {
        assertThatThrownBy(() -> PartitionFilterValidator.validatePartitionFilterRequired(TABLE, List.of("ds", "hr"), ImmutableSet.of("x")))
                .isInstanceOfSatisfying(TrinoException.class, e -> {
                    assertThat(e.getErrorCode()).isEqualTo(QUERY_REJECTED.toErrorCode());
                    assertThat(e).hasMessage("Filter required on tpch.lineitem for at least one partition column: ds, hr");
                });

        assertThatThrownBy(() -> PartitionFilterValidator.validatePartitionFilterRequired(TABLE, List.of("ds"), ImmutableSet.of()))
                .isInstanceOf(TrinoException.class);
    }

    @Test
    void testSessionGatedValidation()
    {
        List<String> partitionColumns = List.of("ds", "hr");
        Set<String> filteredColumns = ImmutableSet.of("x");

        // Property off: nothing is enforced
        assertThatCode(() -> PartitionFilterValidator.validatePartitionFilterRequired(session(false, ImmutableSet.of()), "tpch", TABLE, partitionColumns, filteredColumns))
                .doesNotThrowAnyException();

        // Property on, empty schema allowlist: enforced for all schemas
        assertThatThrownBy(() -> PartitionFilterValidator.validatePartitionFilterRequired(session(true, ImmutableSet.of()), "tpch", TABLE, partitionColumns, filteredColumns))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Filter required on tpch.lineitem for at least one partition column: ds, hr");

        // Property on, schema not in the allowlist: not enforced
        assertThatCode(() -> PartitionFilterValidator.validatePartitionFilterRequired(session(true, ImmutableSet.of("other")), "tpch", TABLE, partitionColumns, filteredColumns))
                .doesNotThrowAnyException();

        // Property on, schema in the allowlist: enforced
        assertThatThrownBy(() -> PartitionFilterValidator.validatePartitionFilterRequired(session(true, ImmutableSet.of("tpch")), "tpch", TABLE, partitionColumns, filteredColumns))
                .isInstanceOf(TrinoException.class);

        // Unpartitioned table with the requirement on: nothing is enforced
        assertThatCode(() -> PartitionFilterValidator.validatePartitionFilterRequired(session(true, ImmutableSet.of()), "tpch", TABLE, List.of(), filteredColumns))
                .doesNotThrowAnyException();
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
