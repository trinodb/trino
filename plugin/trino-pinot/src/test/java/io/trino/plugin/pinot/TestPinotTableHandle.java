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
package io.trino.plugin.pinot;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodec;
import io.airlift.testing.EquivalenceTester;
import io.trino.plugin.pinot.query.DynamicTable;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.OptionalLong;

import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPinotTableHandle
{
    private final PinotTableHandle tableHandle = newTableHandle("schemaName", "tableName");

    @Test
    public void testJsonRoundTrip()
    {
        JsonCodec<PinotTableHandle> codec = jsonCodec(PinotTableHandle.class);
        String json = codec.toJson(tableHandle);
        PinotTableHandle copy = codec.fromJson(json);
        assertThat(copy).isEqualTo(tableHandle);
    }

    @Test
    public void testEquivalence()
    {
        EquivalenceTester.equivalenceTester()
                .addEquivalentGroup(
                        newTableHandle("schema", "table"),
                        newTableHandle("schema", "table"))
                .addEquivalentGroup(
                        newTableHandle("schemaX", "table"),
                        newTableHandle("schemaX", "table"))
                .addEquivalentGroup(
                        newTableHandle("schema", "tableX"),
                        newTableHandle("schema", "tableX"))
                // the same table with another setting, or with something pushed down
                .addEquivalentGroup(
                        new PinotTableHandle("schema", "table", true, TupleDomain.all(), OptionalLong.empty(), Optional.empty()),
                        new PinotTableHandle("schema", "table", true, TupleDomain.all(), OptionalLong.empty(), Optional.empty()))
                .addEquivalentGroup(
                        new PinotTableHandle("schema", "table", false, cityIs("Paris"), OptionalLong.empty(), Optional.empty()),
                        new PinotTableHandle("schema", "table", false, cityIs("Paris"), OptionalLong.empty(), Optional.empty()))
                .addEquivalentGroup(
                        new PinotTableHandle("schema", "table", false, cityIs("Rome"), OptionalLong.empty(), Optional.empty()),
                        new PinotTableHandle("schema", "table", false, cityIs("Rome"), OptionalLong.empty(), Optional.empty()))
                .addEquivalentGroup(
                        new PinotTableHandle("schema", "table", false, TupleDomain.all(), OptionalLong.of(10), Optional.empty()),
                        new PinotTableHandle("schema", "table", false, TupleDomain.all(), OptionalLong.of(10), Optional.empty()))
                .addEquivalentGroup(
                        new PinotTableHandle("schema", "table", false, TupleDomain.all(), OptionalLong.empty(), Optional.of(aggregation("min", ""))),
                        new PinotTableHandle("schema", "table", false, TupleDomain.all(), OptionalLong.empty(), Optional.of(aggregation("min", ""))))
                .addEquivalentGroup(
                        new PinotTableHandle("schema", "table", false, TupleDomain.all(), OptionalLong.empty(), Optional.of(aggregation("max", ""))),
                        new PinotTableHandle("schema", "table", false, TupleDomain.all(), OptionalLong.empty(), Optional.of(aggregation("max", ""))))
                .addEquivalentGroup(
                        new PinotTableHandle("schema", "table", false, TupleDomain.all(), OptionalLong.empty(), Optional.of(aggregation("max", "SELECT ... WHERE city = 'Rome'"))),
                        new PinotTableHandle("schema", "table", false, TupleDomain.all(), OptionalLong.empty(), Optional.of(aggregation("max", "SELECT ... WHERE city = 'Rome'"))))
                .check();
    }

    private static TupleDomain<ColumnHandle> cityIs(String city)
    {
        return TupleDomain.withColumnDomains(ImmutableMap.of(new PinotColumnHandle("city", VARCHAR), Domain.singleValue(VARCHAR, utf8Slice(city))));
    }

    private static DynamicTable aggregation(String function, String query)
    {
        PinotColumnHandle column = new PinotColumnHandle(function + "(price)", BIGINT, function + "(price)", false, true, true, Optional.of(function), Optional.of("price"));
        return new DynamicTable(
                "table",
                Optional.empty(),
                ImmutableList.of(),
                Optional.empty(),
                ImmutableList.of(),
                ImmutableList.of(column),
                Optional.empty(),
                ImmutableList.of(),
                OptionalLong.empty(),
                OptionalLong.empty(),
                ImmutableMap.of(),
                query);
    }

    public static PinotTableHandle newTableHandle(String schemaName, String tableName)
    {
        return new PinotTableHandle(schemaName, tableName, false, TupleDomain.all(), OptionalLong.empty(), Optional.empty());
    }
}
