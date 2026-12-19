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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.StaticTimeZones.Zone;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.iterative.GroupReference;
import io.trino.sql.planner.iterative.Memo;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.MergeProcessorNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

final class TestStaticTimeZonesInPlans
        extends BasePlanTest
{
    private static final TimeZoneKey SESSION_ZONE = getTimeZoneKey("America/New_York");
    private static final TimeZoneKey WARSAW = getTimeZoneKey("Europe/Warsaw");
    private static final TimeZoneKey TOKYO = getTimeZoneKey("Asia/Tokyo");

    @Override
    protected PlanTester createPlanTester()
    {
        Session session = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema("test_schema")
                .setTimeZoneKey(SESSION_ZONE)
                .setSystemProperty(TASK_CONCURRENCY, "2")
                .build();
        PlanTester planTester = PlanTester.create(session, 4);
        planTester.createCatalog(
                TEST_CATALOG_NAME,
                MockConnectorFactory.builder()
                        .withGetColumns(_ -> List.of(
                                new ColumnMetadata("k", BIGINT),
                                new ColumnMetadata("d", DOUBLE),
                                new ColumnMetadata("v", VARCHAR),
                                new ColumnMetadata("ts", TIMESTAMP_MILLIS),
                                columnWithTimeZone("utc_ts", TIMESTAMP_TZ_MILLIS, Optional.of(UTC_KEY)),
                                columnWithTimeZone("warsaw_ts", TIMESTAMP_TZ_MILLIS, Optional.of(WARSAW)),
                                columnWithTimeZone("warsaw_ts_micros", TIMESTAMP_TZ_MICROS, Optional.of(WARSAW)),
                                columnWithTimeZone("unknown_ts", TIMESTAMP_TZ_MILLIS, Optional.empty()),
                                columnWithTimeZone("warsaw_row", RowType.from(List.of(field("a", BIGINT), field("ts", TIMESTAMP_TZ_MILLIS))), Optional.of(WARSAW)),
                                columnWithTimeZone("warsaw_array", new ArrayType(TIMESTAMP_TZ_MILLIS), Optional.of(WARSAW))))
                        .build(),
                Map.of());
        planTester.addFunctions(InternalFunctionBundle.builder()
                .scalars(PluginFunctions.class)
                .build());
        return planTester;
    }

    /// Overloads a plugin can add next to the built-in functions of the same names
    public static final class PluginFunctions
    {
        private PluginFunctions() {}

        @ScalarFunction("from_unixtime")
        @SqlType("timestamp(3) with time zone")
        public static long fromUnixTimeInUtc(@SqlType(StandardTypes.BIGINT) long unixTime)
        {
            return packDateTimeWithZone(unixTime * 1000, UTC_KEY);
        }

        @ScalarFunction("with_timezone")
        @LiteralParameters("x")
        @SqlType("timestamp(3) with time zone")
        public static long withTimeZoneKeepingZone(@SqlType("timestamp(3) with time zone") long timestamp, @SqlType("varchar(x)") Slice zoneId)
        {
            return timestamp;
        }
    }

    private static ColumnMetadata columnWithTimeZone(String name, Type type, Optional<TimeZoneKey> timeZone)
    {
        return ColumnMetadata.builder()
                .setName(name)
                .setType(type)
                .setTimeZone(timeZone)
                .build();
    }

    @Test
    void testTableScan()
    {
        assertZone("SELECT utc_ts FROM t", UTC_KEY);
        assertZone("SELECT warsaw_ts FROM t", WARSAW);
        assertUnknownZone("SELECT unknown_ts FROM t");
    }

    @Test
    void testProject()
    {
        assertZone("SELECT unknown_ts AT TIME ZONE 'Asia/Tokyo' FROM t", TOKYO);
        assertZone("SELECT date_trunc('day', warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT warsaw_ts_micros + INTERVAL '1' DAY FROM t", WARSAW);
        assertZone("SELECT CAST(ts AS timestamp(3) with time zone) FROM t", SESSION_ZONE);
        assertZone("SELECT current_timestamp FROM t", SESSION_ZONE);
        assertUnknownZone("SELECT unknown_ts + INTERVAL '1' DAY FROM t");
    }

    @Test
    void testPluginOverloads()
    {
        assertUnknownZone("SELECT from_unixtime(k) FROM t");
        assertUnknownZone("SELECT with_timezone(warsaw_ts, 'Asia/Tokyo') FROM t");
    }

    @Test
    void testValues()
    {
        assertZone("SELECT * FROM (VALUES TIMESTAMP '2020-05-01 12:34:56.789 Asia/Tokyo', NULL, TIMESTAMP '2021-05-01 12:34:56.789 Asia/Tokyo')", TOKYO);
        assertNoneZone("SELECT * FROM (VALUES CAST(NULL AS timestamp(3) with time zone), NULL)");
        assertUnknownZone("SELECT * FROM (VALUES TIMESTAMP '2020-05-01 12:34:56.789 Asia/Tokyo', TIMESTAMP '2020-05-01 12:34:56.789 UTC')");
    }

    @Test
    void testUnion()
    {
        assertZone("SELECT warsaw_ts FROM t UNION ALL SELECT warsaw_ts FROM t", WARSAW);
        assertZone("SELECT warsaw_ts FROM t UNION ALL SELECT CAST(NULL AS timestamp(3) with time zone) FROM t", WARSAW);
        assertUnknownZone("SELECT warsaw_ts FROM t UNION ALL SELECT utc_ts FROM t");
        assertUnknownZone("SELECT warsaw_ts FROM t UNION ALL SELECT unknown_ts FROM t");
    }

    @Test
    void testJoin()
    {
        assertZone("SELECT b.warsaw_ts FROM t a JOIN t b ON a.k = b.k", WARSAW);
        assertZone("SELECT a.utc_ts FROM t a LEFT JOIN t b ON a.k = b.k", UTC_KEY);
        assertZone("SELECT b.utc_ts FROM t a LEFT JOIN t b ON a.k = b.k", UTC_KEY);
    }

    @Test
    void testAggregation()
    {
        assertZone("SELECT min(warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT max(warsaw_ts) FROM t GROUP BY k", WARSAW);
        assertZone("SELECT arbitrary(warsaw_ts) FROM t GROUP BY k", WARSAW);
        assertZone("SELECT warsaw_ts FROM t GROUP BY warsaw_ts", WARSAW);
        assertZone("SELECT warsaw_ts FROM t GROUP BY GROUPING SETS ((warsaw_ts), ())", WARSAW);
        assertZone("SELECT max(warsaw_ts, 2) FROM t", WARSAW);
        assertZone("SELECT min_by(warsaw_ts, k) FROM t", WARSAW);
        assertZone("SELECT max_by(warsaw_ts, k, 2) FROM t", WARSAW);
        assertZone("SELECT array_agg(warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT map_agg(k, warsaw_ts) FROM t", WARSAW);
        assertUnknownZone("SELECT max(unknown_ts) FROM t GROUP BY k");
        assertUnknownZone("SELECT min_by(warsaw_ts, utc_ts) FROM t");
    }

    @Test
    void testWindow()
    {
        assertZone("SELECT lag(warsaw_ts) OVER (ORDER BY k) FROM t", WARSAW);
        assertZone("SELECT first_value(warsaw_ts) OVER (PARTITION BY k ORDER BY d) FROM t", WARSAW);
        assertZone("SELECT max(warsaw_ts) OVER (PARTITION BY k) FROM t", WARSAW);
        assertZone("SELECT lead(warsaw_ts, 2, date_trunc('day', warsaw_ts)) OVER (ORDER BY k) FROM t", WARSAW);
        assertZone("SELECT nth_value(warsaw_ts, 2) OVER (ORDER BY k) FROM t", WARSAW);
        assertUnknownZone("SELECT lag(warsaw_ts, 1, utc_ts) OVER (ORDER BY k) FROM t");
    }

    @Test
    void testNestedTypes()
    {
        assertZone("SELECT warsaw_row FROM t", WARSAW);
        assertZone("SELECT warsaw_row.ts FROM t", WARSAW);
        assertZone("SELECT warsaw_array[1] FROM t", WARSAW);
        assertZone("SELECT element_at(warsaw_array, 1) FROM t", WARSAW);
        assertZone("SELECT x FROM t CROSS JOIN UNNEST(warsaw_array) u(x)", WARSAW);
        assertZone("SELECT ROW(k, warsaw_ts) FROM t", WARSAW);
        assertZone("SELECT CAST(warsaw_row AS row(a bigint, ts timestamp(6) with time zone)) FROM t", WARSAW);
        assertUnknownZone("SELECT ROW(utc_ts, warsaw_ts) FROM t");
    }

    @Test
    void testRowChanges()
    {
        assertThat(outputZones("DELETE FROM t WHERE warsaw_ts_micros IS NOT NULL", TableScanNode.class, "warsaw_ts_micros")).containsOnly(new Zone.Known(WARSAW));
        assertThat(outputZones("UPDATE t SET k = 2 WHERE warsaw_ts IS NOT NULL", TableScanNode.class, "warsaw_ts")).containsOnly(new Zone.Known(WARSAW));
        assertThat(outputZones("UPDATE t SET k = 2 WHERE warsaw_ts IS NOT NULL", MergeProcessorNode.class, "warsaw_ts")).containsOnly(new Zone.Unknown());
    }

    @Test
    void testRedefinedSymbol()
    {
        Symbol warsaw = new Symbol(TIMESTAMP_TZ_MILLIS, "warsaw");
        Symbol copy = new Symbol(TIMESTAMP_TZ_MILLIS, "copy");
        PlanNode warsawValues = values("warsaw_values", warsaw, WARSAW);
        PlanNode tokyo = new ProjectNode(new PlanNodeId("tokyo"), warsawValues, Assignments.of(warsaw, timestampTz(TOKYO)));
        PlanNode copyOfTokyo = new ProjectNode(new PlanNodeId("copy"), tokyo, Assignments.of(copy, warsaw.toSymbolReference()));

        assertThat(outputZone(warsawValues, warsaw)).isEqualTo(new Zone.Known(WARSAW));
        assertThat(outputZone(tokyo, warsaw)).isEqualTo(new Zone.Known(TOKYO));
        assertThat(outputZone(copyOfTokyo, copy)).isEqualTo(new Zone.Known(TOKYO));
    }

    @Test
    void testCastIntoContainerFromOtherType()
    {
        Symbol text = new Symbol(VARCHAR, "text");
        Symbol array = new Symbol(new ArrayType(TIMESTAMP_TZ_MILLIS), "array");
        Symbol row = new Symbol(RowType.anonymous(List.of(BIGINT, TIMESTAMP_TZ_MILLIS)), "row");
        Symbol number = new Symbol(BIGINT, "number");
        PlanNode textValues = new ValuesNode(new PlanNodeId("text_values"), List.of(text), List.of(new Row(List.of(new Constant(VARCHAR, utf8Slice("[]"))))));
        PlanNode cast = new ProjectNode(
                new PlanNodeId("cast"),
                textValues,
                Assignments.builder()
                        .put(array, new Cast(text.toSymbolReference(), array.type()))
                        .put(row, new Cast(text.toSymbolReference(), row.type()))
                        .put(number, new Cast(text.toSymbolReference(), BIGINT))
                        .build());

        assertThat(outputZone(textValues, text)).isEqualTo(new Zone.None());
        assertThat(outputZone(cast, array)).isEqualTo(new Zone.Unknown());
        assertThat(outputZone(cast, row)).isEqualTo(new Zone.Unknown());
        assertThat(outputZone(cast, number)).isEqualTo(new Zone.None());
    }

    @Test
    void testGroupReference()
    {
        Symbol symbol = new Symbol(TIMESTAMP_TZ_MILLIS, "ts");
        Memo memo = new Memo(new PlanNodeIdAllocator(), identityProject(values("warsaw_values", symbol, WARSAW), symbol));
        PlanNode root = memo.getNode(memo.getRootGroup());

        assertThat(root.getSources()).singleElement().isInstanceOf(GroupReference.class);
        assertThat(outputZone(memo, root, symbol)).isEqualTo(new Zone.Known(WARSAW));
    }

    @Test
    void testZonesEvictedOnReplace()
    {
        Symbol symbol = new Symbol(TIMESTAMP_TZ_MILLIS, "ts");
        Memo memo = new Memo(new PlanNodeIdAllocator(), identityProject(identityProject(values("warsaw_values", symbol, WARSAW), symbol), symbol));
        int rootGroup = memo.getRootGroup();
        int valuesGroup = childGroup(memo, childGroup(memo, rootGroup));

        assertThat(outputZone(memo, memo.getNode(rootGroup), symbol)).isEqualTo(new Zone.Known(WARSAW));
        assertThat(memo.getZone(valuesGroup, symbol)).contains(new Zone.Known(WARSAW));

        memo.replace(valuesGroup, values("tokyo_values", symbol, TOKYO), "test");

        assertThat(memo.getZone(valuesGroup, symbol)).isEmpty();
        assertThat(outputZone(memo, memo.getNode(rootGroup), symbol)).isEqualTo(new Zone.Known(TOKYO));
    }

    private static int childGroup(Memo memo, int group)
    {
        return ((GroupReference) getOnlyElement(memo.getNode(group).getSources())).getGroupId();
    }

    private static ProjectNode identityProject(PlanNode source, Symbol symbol)
    {
        return new ProjectNode(new PlanNodeId("project_" + source.getId()), source, Assignments.identity(symbol));
    }

    private static ValuesNode values(String id, Symbol symbol, TimeZoneKey zone)
    {
        return new ValuesNode(new PlanNodeId(id), List.of(symbol), List.of(new Row(List.of(timestampTz(zone)))));
    }

    private static Constant timestampTz(TimeZoneKey zone)
    {
        return new Constant(TIMESTAMP_TZ_MILLIS, packDateTimeWithZone(0, zone));
    }

    private Zone outputZone(PlanNode node, Symbol symbol)
    {
        PlanTester planTester = getPlanTester();
        return planTester.inTransaction(session -> zoneProvider(session, Optional.empty()).getZone(node, symbol));
    }

    /// Zone of `symbol` as `node` outputs it, deriving the zones of the groups `node` references with a provider caching them in `memo`
    private Zone outputZone(Memo memo, PlanNode node, Symbol symbol)
    {
        PlanTester planTester = getPlanTester();
        return planTester.inTransaction(session -> zoneProvider(session, Optional.of(memo)).getZone(node, symbol));
    }

    private StaticTimeZoneProvider zoneProvider(Session session, Optional<Memo> memo)
    {
        return new CachingStaticTimeZoneProvider(session, getPlanTester().getPlannerContext().getMetadata(), memo);
    }

    private void assertZone(@Language("SQL") String sql, TimeZoneKey expected)
    {
        assertThat(outputZone(sql)).as(sql).isEqualTo(new Zone.Known(expected));
    }

    private void assertNoneZone(@Language("SQL") String sql)
    {
        assertThat(outputZone(sql)).as(sql).isEqualTo(new Zone.None());
    }

    private void assertUnknownZone(@Language("SQL") String sql)
    {
        assertThat(outputZone(sql)).as(sql).isEqualTo(new Zone.Unknown());
    }

    /// Zone of the only output column of the plan of `sql`
    private Zone outputZone(@Language("SQL") String sql)
    {
        PlanTester planTester = getPlanTester();
        return planTester.inTransaction(session -> {
            OutputNode output = (OutputNode) planTester.createPlan(session, sql).getRoot();
            return zoneProvider(session, Optional.empty()).getZone(output, getOnlyElement(output.getOutputSymbols()));
        });
    }

    /// Zones of the symbol named `name` as the nodes of type `nodeType` in the plan of `sql` output it,
    /// derived in the transaction that planned `sql`
    private List<Zone> outputZones(@Language("SQL") String sql, Class<? extends PlanNode> nodeType, String name)
    {
        PlanTester planTester = getPlanTester();
        return planTester.inTransaction(session -> {
            PlanNode root = planTester.createPlan(session, sql).getRoot();
            StaticTimeZoneProvider zoneProvider = zoneProvider(session, Optional.empty());
            ImmutableList.Builder<Zone> zones = ImmutableList.builder();
            for (PlanNode node : PlanNodeSearcher.searchFrom(root).where(nodeType::isInstance).findAll()) {
                node.getOutputSymbols().stream()
                        .filter(symbol -> symbol.name().equals(name))
                        .forEach(symbol -> zones.add(zoneProvider.getZone(node, symbol)));
            }
            return zones.build();
        });
    }
}
