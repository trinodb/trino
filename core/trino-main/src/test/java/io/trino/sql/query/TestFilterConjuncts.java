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
package io.trino.sql.query;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.operator.scalar.InHalfOpenRangesFunction;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.preOrder;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestFilterConjuncts
{
    private static final LocalDate START = LocalDate.of(2025, 1, 1);
    private static final String DATES = IntStream.range(0, 400)
            .mapToObj(index -> "DATE '" + START.plusDays(2L * index) + "'")
            .collect(joining(", "));
    private static final String EXCLUDED = "CAST(ds AS date) NOT IN (" + DATES + ")";
    private static final Session SESSION = testSessionBuilder().setCatalog("mock").setSchema("default").build();

    private final StandaloneQueryRunner runner = new StandaloneQueryRunner(SESSION);

    public TestFilterConjuncts()
    {
        long firstDay = DAYS.toMicros(START.toEpochDay());
        List<List<?>> rows = ImmutableList.of(
                ImmutableList.of("2025-01-01", firstDay),
                ImmutableList.of(" 2025-01-01 ", firstDay),
                ImmutableList.of("2025-1-1", firstDay),
                ImmutableList.of("2025-01-02", firstDay + DAYS.toMicros(1)),
                ImmutableList.of("2024-12-31", firstDay - DAYS.toMicros(1)));
        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("ds", VARCHAR), new ColumnMetadata("ts", TIMESTAMP_MILLIS)))
                .withData(table -> {
                    String extra = switch (table.getTableName()) {
                        case "invalid" -> "bad";
                        case "invalid_year" -> "3-bad";
                        case "invalid_suffix" -> "2025-01-01junk";
                        default -> null;
                    };
                    if (extra == null) {
                        return rows;
                    }
                    return ImmutableList.<List<?>>builder().addAll(rows).add(ImmutableList.of(extra, firstDay - DAYS.toMicros(2))).build();
                })
                .withApplyFilter((_, table, constraint) -> {
                    // Record the pruning domain in the handle but leave all filtering to Trino.
                    MockConnectorTableHandle handle = (MockConnectorTableHandle) table;
                    TupleDomain<ColumnHandle> summary = handle.getConstraint().intersect(constraint.getSummary());
                    if (summary.equals(handle.getConstraint())) {
                        return Optional.empty();
                    }
                    return Optional.of(new ConstraintApplicationResult<>(
                            new MockConnectorTableHandle(handle.getTableName(), summary, Optional.empty()),
                            constraint.getSummary(),
                            constraint.getExpression(),
                            false));
                })
                .build()));
        runner.createCatalog("mock", "mock", ImmutableMap.of());
    }

    @AfterAll
    public void tearDown()
    {
        runner.close();
    }

    @Test
    public void testConservativeDomain()
    {
        MaterializedResultWithPlan result = runner.executeWithPlan(SESSION, "SELECT count(*) FROM dates WHERE " + EXCLUDED);
        assertThat(result.result().getOnlyValue()).isEqualTo(2L);
        assertSingleNotIn(result);

        TableScanNode scan = (TableScanNode) searchFrom(result.queryPlan().orElseThrow().getRoot()).where(TableScanNode.class::isInstance).findOnlyElement();
        MockConnectorTableHandle handle = (MockConnectorTableHandle) scan.getTable().connectorHandle();
        Domain pushed = handle.getConstraint().getDomain(new MockConnectorColumnHandle("ds", VARCHAR), VARCHAR);
        assertThat(pushed.includesNullableValue(utf8Slice("2025-01-01"))).isFalse();
        assertThat(pushed.includesNullableValue(utf8Slice(" 2025-01-01 "))).isTrue();
        assertThat(pushed.includesNullableValue(utf8Slice("2025-01-02"))).isTrue();
        assertThat(pushed.includesNullableValue(null)).isFalse();

        assertThat(runner.execute(SESSION, "SELECT count(*) FROM dates WHERE CAST(ds AS date) NOT IN (" + DATES + ", NULL)").getOnlyValue()).isEqualTo(0L);
        assertThat(runner.execute(SESSION, "SELECT count(*) FROM dates WHERE CAST(ds AS date) IN (" + DATES + ", NULL)").getOnlyValue()).isEqualTo(3L);
    }

    @Test
    public void testRanking()
    {
        String timestamps = IntStream.range(0, 400)
                .mapToObj(index -> "TIMESTAMP '" + START.plusDays(2L * index) + " 00:00:00.000'")
                .collect(joining(", "));
        for (String window : List.of("()", "(ORDER BY ts)")) {
            for (String predicate : List.of(EXCLUDED, "date_trunc('day', ts) NOT IN (" + timestamps + ")")) {
                MaterializedResultWithPlan result = runner.executeWithPlan(
                        SESSION,
                        "SELECT count(*) FROM (SELECT *, row_number() OVER " + window + " AS rn FROM dates) WHERE rn <= 100 AND " + predicate);
                assertThat(result.result().getOnlyValue()).isEqualTo(2L);
                assertSingleNotIn(result);
            }
        }
    }

    @Test
    public void testJoin()
    {
        MaterializedResultWithPlan result = runner.executeWithPlan(
                SESSION,
                "SELECT count(*) FROM (SELECT ds FROM dates WHERE " + EXCLUDED + ") a JOIN dates b ON a.ds = b.ds");
        assertThat(result.result().getOnlyValue()).isEqualTo(2L);
        List<FilterNode> filters = searchFrom(result.queryPlan().orElseThrow().getRoot()).where(FilterNode.class::isInstance).findAll().stream().map(FilterNode.class::cast).toList();
        assertThat(filters).hasSize(2);
        List<Expression> expressions = filters.stream().flatMap(filter -> preOrder(filter.getPredicate())).toList();
        assertThat(expressions).filteredOn(In.class::isInstance).hasSize(1);
        assertThat(expressions).filteredOn(Cast.class::isInstance).hasSize(1);
        assertThat(expressions).noneMatch(expression -> expression instanceof Logical logical && logical.operator() == Logical.Operator.OR);
    }

    @Test
    public void testSingleComparison()
    {
        MaterializedResultWithPlan result = runner.executeWithPlan(SESSION, "SELECT count(*) FROM dates WHERE CAST(ds AS date) <> DATE '2025-01-01'");
        assertThat(result.result().getOnlyValue()).isEqualTo(2L);
        FilterNode filter = (FilterNode) searchFrom(result.queryPlan().orElseThrow().getRoot()).where(FilterNode.class::isInstance).findOnlyElement();
        assertThat(preOrder(filter.getPredicate())).filteredOn(Cast.class::isInstance).hasSize(1);
        assertThat(preOrder(filter.getPredicate())).noneMatch(expression -> expression instanceof Logical logical && logical.operator() == Logical.Operator.OR);
    }

    @Test
    public void testDomainGuardsTheCastItself()
    {
        // These malformed dates fall outside the domain inferred from the cast.
        assertThat(runner.execute(SESSION, "SELECT count(*) FROM invalid_year WHERE CAST(ds AS date) = DATE '2025-01-01'").getOnlyValue()).isEqualTo(3L);
        assertThat(runner.execute(SESSION, "SELECT count(*) FROM invalid_suffix WHERE CAST(ds AS date) <> DATE '2025-01-01'").getOnlyValue()).isEqualTo(2L);
        assertThat(runner.execute(SESSION, "SELECT count(*) FROM invalid_suffix WHERE " + EXCLUDED).getOnlyValue()).isEqualTo(2L);
    }

    @Test
    public void testGuards()
    {
        assertTrinoExceptionThrownBy(() -> runner.execute(SESSION, "SELECT count(*) FROM invalid WHERE " + EXCLUDED))
                .hasErrorCode(INVALID_CAST_ARGUMENT);
        assertThat(runner.execute(SESSION, "SELECT count(*) FROM invalid WHERE " + EXCLUDED + " AND ds <> 'bad'").getOnlyValue()).isEqualTo(2L);
        assertThat(runner.execute(SESSION, "SELECT count(*) FROM invalid WHERE ds <> 'bad' AND day(CAST(ds AS date)) > random()").getOnlyValue()).isEqualTo(5L);

        String exact = "date_trunc('day', ts) IN (TIMESTAMP '2025-01-01 00:00:00.000', TIMESTAMP '2025-01-03 00:00:00.000')";
        assertThat(runner.execute(SESSION, "SELECT count(*) FROM invalid WHERE " + exact + " AND day(CAST(ds AS date)) > random()").getOnlyValue()).isEqualTo(3L);
        assertThat(runner.execute(SESSION, "SELECT count(*) FROM invalid WHERE day(CAST(ds AS date)) > 0 AND " + exact).getOnlyValue()).isEqualTo(3L);

        // A projected domain can protect an earlier failing conjunct, including inside a disjunction.
        String guarded = "1 / IF(ds = '2025-01-01', 0, 1) > 0 AND " + EXCLUDED;
        assertThat(runner.execute(SESSION, "SELECT count(*) FROM dates WHERE " + guarded).getOnlyValue()).isEqualTo(2L);
        assertThat(runner.execute(SESSION, "SELECT count(*) FROM dates WHERE (" + guarded + ") OR (ds = '2025-01-02' AND ts IS NOT NULL)").getOnlyValue()).isEqualTo(2L);
    }

    private static void assertSingleNotIn(MaterializedResultWithPlan result)
    {
        FilterNode filter = (FilterNode) searchFrom(result.queryPlan().orElseThrow().getRoot()).where(FilterNode.class::isInstance).findOnlyElement();
        List<Expression> conjuncts = extractConjuncts(filter.getPredicate());
        assertThat(conjuncts).hasSizeBetween(1, 2);
        if (conjuncts.size() == 2) {
            assertThat(conjuncts.getFirst()).isInstanceOfSatisfying(Call.class, guard ->
                    assertThat(guard.function().name().functionName()).isEqualTo(InHalfOpenRangesFunction.NAME));
        }
        assertThat(conjuncts.getLast()).isInstanceOfSatisfying(Call.class, call ->
                assertThat(call.arguments()).singleElement().isInstanceOfSatisfying(In.class, in ->
                        assertThat(in.valueList()).hasSize(400)));
    }
}
