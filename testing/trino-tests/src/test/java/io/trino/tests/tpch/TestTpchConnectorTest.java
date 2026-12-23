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
package io.trino.tests.tpch;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.trino.Session;
import io.trino.operator.OperatorStats;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.type.Type;
import io.trino.sql.planner.planprinter.IoPlanPrinter;
import io.trino.sql.planner.planprinter.IoPlanPrinter.EstimatedStatsAndCost;
import io.trino.sql.planner.planprinter.IoPlanPrinter.FormattedDomain;
import io.trino.sql.planner.planprinter.IoPlanPrinter.FormattedMarker;
import io.trino.sql.planner.planprinter.IoPlanPrinter.FormattedRange;
import io.trino.testing.BaseConnectorTest;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.TestingConnectorBehavior;
import io.trino.type.TypeDeserializer;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.Optional;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.limit;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.planprinter.IoPlanPrinter.FormattedMarker.Bound.ABOVE;
import static io.trino.sql.planner.planprinter.IoPlanPrinter.FormattedMarker.Bound.BELOW;
import static io.trino.sql.planner.planprinter.IoPlanPrinter.FormattedMarker.Bound.EXACTLY;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTpchConnectorTest
        extends BaseConnectorTest
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return TpchQueryRunner.builder().build();
    }

    @Override
    protected boolean hasBehavior(TestingConnectorBehavior connectorBehavior)
    {
        return switch (connectorBehavior) {
            case SUPPORTS_ADD_COLUMN,
                 SUPPORTS_ARRAY,
                 SUPPORTS_COMMENT_ON_COLUMN,
                 SUPPORTS_COMMENT_ON_TABLE,
                 SUPPORTS_CREATE_MATERIALIZED_VIEW,
                 SUPPORTS_CREATE_SCHEMA,
                 SUPPORTS_CREATE_TABLE,
                 SUPPORTS_CREATE_VIEW,
                 SUPPORTS_DELETE,
                 SUPPORTS_INSERT,
                 SUPPORTS_LIMIT_PUSHDOWN,
                 SUPPORTS_MAP_TYPE,
                 SUPPORTS_MERGE,
                 SUPPORTS_RENAME_COLUMN,
                 SUPPORTS_RENAME_TABLE,
                 SUPPORTS_ROW_TYPE,
                 SUPPORTS_SET_COLUMN_TYPE,
                 SUPPORTS_TOPN_PUSHDOWN,
                 SUPPORTS_UPDATE -> false;
            default -> super.hasBehavior(connectorBehavior);
        };
    }

    @Test
    public void testIoExplain()
    {
        String query = "SELECT * FROM orders";
        MaterializedResult result = computeActual("EXPLAIN (TYPE IO, FORMAT JSON) " + query);
        EstimatedStatsAndCost scanEstimate = new EstimatedStatsAndCost(15000.0, 1597294.0, 1597294.0, 0.0, 0.0);
        EstimatedStatsAndCost totalEstimate = new EstimatedStatsAndCost(15000.0, 1597294.0, 1597294.0, 0.0, 1597294.0);

        IoPlanPrinter.IoPlan.TableColumnInfo input = new IoPlanPrinter.IoPlan.TableColumnInfo(
                new CatalogSchemaTableName("tpch", "tiny", "orders"),
                new IoPlanPrinter.Constraint(
                        false,
                        ImmutableSet.of(
                                new IoPlanPrinter.ColumnConstraint(
                                        "orderstatus",
                                        createVarcharType(1),
                                        new IoPlanPrinter.FormattedDomain(
                                                false,
                                                ImmutableSet.of(
                                                        new IoPlanPrinter.FormattedRange(
                                                                new IoPlanPrinter.FormattedMarker(Optional.of("F"), EXACTLY),
                                                                new IoPlanPrinter.FormattedMarker(Optional.of("F"), EXACTLY)),
                                                        new IoPlanPrinter.FormattedRange(
                                                                new IoPlanPrinter.FormattedMarker(Optional.of("O"), EXACTLY),
                                                                new IoPlanPrinter.FormattedMarker(Optional.of("O"), EXACTLY)),
                                                        new IoPlanPrinter.FormattedRange(
                                                                new IoPlanPrinter.FormattedMarker(Optional.of("P"), EXACTLY),
                                                                new IoPlanPrinter.FormattedMarker(Optional.of("P"), EXACTLY))))))),
                scanEstimate);

        JsonMapper jsonMapper = new JsonMapperProvider()
                .withJsonDeserializers(ImmutableMap.of(Type.class, new TypeDeserializer(getQueryRunner().getPlannerContext().getTypeManager())))
                .get();
        JsonCodec<IoPlanPrinter.IoPlan> codec = new JsonCodecFactory(jsonMapper).jsonCodec(IoPlanPrinter.IoPlan.class);

        assertThat(codec.fromJson((String) getOnlyElement(result.getOnlyColumnAsSet()))).isEqualTo(new IoPlanPrinter.IoPlan(ImmutableSet.of(input), Optional.empty(), totalEstimate));
    }

    @Test
    public void testIoExplainFloatingPointRanges()
    {
        FormattedMarker lowUnbounded = new FormattedMarker(Optional.empty(), ABOVE);
        FormattedMarker highUnbounded = new FormattedMarker(Optional.empty(), BELOW);
        FormattedMarker negativeInfinity = new FormattedMarker(Optional.of("-Infinity"), EXACTLY);
        FormattedMarker positiveInfinity = new FormattedMarker(Optional.of("Infinity"), EXACTLY);

        assertIoExplainDomain("totalprice > 5.0", new FormattedRange(new FormattedMarker(Optional.of("5.0E0"), ABOVE), highUnbounded));
        assertIoExplainDomain("totalprice < 5.0", new FormattedRange(lowUnbounded, new FormattedMarker(Optional.of("5.0E0"), BELOW)));
        assertIoExplainDomain("totalprice >= -infinity()", new FormattedRange(lowUnbounded, highUnbounded));
        assertIoExplainDomain("totalprice > -infinity()", new FormattedRange(new FormattedMarker(Optional.of("-Infinity"), ABOVE), highUnbounded));
        assertIoExplainDomain("totalprice < infinity()", new FormattedRange(lowUnbounded, new FormattedMarker(Optional.of("Infinity"), BELOW)));
        assertIoExplainDomain("totalprice = -infinity()", new FormattedRange(negativeInfinity, negativeInfinity));
        assertIoExplainDomain("totalprice = infinity()", new FormattedRange(positiveInfinity, positiveInfinity));
        FormattedMarker nan = new FormattedMarker(Optional.of("NaN"), EXACTLY);
        assertIoExplainDomain(
                "totalprice <> 5.0",
                new FormattedRange(lowUnbounded, new FormattedMarker(Optional.of("5.0E0"), BELOW)),
                new FormattedRange(new FormattedMarker(Optional.of("5.0E0"), ABOVE), highUnbounded),
                new FormattedRange(nan, nan));
    }

    private void assertIoExplainDomain(String predicate, FormattedRange... ranges)
    {
        String json = (String) computeActual("EXPLAIN (TYPE IO, FORMAT JSON) SELECT * FROM orders WHERE " + predicate).getOnlyValue();
        JsonMapper jsonMapper = new JsonMapperProvider()
                .withJsonDeserializers(ImmutableMap.of(Type.class, new TypeDeserializer(getQueryRunner().getPlannerContext().getTypeManager())))
                .get();
        IoPlanPrinter.IoPlan plan = new JsonCodecFactory(jsonMapper).jsonCodec(IoPlanPrinter.IoPlan.class).fromJson(json);
        assertThat(getOnlyElement(plan.getInputTableColumnInfos()).getConstraint().getColumnConstraints())
                .filteredOn(column -> column.getColumnName().equals("totalprice"))
                .extracting(IoPlanPrinter.ColumnConstraint::getDomain)
                .containsExactly(new FormattedDomain(false, ImmutableSet.copyOf(ranges)));
    }

    @Test
    public void testAnalyzePropertiesSystemTable()
    {
        assertQuery("SELECT COUNT(*) FROM system.metadata.analyze_properties WHERE catalog_name = 'tpch'", "SELECT 0");
    }

    @Test
    public void testAnalyze()
    {
        assertUpdate("ANALYZE orders", 15000);
        assertQueryFails("ANALYZE orders WITH (foo = 'bar')", "line 1:22: Catalog 'tpch' analyze property 'foo' does not exist");
    }

    @Test
    public void testPreSortedInput()
    {
        // TPCH connector produces pre-sorted data for orders and lineitem tables
        assertThat(query("SELECT * FROM orders ORDER BY orderkey ASC NULLS FIRST LIMIT 10"))
                .matches(anyTree(limit(
                        10,
                        ImmutableList.of(),
                        true,
                        ImmutableList.of("orderkey"),
                        tableScan("orders", ImmutableMap.of("orderkey", "orderkey")))));
        assertThat(query("SELECT * FROM lineitem ORDER BY orderkey ASC NULLS FIRST LIMIT 10"))
                .matches(anyTree(limit(
                        10,
                        ImmutableList.of(),
                        true,
                        ImmutableList.of("orderkey"),
                        tableScan("lineitem", ImmutableMap.of("orderkey", "orderkey")))));
        assertThat(query("SELECT * FROM lineitem ORDER BY orderkey ASC NULLS FIRST, linenumber ASC NULLS FIRST LIMIT 10"))
                .matches(anyTree(limit(
                        10,
                        ImmutableList.of(),
                        true,
                        ImmutableList.of("orderkey", "linenumber"),
                        tableScan("lineitem", ImmutableMap.of("orderkey", "orderkey", "linenumber", "linenumber")))));
        assertExplain(
                "EXPLAIN SELECT * FROM lineitem ORDER BY orderkey ASC NULLS FIRST, linenumber LIMIT 10",
                "\\QTopNPartial[count = 10, orderBy = [orderkey ASC NULLS FIRST, linenumber ASC NULLS LAST]]");
        assertExplain(
                "EXPLAIN SELECT * FROM lineitem ORDER BY orderkey ASC LIMIT 10",
                "\\QTopNPartial[count = 10, orderBy = [orderkey ASC NULLS LAST]]");

        assertQuery(
                "SELECT * FROM lineitem WHERE orderkey IS NOT NULL ORDER BY orderkey ASC NULLS FIRST LIMIT 10",
                "SELECT * FROM lineitem ORDER BY orderkey ASC LIMIT 10");
    }

    @Test
    public void testBoundedLocalMerge()
    {
        assertQueryStats(
                getSession(),
                "SELECT orderkey FROM orders ORDER BY orderkey DESC LIMIT 10",
                stats -> {
                    assertThat(stats.getOperatorSummaries()).extracting(OperatorStats::getOperatorType)
                            .doesNotContain("LimitOperator");
                    assertThat(stats.getOperatorSummaries())
                            .filteredOn(operator -> operator.getOperatorType().equals("LocalMergeSourceOperator"))
                            .singleElement()
                            .satisfies(operator -> assertThat(operator.getOutputPositions()).isBetween(1L, 10 * operator.getTotalDrivers()));
                },
                result -> assertThat(result.getRowCount()).isEqualTo(10));
    }

    @Test
    public void testBoundedRemoteMerge()
    {
        assertQueryStats(
                getSession(),
                "SELECT orderkey FROM (SELECT orderkey FROM orders ORDER BY orderkey DESC LIMIT ALL) ORDER BY orderkey DESC LIMIT 10",
                stats -> assertThat(stats.getOperatorSummaries())
                        .filteredOn(operator -> operator.getOperatorType().equals("MergeOperator"))
                        .singleElement()
                        .satisfies(operator -> assertThat(operator.getOutputPositions()).isEqualTo(10)),
                result -> assertThat(result.getRowCount()).isEqualTo(10));
    }

    @Test
    @Override
    public void testShowTables()
    {
        assertQuerySucceeds(createSession("sf1"), "SHOW TABLES");
        assertQuerySucceeds(createSession("sf1.0"), "SHOW TABLES");
        assertQuerySucceeds("SHOW TABLES FROM sf1");
        assertQuerySucceeds("SHOW TABLES FROM \"sf1.0\"");
        assertQueryFails("SHOW TABLES FROM sf0", "line 1:1: Schema 'sf0' does not exist");
    }

    @Test
    @Override
    public void testShowCreateTable()
    {
        assertThat(computeActual("SHOW CREATE TABLE orders").getOnlyValue())
                .isEqualTo(
                        """
                        CREATE TABLE tpch.tiny.orders (
                           orderkey bigint NOT NULL,
                           custkey bigint NOT NULL,
                           orderstatus varchar(1) NOT NULL,
                           totalprice double NOT NULL,
                           orderdate date NOT NULL,
                           orderpriority varchar(15) NOT NULL,
                           clerk varchar(15) NOT NULL,
                           shippriority integer NOT NULL,
                           comment varchar(79) NOT NULL
                        )\
                        """);
    }

    @Test
    @Override
    public void testPredicateReflectedInExplain()
    {
        // this connector specific test is supplementary to the generic one
        super.testPredicateReflectedInExplain();

        // TPCH connector supports predicate pushdown for e.g. orderstatus
        assertExplain(
                "EXPLAIN SELECT orderkey FROM orders WHERE orderstatus = 'F'",
                "\\Q:: [[F]]");
    }

    private Session createSession(String schemaName)
    {
        return testSessionBuilder()
                .setSource("test")
                .setCatalog("tpch")
                .setSchema(schemaName)
                .build();
    }
}
