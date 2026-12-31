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
package io.trino.sql.planner.planprinter;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.cost.LocalCostEstimate;
import io.trino.cost.PlanCostEstimate;
import io.trino.cost.PlanNodeStatsAndCostSummary;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.RowType;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Double.NaN;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTextRenderer
{
    @Test
    public void testAppendIndentedMatchesMultilineRegex()
    {
        List<String> inputs = ImmutableList.of(
                "",
                "a",
                "single line",
                "\n",
                "\r",
                "\r\n",
                "a\n",
                "a\r",
                "a\r\n",
                "a\nb",
                "a\rb",
                "a\r\nb",
                "\na",
                "\ra",
                "\r\na",
                "a\n\n",
                "a\n\nb",
                "a\r\n\r\n",
                "a\r\n\r\nb",
                "a\r\r",
                "a\r\rb",
                "a\n\r",
                "a\n\rb",
                "a\u0085b",
                "a\u0085",
                "\u0085",
                "a\u2028b",
                "a\u2028",
                "a\u2029b",
                "a\u2029",
                "\u0085\n",
                "\r\u0085",
                "\uD83D\uDE00\n\uD83D\uDE00",
                "\uD83D\uDE00\u2028\uD83D\uDE00");

        List<String> indents = ImmutableList.of("", "    ", "\u2502   ", "   \u2502   ");

        StringBuilder inputBuffer = new StringBuilder();
        for (String indent : indents) {
            for (String input : inputs) {
                String expected = input.replaceAll("(?m)^", indent);
                String description = "input=%s, indent=%s".formatted(escapeControlChars(input), escapeControlChars(indent));

                StringBuilder fromString = new StringBuilder();
                TextRenderer.appendIndented(fromString, input, indent);
                assertThat(fromString.toString())
                        .as(description)
                        .isEqualTo(expected);

                inputBuffer.setLength(0);
                inputBuffer.append(input);
                StringBuilder fromStringBuilder = new StringBuilder("prefix:");
                TextRenderer.appendIndented(fromStringBuilder, inputBuffer, indent);
                assertThat(fromStringBuilder.toString())
                        .as(description)
                        .isEqualTo("prefix:" + expected);
            }
        }
    }

    @Test
    public void testRenderMultilineDetailsEdgeCases()
    {
        assertSingleNodeDetails(
                ImmutableList.of(),
                """
                Values[]
                    Layout: [a:bigint]
                """);

        // An empty detail renders as an empty line
        assertSingleNodeDetails(
                ImmutableList.of(""),
                """
                Values[]
                    Layout: [a:bigint]

                """);

        // Two empty details join to "\n", which indents once and already ends with '\n'
        assertSingleNodeDetails(
                ImmutableList.of("", ""),
                """
                Values[]
                    Layout: [a:bigint]
                   \s
                """);

        // Trailing newline in detail does not emit a duplicate newline
        assertSingleNodeDetails(
                ImmutableList.of("line1\n"),
                """
                Values[]
                    Layout: [a:bigint]
                    line1
                """);

        // Detail followed by empty string joins to "line1\n"
        assertSingleNodeDetails(
                ImmutableList.of("line1", ""),
                """
                Values[]
                    Layout: [a:bigint]
                    line1
                """);

        // Blank line and mixed CRLF / CR / LF / Unicode line terminators
        assertSingleNodeDetails(
                ImmutableList.of("line1\r\nline2\n\nline4\rline5\u0085line6\u2028line7\u2029line8"),
                "Values[]\n" +
                        "    Layout: [a:bigint]\n" +
                        "    line1\r\n" +
                        "    line2\n" +
                        "    \n" +
                        "    line4\r" +
                        "    line5\u0085" +
                        "    line6\u2028" +
                        "    line7\u2029" +
                        "    line8\n");

        // Joining a detail ending in '\r' with the next detail via '\n' forms CRLF ("\r\n")
        assertSingleNodeDetails(
                ImmutableList.of("first\r", "second"),
                """
                Values[]
                    Layout: [a:bigint]
                    first\r
                    second
                """);
    }

    @Test
    public void testRenderMultilineLayout()
    {
        PlanNode rootNode = new ValuesNode(new PlanNodeId("0"), 0);
        PlanRepresentation plan = new PlanRepresentation(rootNode, Optional.empty(), Optional.empty(), Optional.empty());
        plan.addNode(new NodeRepresentation(
                new PlanNodeId("0"),
                "Project",
                "ProjectNode",
                ImmutableMap.of(),
                ImmutableList.of(new Symbol(RowType.rowType(RowType.field("col\nname", BIGINT)), "r")),
                Optional.empty(),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.empty(),
                Metrics.EMPTY,
                ImmutableList.of(),
                ImmutableList.of()));

        assertThat(new TextRenderer(false, 0).render(plan))
                .isEqualTo(
                        """
                        Project[]
                            Layout: [r:row("col
                            name" bigint)]
                        """);
    }

    @Test
    public void testRenderComplexNestedPlan()
    {
        PlanNode rootNode = new ValuesNode(new PlanNodeId("0"), 0);
        PlanRepresentation plan = new PlanRepresentation(
                rootNode,
                Optional.of(new Duration(100, MILLISECONDS)),
                Optional.of(new Duration(200, MILLISECONDS)),
                Optional.of(new Duration(50, MILLISECONDS)));

        BasicOperatorStats probeStats = new BasicOperatorStats(
                2,
                100,
                5000.0,
                new Metrics(ImmutableMap.of(
                        "zeroHist", TDigestHistogram.fromValue(0),
                        "nonEmptyHist", TDigestHistogram.fromValue(10),
                        "rows", new LongCount(100))),
                new Metrics(ImmutableMap.of("connCount", new LongCount(3))));
        BasicOperatorStats buildStats = new BasicOperatorStats(
                2,
                50,
                1250.0,
                Metrics.EMPTY,
                Metrics.EMPTY);

        PlanNodeStats joinStats = new PlanNodeStats(
                new PlanNodeId("0"),
                new Duration(100, MILLISECONDS),
                new Duration(50, MILLISECONDS),
                new Duration(25, MILLISECONDS),
                150,
                DataSize.of(10, KILOBYTE),
                DataSize.of(10, KILOBYTE),
                new Duration(5, MILLISECONDS),
                1,
                DataSize.of(2, KILOBYTE),
                DataSize.of(1, KILOBYTE),
                ImmutableMap.of(
                        "LookupJoinOperator", probeStats,
                        "HashBuilderOperator", buildStats),
                new Metrics(ImmutableMap.of("outMetric", new LongCount(7))));

        NodeRepresentation initialChild = new NodeRepresentation(
                new PlanNodeId("init"),
                "InitialScan",
                "TableScanNode",
                ImmutableMap.of("table", "initial_table"),
                ImmutableList.of(new Symbol(BIGINT, "a")),
                Optional.empty(),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.empty(),
                Metrics.EMPTY,
                ImmutableList.of(),
                ImmutableList.of());

        NodeRepresentation grandChild = new NodeRepresentation(
                new PlanNodeId("3"),
                "TableScan",
                "TableScanNode",
                ImmutableMap.of("table", "orders"),
                ImmutableList.of(new Symbol(BIGINT, "a")),
                Optional.empty(),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.empty(),
                Metrics.EMPTY,
                ImmutableList.of(),
                ImmutableList.of());
        grandChild.appendDetails("a := a:bigint");

        NodeRepresentation leftChild = new NodeRepresentation(
                new PlanNodeId("1"),
                "Filter",
                "FilterNode",
                ImmutableMap.of("filterPredicate", "(a > 0)", "emptyVal", "", "emptyList", "[]"),
                ImmutableList.of(new Symbol(BIGINT, "a")),
                Optional.empty(),
                ImmutableList.of(
                        PlanNodeStatsEstimate.builder().setOutputRowCount(100).build(),
                        PlanNodeStatsEstimate.unknown()),
                ImmutableList.of(
                        new PlanCostEstimate(2048, 4096, 1024, 512, LocalCostEstimate.of(2048, 4096, 512)),
                        PlanCostEstimate.infinite()),
                Optional.empty(),
                Metrics.EMPTY,
                ImmutableList.of(new PlanNodeId("3")),
                ImmutableList.of());
        leftChild.appendDetails("predicate := (a > 0)");

        NodeRepresentation rightChild = new NodeRepresentation(
                new PlanNodeId("2"),
                "Values",
                "ValuesNode",
                ImmutableMap.of(),
                ImmutableList.of(new Symbol(VARCHAR, "b")),
                Optional.empty(),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.empty(),
                Metrics.EMPTY,
                ImmutableList.of(),
                ImmutableList.of());
        rightChild.appendDetails("('x')");
        rightChild.appendDetails("('y')");

        NodeRepresentation root = new NodeRepresentation(
                new PlanNodeId("0"),
                "InnerJoin",
                "JoinNode",
                ImmutableMap.of("criteria", "(a = b)", "skipped", "[]", "distribution", "PARTITIONED"),
                ImmutableList.of(new Symbol(BIGINT, "a"), new Symbol(VARCHAR, "b")),
                Optional.of(joinStats),
                ImmutableList.of(PlanNodeStatsEstimate.builder().setOutputRowCount(10).build()),
                ImmutableList.of(new PlanCostEstimate(1024, 2048, 0, 512, LocalCostEstimate.of(1024, 2048, 512))),
                Optional.of(new PlanNodeStatsAndCostSummary(NaN, POSITIVE_INFINITY, POSITIVE_INFINITY, 0, 1024)),
                new Metrics(ImmutableMap.of("splits", new LongCount(4))),
                ImmutableList.of(new PlanNodeId("1"), new PlanNodeId("2")),
                ImmutableList.of(new PlanNodeId("init")));
        root.appendDetails("distribution = PARTITIONED");
        root.appendDetails("dynamicFilterAssignments = {df -> #1}");

        plan.addNode(root);
        plan.addInitialNode(initialChild);
        plan.addNode(leftChild);
        plan.addNode(grandChild);
        plan.addNode(rightChild);

        assertThat(new TextRenderer(false, 1).render(plan))
                .isEqualTo(
                        """
                            InnerJoin[criteria = (a = b), distribution = PARTITIONED]
                            \u2502   Layout: [a:bigint, b:varchar]
                            \u2502   Estimates: {rows: 10 (640B), cpu: 1k, memory: 2kB, network: 512B}
                            \u2502   CPU: 50.00ms (50.00%), Scheduled: 100.00ms (50.00%), Blocked: 25.00ms (50.00%), Output: 1 row (2kB), Spilled: 1kB
                            \u2502   Left (probe) Input avg.: 50.00 rows, Input std.dev.: 0.00%
                            \u2502   Right (build) Input avg.: 25.00 rows, Input std.dev.: 0.00%
                            \u2502   distribution = PARTITIONED
                            \u2502   dynamicFilterAssignments = {df -> #1}
                            \u2514\u2500 InitialScan[table = initial_table]
                                   Layout: [a:bigint]
                            \u251c\u2500 Filter[filterPredicate = (a > 0)]
                            \u2502  \u2502   Layout: [a:bigint]
                            \u2502  \u2502   Estimates: {rows: 100 (900B), cpu: 2k, memory: 4kB, network: 512B}/{rows: ? (?), cpu: ?, memory: ?, network: ?}
                            \u2502  \u2502   predicate := (a > 0)
                            \u2502  \u2514\u2500 TableScan[table = orders]
                            \u2502         Layout: [a:bigint]
                            \u2502         a := a:bigint
                            \u2514\u2500 Values[]
                                   Layout: [b:varchar]
                                   ('x')
                                   ('y')
                        """);

        assertThat(new TextRenderer(true, 0).render(plan))
                .isEqualTo(
                        """
                        InnerJoin[criteria = (a = b), distribution = PARTITIONED]
                        \u2502   Layout: [a:bigint, b:varchar]
                        \u2502   Reorder joins cost : {rows: ? (+\u221E), cpu: +\u221E, memory: 0B, network: 1kB}
                        \u2502   Estimates: {rows: 10 (640B), cpu: 1k, memory: 2kB, network: 512B}
                        \u2502   CPU: 50.00ms (50.00%), Scheduled: 100.00ms (50.00%), Blocked: 25.00ms (50.00%), Output: 1 row (2kB), Spilled: 1kB
                        \u2502   Left (probe) connector metrics:
                        \u2502     'connCount' = LongCount{total=3}
                        \u2502   splits generation metrics:
                        \u2502     'splits' = LongCount{total=4}
                        \u2502   Left (probe) metrics:
                        \u2502     'nonEmptyHist' = {count=1, p01=10.00, p05=10.00, p10=10.00, p25=10.00, p50=10.00, p75=10.00, p90=10.00, p95=10.00, p99=10.00, min=10.00, max=10.00}
                        \u2502     'rows' = LongCount{total=100}
                        \u2502   Output metrics:
                        \u2502     'outMetric' = LongCount{total=7}
                        \u2502   Left (probe) Input avg.: 50.00 rows, Input std.dev.: 0.00%
                        \u2502   Right (build) Input avg.: 25.00 rows, Input std.dev.: 0.00%
                        \u2502   distribution = PARTITIONED
                        \u2502   dynamicFilterAssignments = {df -> #1}
                        \u2514\u2500 InitialScan[table = initial_table]
                               Layout: [a:bigint]
                        \u251c\u2500 Filter[filterPredicate = (a > 0)]
                        \u2502  \u2502   Layout: [a:bigint]
                        \u2502  \u2502   Estimates: {rows: 100 (900B), cpu: 2k, memory: 4kB, network: 512B}/{rows: ? (?), cpu: ?, memory: ?, network: ?}
                        \u2502  \u2502   predicate := (a > 0)
                        \u2502  \u2514\u2500 TableScan[table = orders]
                        \u2502         Layout: [a:bigint]
                        \u2502         a := a:bigint
                        \u2514\u2500 Values[]
                               Layout: [b:varchar]
                               ('x')
                               ('y')
                        """);
    }

    private static void assertSingleNodeDetails(List<String> details, String expected)
    {
        PlanNode rootNode = new ValuesNode(new PlanNodeId("0"), 0);
        PlanRepresentation plan = new PlanRepresentation(rootNode, Optional.empty(), Optional.empty(), Optional.empty());
        NodeRepresentation node = new NodeRepresentation(
                new PlanNodeId("0"),
                "Values",
                "ValuesNode",
                ImmutableMap.of(),
                ImmutableList.of(new Symbol(BIGINT, "a")),
                Optional.empty(),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.empty(),
                Metrics.EMPTY,
                ImmutableList.of(),
                ImmutableList.of());
        for (String detail : details) {
            node.appendDetails("%s", detail);
        }
        plan.addNode(node);

        assertThat(new TextRenderer(false, 0).render(plan)).isEqualTo(expected);
    }

    private static String escapeControlChars(String value)
    {
        StringBuilder result = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\n' -> result.append("\\n");
                case '\r' -> result.append("\\r");
                default -> {
                    if (c < 0x20 || c >= 0x7F) {
                        result.append("\\u%04x".formatted((int) c));
                    }
                    else {
                        result.append(c);
                    }
                }
            }
        }
        return result.toString();
    }
}
