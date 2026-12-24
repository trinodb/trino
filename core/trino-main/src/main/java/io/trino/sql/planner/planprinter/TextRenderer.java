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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.trino.cost.PlanNodeStatsAndCostSummary;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static java.lang.Double.NEGATIVE_INFINITY;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.lang.Double.isFinite;
import static java.lang.Double.isNaN;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class TextRenderer
        implements Renderer<String>
{
    private final boolean verbose;
    private final int level;

    public TextRenderer(boolean verbose, int level)
    {
        this.verbose = verbose;
        this.level = level;
    }

    @Override
    public String render(PlanRepresentation plan)
    {
        StringBuilder output = new StringBuilder();
        // Scratch space for one node section at a time; each use resets it
        // and finishes before recursing into children, which overwrite it.
        StringBuilder nodeBuffer = new StringBuilder();
        NodeRepresentation root = plan.getRoot();
        boolean hasChildren = hasChildren(root, plan);
        writeTextOutput(output, nodeBuffer, plan, Indent.newInstance(level, hasChildren), root, false);
        return output.toString();
    }

    private void writeTextOutput(
            StringBuilder output,
            StringBuilder nodeBuffer,
            PlanRepresentation plan,
            Indent indent,
            NodeRepresentation node,
            boolean isAdaptivePlanInitialNode)
    {
        output.append(indent.nodeIndent()).append(node.getName()).append('[');
        boolean firstDescriptor = true;
        for (Map.Entry<String, String> entry : node.getDescriptor().entrySet()) {
            String value = entry.getValue();
            if (value.isEmpty() || value.equals("[]")) {
                continue;
            }
            if (!firstDescriptor) {
                output.append(", ");
            }
            output.append(entry.getKey()).append(" = ").append(value);
            firstDescriptor = false;
        }
        output.append("]\n");

        printNodeDetails(output, nodeBuffer, plan, indent.detailIndent(), node);

        // Print the initial children first, then the children
        printChildren(output, nodeBuffer, plan, node.getInitialChildren(), indent, true);
        printChildren(output, nodeBuffer, plan, node.getChildren(), indent, isAdaptivePlanInitialNode);
    }

    private void printNodeDetails(
            StringBuilder output,
            StringBuilder nodeBuffer,
            PlanRepresentation plan,
            String detailIndent,
            NodeRepresentation node)
    {
        nodeBuffer.setLength(0);
        nodeBuffer.append("Layout: [");
        List<Symbol> outputs = node.getOutputs();
        for (int i = 0; i < outputs.size(); i++) {
            if (i > 0) {
                nodeBuffer.append(", ");
            }
            Symbol symbol = outputs.get(i);
            nodeBuffer.append(symbol.name()).append(':').append(symbol.type());
        }
        nodeBuffer.append("]\n");
        appendIndented(output, nodeBuffer, detailIndent);

        printReorderJoinStatsAndCost(output, detailIndent, node);
        printEstimates(output, detailIndent, node.getEstimates());

        nodeBuffer.setLength(0);
        printStats(nodeBuffer, plan, node);
        appendIndented(output, nodeBuffer, detailIndent);

        List<String> details = node.getDetails();
        if (!details.isEmpty()) {
            CharSequence joinedDetails;
            if (details.size() == 1) {
                joinedDetails = details.getFirst();
            }
            else {
                nodeBuffer.setLength(0);
                for (int i = 0; i < details.size(); i++) {
                    if (i > 0) {
                        nodeBuffer.append('\n');
                    }
                    nodeBuffer.append(details.get(i));
                }
                joinedDetails = nodeBuffer;
            }
            appendIndented(output, joinedDetails, detailIndent);
            if (joinedDetails.isEmpty() || joinedDetails.charAt(joinedDetails.length() - 1) != '\n') {
                output.append('\n');
            }
        }
    }

    private void printChildren(
            StringBuilder output,
            StringBuilder nodeBuffer,
            PlanRepresentation plan,
            List<PlanNodeId> childrenIds,
            Indent indent,
            boolean isAdaptivePlanInitialNode)
    {
        if (childrenIds.isEmpty()) {
            return;
        }

        List<NodeRepresentation> children = new ArrayList<>(childrenIds.size());
        for (PlanNodeId childId : childrenIds) {
            Optional<NodeRepresentation> child = isAdaptivePlanInitialNode ? plan.getInitialNode(childId) : plan.getNode(childId);
            child.ifPresent(children::add);
        }

        for (int i = 0; i < children.size(); i++) {
            NodeRepresentation child = children.get(i);
            writeTextOutput(output, nodeBuffer, plan, indent.forChild(i == children.size() - 1, hasChildren(child, plan)), child, isAdaptivePlanInitialNode);
        }
    }

    private void printStats(StringBuilder output, PlanRepresentation plan, NodeRepresentation node)
    {
        if (node.getStats().isEmpty() || !(plan.getTotalCpuTime().isPresent() && plan.getTotalScheduledTime().isPresent() && plan.getTotalBlockedTime().isPresent())) {
            return;
        }

        PlanNodeStats nodeStats = node.getStats().get();

        double scheduledTimeFraction = 100.0d * nodeStats.getPlanNodeScheduledTime().toMillis() / plan.getTotalScheduledTime().get().toMillis();
        double cpuTimeFraction = 100.0d * nodeStats.getPlanNodeCpuTime().toMillis() / plan.getTotalCpuTime().get().toMillis();
        double blockedTimeFraction = 100.0d * nodeStats.getPlanNodeBlockedTime().toMillis() / plan.getTotalBlockedTime().get().toMillis();

        output.append(format(
                "CPU: %s (%s%%), Scheduled: %s (%s%%), Blocked: %s (%s%%)",
                nodeStats.getPlanNodeCpuTime().convertToMostSuccinctTimeUnit(),
                formatDouble(cpuTimeFraction),
                nodeStats.getPlanNodeScheduledTime().convertToMostSuccinctTimeUnit(),
                formatDouble(scheduledTimeFraction),
                nodeStats.getPlanNodeBlockedTime().convertToMostSuccinctTimeUnit(),
                formatDouble(blockedTimeFraction)));

        output.append(format(", Output: %s (%s)", formatPositions(nodeStats.getPlanNodeOutputPositions()), nodeStats.getPlanNodeOutputDataSize().toString()));
        if (nodeStats.getPlanNodeSpilledDataSize().toBytes() > 0) {
            output.append(format(", Spilled: %s", nodeStats.getPlanNodeSpilledDataSize()));
        }
        output.append("\n");

        printMetrics(output, "connector metrics:", BasicOperatorStats::getConnectorMetrics, nodeStats);
        printConnectorSplitSourceMetrics(output, node);
        printMetrics(output, "metrics:", BasicOperatorStats::getMetrics, nodeStats);
        printOutputOperatorMetrics(output, nodeStats);
        printDistributions(output, nodeStats);
    }

    private void printMetrics(StringBuilder output, String label, Function<BasicOperatorStats, Metrics> metricsGetter, PlanNodeStats stats)
    {
        if (!verbose) {
            return;
        }

        Map<String, String> translatedOperatorTypes = translateOperatorTypes(stats.getOperatorTypes());
        for (String operator : translatedOperatorTypes.keySet()) {
            String translatedOperatorType = translatedOperatorTypes.get(operator);
            Map<String, Metric<?>> metrics = metricsGetter.apply(stats.getOperatorStats().get(operator)).getMetrics();

            printMetrics(output, translatedOperatorType + label, metrics);
        }
    }

    private void printConnectorSplitSourceMetrics(StringBuilder output, NodeRepresentation node)
    {
        if (!verbose) {
            return;
        }
        Metrics metrics = node.getSplitSourceMetrics();
        printMetrics(output, "splits generation metrics:", metrics.getMetrics());
    }

    private void printOutputOperatorMetrics(StringBuilder output, PlanNodeStats stats)
    {
        if (!verbose) {
            return;
        }
        printMetrics(output, "Output metrics:", stats.getOutputOperatorMetrics().getMetrics());
    }

    private void printMetrics(StringBuilder output, String label, Map<String, Metric<?>> metrics)
    {
        // filter out empty distributions
        metrics = metrics.entrySet().stream()
                .filter(entry -> {
                    if (!(entry.getValue() instanceof TDigestHistogram histogram)) {
                        return true;
                    }

                    return histogram.getMin() != 0. || histogram.getMax() != 0.;
                })
                .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));

        if (metrics.isEmpty()) {
            return;
        }

        output.append(label).append("\n");
        Map<String, Metric<?>> sortedMap = new TreeMap<>(metrics);
        sortedMap.forEach((name, metric) -> output.append(format("  '%s' = %s\n", name, metric)));
    }

    private void printDistributions(StringBuilder output, PlanNodeStats stats)
    {
        Map<String, Double> inputAverages = stats.getOperatorInputPositionsAverages();
        Map<String, Double> inputStdDevs = stats.getOperatorInputPositionsStdDevs();
        Map<String, String> translatedOperatorTypes = translateOperatorTypes(stats.getOperatorTypes());

        for (String operator : translatedOperatorTypes.keySet()) {
            String translatedOperatorType = translatedOperatorTypes.get(operator);
            double inputAverage = inputAverages.get(operator);

            output.append(translatedOperatorType);
            output.append(format(
                    Locale.US,
                    "Input avg.: %s rows, Input std.dev.: %s%%\n",
                    formatDouble(inputAverage),
                    formatDouble(100.0d * inputStdDevs.get(operator) / inputAverage)));
        }
    }

    private static Map<String, String> translateOperatorTypes(Set<String> operators)
    {
        if (operators.size() == 1) {
            // don't display operator (plan node) name again
            return ImmutableMap.of(getOnlyElement(operators), "");
        }

        if (operators.contains("LookupJoinOperator") && operators.contains("HashBuilderOperator")) {
            // join plan node
            return ImmutableMap.of(
                    "LookupJoinOperator", "Left (probe) ",
                    "HashBuilderOperator", "Right (build) ");
        }

        if (operators.contains("HashJoinOperator")) {
            if (operators.contains("HashBuilderSink")) {
                return ImmutableMap.of(
                        "HashJoinOperator", "Left (probe) ",
                        "HashBuilderSink", "Right (build) ");
            }
            if (operators.contains("HashBuildStagingSink")) {
                return ImmutableMap.of(
                        "HashJoinOperator", "Left (probe) ",
                        "HashBuildStagingSink", "Right (build) ");
            }
        }

        return ImmutableMap.of();
    }

    private void printReorderJoinStatsAndCost(StringBuilder output, String detailIndent, NodeRepresentation node)
    {
        if (!verbose) {
            return;
        }
        Optional<PlanNodeStatsAndCostSummary> reorderJoinStatsAndCost = node.getReorderJoinStatsAndCost();
        if (reorderJoinStatsAndCost.isPresent()) {
            output.append(detailIndent).append("Reorder joins cost : ");
            appendPlanNodeStatsAndCostSummary(output, reorderJoinStatsAndCost.get());
            output.append('\n');
        }
    }

    private static void printEstimates(StringBuilder output, String detailIndent, List<PlanNodeStatsAndCostSummary> estimates)
    {
        if (estimates.isEmpty()) {
            return;
        }
        output.append(detailIndent).append("Estimates: ");
        for (int i = 0; i < estimates.size(); i++) {
            if (i > 0) {
                output.append('/');
            }
            appendPlanNodeStatsAndCostSummary(output, estimates.get(i));
        }
        output.append('\n');
    }

    private static void appendPlanNodeStatsAndCostSummary(StringBuilder output, PlanNodeStatsAndCostSummary stats)
    {
        requireNonNull(stats, "stats is null");
        output.append("{rows: ");
        appendAsLong(output, stats.getOutputRowCount());
        output.append(" (");
        output.append(formatAsDataSize(stats.getOutputSizeInBytes()));
        output.append("), cpu: ");
        appendAsCpuCost(output, stats.getCpuCost());
        output.append(", memory: ");
        output.append(formatAsDataSize(stats.getMemoryCost()));
        output.append(", network: ");
        output.append(formatAsDataSize(stats.getNetworkCost()));
        output.append('}');
    }

    private static boolean hasChildren(NodeRepresentation node, PlanRepresentation plan)
    {
        for (PlanNodeId childId : node.getChildren()) {
            if (plan.getNode(childId).isPresent()) {
                return true;
            }
        }
        return false;
    }

    private static void appendAsLong(StringBuilder output, double value)
    {
        if (isFinite(value)) {
            output.append(Math.round(value));
        }
        else {
            output.append('?');
        }
    }

    private static void appendAsCpuCost(StringBuilder output, double value)
    {
        String dataSize = formatAsDataSize(value);
        if (dataSize.endsWith("B")) {
            output.append(dataSize, 0, dataSize.length() - 1);
        }
        else {
            output.append(dataSize);
        }
    }

    private static String formatAsDataSize(double value)
    {
        if (isNaN(value)) {
            return "?";
        }
        if (value == POSITIVE_INFINITY) {
            return "+\u221E";
        }
        if (value == NEGATIVE_INFINITY) {
            return "-\u221E";
        }

        return DataSize.succinctBytes(Math.round(value)).toString();
    }

    static String formatDouble(double value)
    {
        if (isFinite(value)) {
            return format(Locale.US, "%.2f", value);
        }

        return "?";
    }

    static String formatPositions(long positions)
    {
        String noun = (positions == 1) ? "row" : "rows";
        return positions + " " + noun;
    }

    static String indentString(int indent)
    {
        return "    ".repeat(indent);
    }

    // Matches string.replaceAll("(?m)^", indent): indents start of each line across Java's
    // five multiline terminators (counting CRLF once) without indenting after a trailing terminator.
    @VisibleForTesting
    static void appendIndented(StringBuilder output, CharSequence string, String indent)
    {
        int length = string.length();
        int lineStart = 0;
        for (int i = 0; i < length; i++) {
            char c = string.charAt(i);
            if (isLineTerminator(c)) {
                if (c == '\r' && i + 1 < length && string.charAt(i + 1) == '\n') {
                    i++;
                }
                output.append(indent).append(string, lineStart, i + 1);
                lineStart = i + 1;
            }
        }
        if (lineStart < length) {
            output.append(indent).append(string, lineStart, length);
        }
    }

    private static boolean isLineTerminator(char c)
    {
        return c == '\n' || c == '\r' || c == '\u0085' || c == '\u2028' || c == '\u2029';
    }

    private static class Indent
    {
        private static final String VERTICAL_LINE = "\u2502";
        private static final String LAST_NODE = "\u2514\u2500 ";
        private static final String LAST_NODE_NEXT = "   ";
        private static final String INTERMEDIATE_NODE = "\u251c\u2500 ";
        private static final String INTERMEDIATE_NODE_NEXT = VERTICAL_LINE + "  ";
        private static final String DETAIL_WITHOUT_CHILDREN = "    ";
        private static final String DETAIL_WITH_CHILDREN = VERTICAL_LINE + "   ";

        private final String firstLinePrefix;
        private final String nextLinesPrefix;
        private final boolean hasChildren;

        public static Indent newInstance(int level, boolean hasChildren)
        {
            String indent = indentString(level);
            return new Indent(indent, indent, hasChildren);
        }

        private Indent(String firstLinePrefix, String nextLinesPrefix, boolean hasChildren)
        {
            this.firstLinePrefix = firstLinePrefix;
            this.nextLinesPrefix = nextLinesPrefix;
            this.hasChildren = hasChildren;
        }

        public Indent forChild(boolean last, boolean hasChildren)
        {
            String first;
            String next;

            if (last) {
                first = LAST_NODE;
                next = LAST_NODE_NEXT;
            }
            else {
                first = INTERMEDIATE_NODE;
                next = INTERMEDIATE_NODE_NEXT;
            }

            return new Indent(nextLinesPrefix + first, nextLinesPrefix + next, hasChildren);
        }

        public String nodeIndent()
        {
            return firstLinePrefix;
        }

        public String detailIndent()
        {
            if (hasChildren) {
                return nextLinesPrefix + DETAIL_WITH_CHILDREN;
            }
            return nextLinesPrefix + DETAIL_WITHOUT_CHILDREN;
        }
    }
}
