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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.DoNotCall;
import com.google.errorprone.annotations.Immutable;
import io.trino.cost.StatsAndCosts;
import io.trino.metadata.LanguageFunctionProvider.LanguageFunctionData;
import io.trino.spi.catalog.CatalogProperties;
import io.trino.spi.function.FunctionId;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

@Immutable
public class PlanFragment
{
    private final PlanFragmentId id;
    private final PlanNode root;
    private final Set<Symbol> symbols;
    private final PartitioningHandle partitioning;
    private final OptionalInt partitionCount;
    private final List<PlanNodeId> partitionedSources;
    private final Set<PlanNodeId> partitionedSourcesSet;
    private final Set<PlanNode> partitionedSourceNodes;
    private final List<RemoteSourceNode> remoteSourceNodes;
    private final PartitioningScheme outputPartitioningScheme;
    private final OptionalInt outputSkewedBucketCount;
    private final boolean sampleOutputKeys;
    private final StatsAndCosts statsAndCosts;
    private final List<CatalogProperties> activeCatalogs;
    private final Map<FunctionId, LanguageFunctionData> languageFunctions;
    private final boolean containsTableScanNode;

    @DoNotCall // For JSON serialization only
    @JsonCreator
    public static PlanFragment fromJson(
            @JsonProperty("id") PlanFragmentId id,
            @JsonProperty("root") PlanNode root,
            @JsonProperty("symbols") Set<Symbol> symbols,
            @JsonProperty("partitioning") PartitioningHandle partitioning,
            @JsonProperty("partitionCount") OptionalInt partitionCount,
            @JsonProperty("partitionedSources") List<PlanNodeId> partitionedSources,
            @JsonProperty("outputPartitioningScheme") PartitioningScheme outputPartitioningScheme,
            @JsonProperty("outputSkewedBucketCount") OptionalInt outputSkewedBucketCount,
            @JsonProperty("sampleOutputKeys") boolean sampleOutputKeys,
            @JsonProperty("statsAndCosts") StatsAndCosts statsAndCosts,
            @JsonProperty("activeCatalogs") List<CatalogProperties> activeCatalogs,
            @JsonProperty("languageFunctions") Map<FunctionId, LanguageFunctionData> languageFunctions)
    {
        return new PlanFragment(
                id,
                root,
                symbols,
                partitioning,
                partitionCount,
                partitionedSources,
                outputPartitioningScheme,
                outputSkewedBucketCount,
                sampleOutputKeys,
                statsAndCosts,
                activeCatalogs,
                languageFunctions);
    }

    public PlanFragment(
            PlanFragmentId id,
            PlanNode root,
            Set<Symbol> symbols,
            PartitioningHandle partitioning,
            OptionalInt partitionCount,
            List<PlanNodeId> partitionedSources,
            PartitioningScheme outputPartitioningScheme,
            OptionalInt outputSkewedBucketCount,
            StatsAndCosts statsAndCosts,
            List<CatalogProperties> activeCatalogs,
            Map<FunctionId, LanguageFunctionData> languageFunctions)
    {
        this(id,
                root,
                symbols,
                partitioning,
                partitionCount,
                partitionedSources,
                outputPartitioningScheme,
                outputSkewedBucketCount,
                false,
                statsAndCosts,
                activeCatalogs,
                languageFunctions);
    }

    private PlanFragment(
            PlanFragmentId id,
            PlanNode root,
            Set<Symbol> symbols,
            PartitioningHandle partitioning,
            OptionalInt partitionCount,
            List<PlanNodeId> partitionedSources,
            PartitioningScheme outputPartitioningScheme,
            OptionalInt outputSkewedBucketCount,
            boolean sampleOutputKeys,
            StatsAndCosts statsAndCosts,
            List<CatalogProperties> activeCatalogs,
            Map<FunctionId, LanguageFunctionData> languageFunctions)
    {
        this(id,
                root,
                symbols,
                partitioning,
                partitionCount,
                partitionedSources,
                ImmutableSet.copyOf(partitionedSources),
                findSources(root, partitionedSources),
                findRemoteSourceNodes(root),
                outputPartitioningScheme,
                outputSkewedBucketCount,
                sampleOutputKeys,
                statsAndCosts,
                activeCatalogs,
                languageFunctions);

        // Potentially more expensive check, not applied when deriving from an existing fragment
        checkArgument(ImmutableSet.copyOf(root.getOutputSymbols()).containsAll(outputPartitioningScheme.getOutputLayout()),
                "Root node outputs (%s) does not include all fragment outputs (%s)",
                root.getOutputSymbols(),
                outputPartitioningScheme.getOutputLayout());
    }

    private PlanFragment(
            PlanFragmentId id,
            PlanNode root,
            Set<Symbol> symbols,
            PartitioningHandle partitioning,
            OptionalInt partitionCount,
            List<PlanNodeId> partitionedSources,
            Set<PlanNodeId> partitionedSourcesSet,
            Set<PlanNode> partitionedSourceNodes,
            List<RemoteSourceNode> remoteSourceNodes,
            PartitioningScheme outputPartitioningScheme,
            OptionalInt outputSkewedBucketCount,
            boolean sampleOutputKeys,
            StatsAndCosts statsAndCosts,
            List<CatalogProperties> activeCatalogs,
            Map<FunctionId, LanguageFunctionData> languageFunctions)
    {
        this.id = requireNonNull(id, "id is null");
        this.root = requireNonNull(root, "root is null");
        this.symbols = requireNonNull(symbols, "symbols is null");
        this.partitioning = requireNonNull(partitioning, "partitioning is null");
        this.partitionCount = requireNonNull(partitionCount, "partitionCount is null");
        this.partitionedSources = ImmutableList.copyOf(requireNonNull(partitionedSources, "partitionedSources is null"));
        this.partitionedSourcesSet = ImmutableSet.copyOf(requireNonNull(partitionedSourcesSet, "partitionedSourcesSet is null"));
        this.partitionedSourceNodes = ImmutableSet.copyOf(requireNonNull(partitionedSourceNodes, "partitionedSourceNodes is null"));
        this.remoteSourceNodes = ImmutableList.copyOf(requireNonNull(remoteSourceNodes, "remoteSourceNodes is null"));
        this.outputPartitioningScheme = requireNonNull(outputPartitioningScheme, "outputPartitioningScheme is null");
        this.outputSkewedBucketCount = requireNonNull(outputSkewedBucketCount, "outputSkewedPartitionCount is null");
        this.sampleOutputKeys = sampleOutputKeys;
        this.statsAndCosts = requireNonNull(statsAndCosts, "statsAndCosts is null");
        this.activeCatalogs = ImmutableList.copyOf(requireNonNull(activeCatalogs, "activeCatalogs is null"));
        this.languageFunctions = ImmutableMap.copyOf(requireNonNull(languageFunctions, "languageFunctions is null"));
        this.containsTableScanNode = partitionedSourceNodes.stream().anyMatch(TableScanNode.class::isInstance);

        checkArgument(
                partitionCount.isEmpty() || partitioning.getConnectorHandle() instanceof SystemPartitioningHandle,
                "Connector partitioning handle should be of type system partitioning when partitionCount is present");
        checkArgument(!sampleOutputKeys || outputSkewedBucketCount.isEmpty(), "Output keys cannot be sampled when skewed partitions are rebalanced");
        checkArgument(partitionedSourcesSet.size() == partitionedSources.size(), "partitionedSources contains duplicates");
    }

    @JsonProperty
    public PlanFragmentId getId()
    {
        return id;
    }

    @JsonProperty
    public PlanNode getRoot()
    {
        return root;
    }

    @JsonProperty
    public Set<Symbol> getSymbols()
    {
        return symbols;
    }

    @JsonProperty
    public PartitioningHandle getPartitioning()
    {
        return partitioning;
    }

    @JsonProperty
    public OptionalInt getPartitionCount()
    {
        return partitionCount;
    }

    @JsonProperty
    public List<PlanNodeId> getPartitionedSources()
    {
        return partitionedSources;
    }

    public boolean isPartitionedSources(PlanNodeId nodeId)
    {
        return partitionedSourcesSet.contains(nodeId);
    }

    @JsonProperty
    public PartitioningScheme getOutputPartitioningScheme()
    {
        return outputPartitioningScheme;
    }

    @JsonProperty
    public OptionalInt getOutputSkewedBucketCount()
    {
        return outputSkewedBucketCount;
    }

    /**
     * Whether the tasks report the hot keys of their output partitioning, so that the coordinator can salt them.
     */
    @JsonProperty
    public boolean isSampleOutputKeys()
    {
        return sampleOutputKeys;
    }

    @JsonProperty
    public StatsAndCosts getStatsAndCosts()
    {
        return statsAndCosts;
    }

    @JsonProperty
    public List<CatalogProperties> getActiveCatalogs()
    {
        return activeCatalogs;
    }

    @JsonProperty
    public Map<FunctionId, LanguageFunctionData> getLanguageFunctions()
    {
        return languageFunctions;
    }

    public List<Type> getTypes()
    {
        return outputPartitioningScheme.getOutputTypes();
    }

    public Set<PlanNode> getPartitionedSourceNodes()
    {
        return partitionedSourceNodes;
    }

    public boolean isLeaf()
    {
        return remoteSourceNodes.isEmpty();
    }

    public List<RemoteSourceNode> getRemoteSourceNodes()
    {
        return remoteSourceNodes;
    }

    public boolean containsTableScanNode()
    {
        return containsTableScanNode;
    }

    private static Set<PlanNode> findSources(PlanNode node, Iterable<PlanNodeId> nodeIds)
    {
        Set<PlanNodeId> nodeIdSet = ImmutableSet.copyOf(nodeIds);
        if (nodeIdSet.isEmpty()) {
            return ImmutableSet.of();
        }
        ImmutableSet.Builder<PlanNode> nodes = ImmutableSet.builder();
        findSources(node, nodeIdSet, nodes);
        return nodes.build();
    }

    private static void findSources(PlanNode node, Set<PlanNodeId> nodeIds, ImmutableSet.Builder<PlanNode> nodes)
    {
        if (nodeIds.contains(node.getId())) {
            nodes.add(node);
        }

        for (PlanNode source : node.getSources()) {
            findSources(source, nodeIds, nodes);
        }
    }

    private static List<RemoteSourceNode> findRemoteSourceNodes(PlanNode node)
    {
        ImmutableList.Builder<RemoteSourceNode> builder = ImmutableList.builder();
        findRemoteSourceNodes(node, builder);
        return builder.build();
    }

    private static void findRemoteSourceNodes(PlanNode node, ImmutableList.Builder<RemoteSourceNode> builder)
    {
        for (PlanNode source : node.getSources()) {
            findRemoteSourceNodes(source, builder);
        }

        if (node instanceof RemoteSourceNode remoteSourceNode) {
            builder.add(remoteSourceNode);
        }
    }

    public PlanFragment withRoot(PlanNode root)
    {
        return new PlanFragment(
                id,
                root,
                symbols,
                partitioning,
                partitionCount,
                partitionedSources,
                partitionedSourcesSet,
                partitionedSourceNodes,
                remoteSourceNodes,
                outputPartitioningScheme,
                outputSkewedBucketCount,
                sampleOutputKeys,
                statsAndCosts,
                activeCatalogs,
                languageFunctions);
    }

    public PlanFragment withOutputPartitioning(Optional<int[]> bucketToPartition, OptionalInt skewedBucketCount, boolean sampleOutputKeys)
    {
        return new PlanFragment(
                id,
                root,
                symbols,
                partitioning,
                partitionCount,
                partitionedSources,
                partitionedSourcesSet,
                partitionedSourceNodes,
                remoteSourceNodes,
                outputPartitioningScheme.withBucketToPartition(bucketToPartition),
                skewedBucketCount,
                sampleOutputKeys,
                statsAndCosts,
                activeCatalogs,
                languageFunctions);
    }

    public PlanFragment withPartitionCount(OptionalInt partitionCount)
    {
        return new PlanFragment(
                id,
                root,
                symbols,
                partitioning,
                partitionCount,
                partitionedSources,
                partitionedSourcesSet,
                partitionedSourceNodes,
                remoteSourceNodes,
                outputPartitioningScheme,
                outputSkewedBucketCount,
                sampleOutputKeys,
                statsAndCosts,
                activeCatalogs,
                languageFunctions);
    }

    public PlanFragment withoutStatsAndCosts()
    {
        return new PlanFragment(
                id,
                root,
                symbols,
                partitioning,
                partitionCount,
                partitionedSources,
                partitionedSourcesSet,
                partitionedSourceNodes,
                remoteSourceNodes,
                outputPartitioningScheme,
                outputSkewedBucketCount,
                sampleOutputKeys,
                StatsAndCosts.empty(),
                activeCatalogs,
                languageFunctions);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("id", id)
                .add("partitioning", partitioning)
                .add("partitionCount", partitionCount)
                .add("partitionedSource", partitionedSources)
                .add("outputPartitioningScheme", outputPartitioningScheme)
                .toString();
    }
}
