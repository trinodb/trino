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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.google.inject.Inject;
import io.trino.metastore.HivePartition;
import io.trino.plugin.hive.metastore.SemiTransactionalHiveMetastore;
import io.trino.plugin.hive.util.HiveBucketing.HiveBucketFilter;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorExpressionEvaluator.EvaluationResult;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.TupleDomain;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.metastore.Partitions.unescapePathName;
import static io.trino.plugin.hive.metastore.MetastoreUtil.computePartitionKeyFilter;
import static io.trino.plugin.hive.metastore.MetastoreUtil.toPartitionName;
import static io.trino.plugin.hive.util.HiveBucketing.getHiveBucketFilter;
import static io.trino.plugin.hive.util.HiveUtil.parsePartitionValue;
import static io.trino.spi.StandardErrorCode.INVALID_ANALYZE_PROPERTY;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class HivePartitionManager
{
    private final int maxPartitionsForEagerLoad;
    private final int domainCompactionThreshold;
    private final ConnectorExpressionEvaluator evaluator;

    @Inject
    public HivePartitionManager(HiveConfig hiveConfig, ConnectorExpressionEvaluator evaluator)
    {
        this(hiveConfig.getMaxPartitionsForEagerLoad(), hiveConfig.getDomainCompactionThreshold(), evaluator);
    }

    public HivePartitionManager(
            int maxPartitionsForEagerLoad,
            int domainCompactionThreshold)
    {
        this(maxPartitionsForEagerLoad, domainCompactionThreshold, ConnectorExpressionEvaluator.NO_OP);
    }

    public HivePartitionManager(
            int maxPartitionsForEagerLoad,
            int domainCompactionThreshold,
            ConnectorExpressionEvaluator evaluator)
    {
        checkArgument(maxPartitionsForEagerLoad >= 1, "maxPartitionsForEagerLoad must be at least 1");
        this.maxPartitionsForEagerLoad = maxPartitionsForEagerLoad;
        checkArgument(domainCompactionThreshold >= 1, "domainCompactionThreshold must be at least 1");
        this.domainCompactionThreshold = domainCompactionThreshold;
        this.evaluator = requireNonNull(evaluator, "evaluator is null");
    }

    public HivePartitionResult getPartitions(SemiTransactionalHiveMetastore metastore, ConnectorTableHandle tableHandle, Constraint constraint, ConnectorSession session)
    {
        HiveTableHandle hiveTableHandle = (HiveTableHandle) tableHandle;
        TupleDomain<ColumnHandle> effectivePredicate = constraint.getSummary()
                .intersect(hiveTableHandle.getEnforcedConstraint());

        SchemaTableName tableName = hiveTableHandle.getSchemaTableName();
        Optional<HiveTablePartitioning> tablePartitioning = hiveTableHandle.getTablePartitioning();
        List<HiveColumnHandle> partitionColumns = hiveTableHandle.getPartitionColumns();
        ConnectorExpressionEvaluator.Prepared prepared = evaluator.prepare(session, constraint.getExpression());

        // Constraints applied to the handle earlier still hold, so partitions must satisfy them too
        TupleDomain<ColumnHandle> combinedPredicate = effectivePredicate.intersect(hiveTableHandle.getCompactEffectivePredicate().transformKeys(ColumnHandle.class::cast));
        if (combinedPredicate.isNone()) {
            return new HivePartitionResult(partitionColumns, Optional.empty(), ImmutableList.of(), TupleDomain.none(), TupleDomain.none(), tablePartitioning, Optional.empty(), prepared);
        }

        Optional<HiveBucketFilter> bucketFilter = intersect(getHiveBucketFilter(hiveTableHandle, combinedPredicate), hiveTableHandle.getBucketFilter());
        TupleDomain<HiveColumnHandle> compactEffectivePredicate = combinedPredicate
                .transformKeys(HiveColumnHandle.class::cast)
                .simplify(domainCompactionThreshold)
                .intersect(hiveTableHandle.getCompactEffectivePredicate());

        if (partitionColumns.isEmpty()) {
            return new HivePartitionResult(
                    partitionColumns,
                    Optional.empty(),
                    ImmutableList.of(new HivePartition(tableName)),
                    effectivePredicate,
                    compactEffectivePredicate,
                    tablePartitioning,
                    bucketFilter,
                    prepared);
        }

        Optional<List<String>> partitionNames = Optional.empty();
        Iterable<HivePartition> partitionsIterable;
        Map<String, ColumnHandle> assignments = constraint.getAssignments();
        Predicate<Map<ColumnHandle, NullableValue>> predicate = bindings -> {
            ImmutableMap.Builder<String, NullableValue> variableBindings = ImmutableMap.builder();
            for (String argument : prepared.getArguments()) {
                ColumnHandle columnHandle = assignments.get(argument);
                NullableValue value = bindings.get(columnHandle);
                if (value != null) {
                    variableBindings.put(argument, value);
                }
            }
            return switch (prepared.tryEvaluate(variableBindings.buildOrThrow())) {
                case EvaluationResult.Value(var value) -> Boolean.TRUE.equals(value);
                case EvaluationResult.NoResult _ -> true;
            };
        };
        if (hiveTableHandle.getPartitions().isPresent()) {
            partitionsIterable = hiveTableHandle.getPartitions().get().stream()
                    .filter(partition -> partitionMatches(partitionColumns, combinedPredicate, predicate, partition))
                    .collect(toImmutableList());
        }
        else {
            List<String> partitionNamesList = hiveTableHandle.getPartitionNames()
                    .orElseGet(() -> getFilteredPartitionNames(metastore, tableName, partitionColumns, compactEffectivePredicate));
            partitionsIterable = () -> partitionNamesList.stream()
                    // Apply extra filters which could not be done by getFilteredPartitionNames
                    .map(partitionName -> parseValuesAndFilterPartition(tableName, partitionName, partitionColumns, combinedPredicate, predicate))
                    .filter(Optional::isPresent)
                    .map(Optional::get)
                    .iterator();
            partitionNames = Optional.of(partitionNamesList);
        }

        return new HivePartitionResult(partitionColumns, partitionNames, partitionsIterable, effectivePredicate, compactEffectivePredicate, tablePartitioning, bucketFilter, prepared);
    }

    public HivePartitionResult getPartitions(SemiTransactionalHiveMetastore metastore, ConnectorTableHandle tableHandle, List<List<String>> partitionValuesList)
    {
        HiveTableHandle hiveTableHandle = (HiveTableHandle) tableHandle;
        SchemaTableName tableName = hiveTableHandle.getSchemaTableName();
        List<HiveColumnHandle> partitionColumns = hiveTableHandle.getPartitionColumns();
        Optional<HiveTablePartitioning> tablePartitioning = hiveTableHandle.getTablePartitioning();

        List<String> partitionColumnNames = partitionColumns.stream()
                .map(HiveColumnHandle::getName)
                .collect(toImmutableList());

        // Stored partition names may be non-canonical (e.g. month=01 for an integer column), so requested partitions are matched by value
        Map<Map<ColumnHandle, NullableValue>, String> requestedPartitions = new LinkedHashMap<>();
        for (List<String> partitionValues : partitionValuesList) {
            String partitionName = toPartitionName(partitionColumnNames, partitionValues);
            requestedPartitions.putIfAbsent(parsePartition(tableName, partitionName, partitionColumns).getKeys(), partitionName);
        }

        List<HivePartition> partitionList = ImmutableList.of();
        if (!requestedPartitions.isEmpty()) {
            TupleDomain<HiveColumnHandle> requestedDomain = TupleDomain.columnWiseUnion(requestedPartitions.keySet().stream()
                            .map(keys -> TupleDomain.fromFixedValues(keys).transformKeys(HiveColumnHandle.class::cast))
                            .collect(toImmutableList()))
                    .simplify(domainCompactionThreshold);
            partitionList = getFilteredPartitionNames(metastore, tableName, partitionColumns, requestedDomain).stream()
                    .map(partitionName -> parsePartition(tableName, partitionName, partitionColumns))
                    .filter(partition -> requestedPartitions.containsKey(partition.getKeys()))
                    .collect(toImmutableList());
        }

        Set<Map<ColumnHandle, NullableValue>> foundPartitions = partitionList.stream()
                .map(HivePartition::getKeys)
                .collect(toImmutableSet());
        requestedPartitions.forEach((keys, partitionName) -> {
            if (!foundPartitions.contains(keys)) {
                throw new TrinoException(INVALID_ANALYZE_PROPERTY, format("Partition %s not found for %s", partitionName, tableName));
            }
        });

        List<String> partitionNames = partitionList.stream()
                .map(HivePartition::getPartitionId)
                .collect(toImmutableList());
        return new HivePartitionResult(partitionColumns, Optional.of(partitionNames), partitionList, TupleDomain.all(), TupleDomain.all(), tablePartitioning, Optional.empty(), _ -> new EvaluationResult.NoResult());
    }

    public HiveTableHandle applyPartitionResult(HiveTableHandle handle, HivePartitionResult partitions, Constraint constraint, ConnectorExpressionEvaluator.Prepared prepared)
    {
        Optional<List<String>> partitionNames = partitions.getPartitionNames();
        TupleDomain<ColumnHandle> enforcedConstraint = handle.getEnforcedConstraint();

        // Partitions will be loaded if
        // 1. Number of filtered partitions is less than or equal to value of hive.max-partitions-for-eager-load property.
        //    Thereby generating additional filter criteria that can be applied on other join side (if the join is based on partition column)
        // 2. If additional predicate is passed as a part of Constraint. (specified via loadPartition). This delays the partition checks
        //    until we have additional filtering based on Constraint
        Optional<List<HivePartition>> partitionList = tryLoadPartitions(partitions);
        if (partitionList.isPresent()) {
            partitionNames = Optional.empty();
            List<HiveColumnHandle> partitionColumns = partitions.getPartitionColumns();
            enforcedConstraint = partitions.getEffectivePredicate().filter((column, _) -> partitionColumns.contains(column));
        }
        return new HiveTableHandle(
                handle.getSchemaName(),
                handle.getTableName(),
                handle.getTableParameters(),
                ImmutableList.copyOf(partitions.getPartitionColumns()),
                handle.getDataColumns(),
                partitionNames,
                partitionList,
                partitions.getCompactEffectivePredicate(),
                enforcedConstraint,
                partitions.getTablePartitioning(),
                partitions.getBucketFilter(),
                handle.getAnalyzePartitionValues(),
                ImmutableSet.<HiveColumnHandle>builder()
                        .addAll(handle.getConstraintColumns())
                        .addAll(prepared.getArguments().stream()
                                .map(constraint.getAssignments()::get)
                                .map(HiveColumnHandle.class::cast)
                                .collect(toImmutableList()))
                        .build(),
                handle.getProjectedColumns(),
                handle.getTransaction(),
                handle.isRecordScannedFiles(),
                handle.getMaxScannedFileSize());
    }

    private static Optional<HiveBucketFilter> intersect(Optional<HiveBucketFilter> first, Optional<HiveBucketFilter> second)
    {
        if (first.isEmpty()) {
            return second;
        }
        if (second.isEmpty()) {
            return first;
        }
        return Optional.of(new HiveBucketFilter(Sets.intersection(first.get().bucketsToKeep(), second.get().bucketsToKeep()).immutableCopy()));
    }

    public Iterator<HivePartition> getPartitions(SemiTransactionalHiveMetastore metastore, HiveTableHandle table, ConnectorSession session)
    {
        return table.getPartitions().map(List::iterator).orElseGet(() -> getPartitions(metastore, table, new Constraint(table.getEnforcedConstraint()), session).getPartitions());
    }

    public Optional<List<HivePartition>> tryLoadPartitions(HivePartitionResult partitionResult)
    {
        ImmutableList.Builder<HivePartition> partitions = ImmutableList.builder();
        Iterator<HivePartition> iterator = partitionResult.getPartitions();
        int partitionCount = 0;
        while (iterator.hasNext()) {
            partitionCount++;
            if (partitionCount > maxPartitionsForEagerLoad) {
                return Optional.empty();
            }
            partitions.add(iterator.next());
        }
        return Optional.of(partitions.build());
    }

    private Optional<HivePartition> parseValuesAndFilterPartition(
            SchemaTableName tableName,
            String partitionId,
            List<HiveColumnHandle> partitionColumns,
            TupleDomain<ColumnHandle> constraintSummary,
            Predicate<Map<ColumnHandle, NullableValue>> constraint)
    {
        HivePartition partition = parsePartition(tableName, partitionId, partitionColumns);

        if (partitionMatches(partitionColumns, constraintSummary, constraint, partition)) {
            return Optional.of(partition);
        }
        return Optional.empty();
    }

    private static boolean partitionMatches(List<HiveColumnHandle> partitionColumns, TupleDomain<ColumnHandle> constraintSummary, Predicate<Map<ColumnHandle, NullableValue>> constraint, HivePartition partition)
    {
        return partitionMatches(partitionColumns, constraintSummary, partition) && constraint.test(partition.getKeys());
    }

    public static boolean partitionMatches(List<HiveColumnHandle> partitionColumns, TupleDomain<ColumnHandle> constraintSummary, HivePartition partition)
    {
        if (constraintSummary.isNone()) {
            return false;
        }
        Map<ColumnHandle, Domain> domains = constraintSummary.getDomains().get();
        for (HiveColumnHandle column : partitionColumns) {
            NullableValue value = partition.getKeys().get(column);
            Domain allowedDomain = domains.get(column);
            if (allowedDomain != null && !allowedDomain.includesNullableValue(value.getValue())) {
                return false;
            }
        }
        return true;
    }

    private List<String> getFilteredPartitionNames(SemiTransactionalHiveMetastore metastore, SchemaTableName tableName, List<HiveColumnHandle> partitionKeys, TupleDomain<HiveColumnHandle> effectivePredicate)
    {
        List<String> columnNames = partitionKeys.stream()
                .map(HiveColumnHandle::getName)
                .collect(toImmutableList());
        TupleDomain<String> partitionKeysFilter = computePartitionKeyFilter(partitionKeys, effectivePredicate);
        // fetch the partition names
        return metastore.getPartitionNamesByFilter(tableName.getSchemaName(), tableName.getTableName(), columnNames, partitionKeysFilter)
                .orElseThrow(() -> new TableNotFoundException(tableName));
    }

    public static HivePartition parsePartition(
            SchemaTableName tableName,
            String partitionName,
            List<HiveColumnHandle> partitionColumns)
    {
        List<String> partitionValues = extractPartitionValues(partitionName);
        ImmutableMap.Builder<ColumnHandle, NullableValue> builder = ImmutableMap.builderWithExpectedSize(partitionColumns.size());
        for (int i = 0; i < partitionColumns.size(); i++) {
            HiveColumnHandle column = partitionColumns.get(i);
            NullableValue parsedValue = parsePartitionValue(partitionName, partitionValues.get(i), column.getType());
            builder.put(column, parsedValue);
        }
        Map<ColumnHandle, NullableValue> values = builder.buildOrThrow();
        return new HivePartition(tableName, partitionName, values);
    }

    public static List<String> extractPartitionValues(String partitionName)
    {
        ImmutableList.Builder<String> values = ImmutableList.builder();

        boolean inKey = true;
        int valueStart = -1;
        for (int i = 0; i < partitionName.length(); i++) {
            char current = partitionName.charAt(i);
            if (inKey) {
                checkArgument(current != '/', "Invalid partition spec: %s", partitionName);
                if (current == '=') {
                    inKey = false;
                    valueStart = i + 1;
                }
            }
            else if (current == '/') {
                checkArgument(valueStart != -1, "Invalid partition spec: %s", partitionName);
                values.add(unescapePathName(partitionName.substring(valueStart, i)));
                inKey = true;
                valueStart = -1;
            }
        }
        checkArgument(!inKey, "Invalid partition spec: %s", partitionName);
        values.add(unescapePathName(partitionName.substring(valueStart)));

        return values.build();
    }
}
