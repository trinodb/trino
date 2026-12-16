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

package io.trino.plugin.hive.statistics;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.hash.HashFunction;
import io.airlift.log.Logger;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.HiveBasicStatistics;
import io.trino.metastore.HiveColumnStatistics;
import io.trino.metastore.HivePartition;
import io.trino.metastore.Partition;
import io.trino.metastore.PartitionStatistics;
import io.trino.metastore.Storage;
import io.trino.metastore.Table;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HiveStorageFormat;
import io.trino.plugin.hive.fs.DirectoryLister;
import io.trino.plugin.hive.fs.HiveFileIterator;
import io.trino.plugin.hive.fs.TrinoFileStatus;
import io.trino.plugin.hive.metastore.SemiTransactionalHiveMetastore;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.type.TypeManager;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Maps.filterKeys;
import static com.google.common.hash.Hashing.murmur3_128;
import static io.trino.metastore.HiveBasicStatistics.createZeroStatistics;
import static io.trino.metastore.HivePartition.UNPARTITIONED_ID;
import static io.trino.metastore.StatisticsUpdateMode.MERGE_INCREMENTAL;
import static io.trino.metastore.type.Category.PRIMITIVE;
import static io.trino.plugin.base.util.ExecutorUtil.processWithAdditionalThreads;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_CORRUPTED_COLUMN_STATISTICS;
import static io.trino.plugin.hive.HiveSessionProperties.getFileMetadataStatisticsMaxFiles;
import static io.trino.plugin.hive.HiveSessionProperties.getTimestampPrecision;
import static io.trino.plugin.hive.HiveSessionProperties.isFileMetadataStatisticsEnabled;
import static io.trino.plugin.hive.HiveSessionProperties.isStatisticsEnabled;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveStorageFormat.PARQUET;
import static io.trino.plugin.hive.HiveStorageFormat.getHiveStorageFormat;
import static io.trino.plugin.hive.fs.HiveFileIterator.NestedDirectoryPolicy.IGNORED;
import static io.trino.plugin.hive.fs.HiveFileIterator.NestedDirectoryPolicy.RECURSE;
import static io.trino.plugin.hive.util.AcidTables.isTransactionalTable;
import static io.trino.plugin.hive.util.HiveUtil.getRegularColumnHandles;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.round;
import static java.util.Objects.requireNonNull;

public class MetastoreHiveStatisticsProvider
        extends AbstractHiveStatisticsProvider
{
    private static final Logger log = Logger.get(MetastoreHiveStatisticsProvider.class);

    private final SemiTransactionalHiveMetastore metastore;
    private final TrinoFileSystemFactory fileSystemFactory;
    private final DirectoryLister directoryLister;
    private final TypeManager typeManager;
    private final FileMetadataStatisticsReader fileMetadataStatisticsReader;
    private final Executor metadataFetchingExecutor;
    private final boolean recursiveDirWalkerEnabled;

    public MetastoreHiveStatisticsProvider(
            SemiTransactionalHiveMetastore metastore,
            TrinoFileSystemFactory fileSystemFactory,
            DirectoryLister directoryLister,
            TypeManager typeManager,
            FileMetadataStatisticsReader fileMetadataStatisticsReader,
            Executor metadataFetchingExecutor,
            boolean recursiveDirWalkerEnabled)
    {
        this.metastore = requireNonNull(metastore, "metastore is null");
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
        this.directoryLister = requireNonNull(directoryLister, "directoryLister is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.fileMetadataStatisticsReader = requireNonNull(fileMetadataStatisticsReader, "fileMetadataStatisticsReader is null");
        this.metadataFetchingExecutor = requireNonNull(metadataFetchingExecutor, "metadataFetchingExecutor is null");
        this.recursiveDirWalkerEnabled = recursiveDirWalkerEnabled;
    }

    @Override
    protected Map<String, PartitionStatistics> getPartitionsStatistics(ConnectorSession session, SchemaTableName table, List<HivePartition> hivePartitions, Set<String> columns)
    {
        if (!isStatisticsEnabled(session)) {
            return ImmutableMap.of();
        }
        if (hivePartitions.isEmpty()) {
            return ImmutableMap.of();
        }
        Map<String, PartitionStatistics> statistics;
        boolean unpartitioned = hivePartitions.stream().anyMatch(partition -> partition.getPartitionId().equals(UNPARTITIONED_ID));
        if (unpartitioned) {
            checkArgument(hivePartitions.size() == 1, "expected only one hive partition");
            statistics = ImmutableMap.of(UNPARTITIONED_ID, metastore.getTableStatistics(table.getSchemaName(), table.getTableName(), Optional.of(columns)));
        }
        else {
            Set<String> partitionNames = hivePartitions.stream()
                    .map(HivePartition::getPartitionId)
                    .collect(toImmutableSet());
            statistics = metastore.getPartitionStatistics(table.getSchemaName(), table.getTableName(), columns, partitionNames);
        }
        if (!isFileMetadataStatisticsEnabled(session)) {
            return statistics;
        }
        return addFileMetadataStatistics(session, table, hivePartitions, columns, statistics);
    }

    private Map<String, PartitionStatistics> addFileMetadataStatistics(
            ConnectorSession session,
            SchemaTableName tableName,
            List<HivePartition> hivePartitions,
            Set<String> columns,
            Map<String, PartitionStatistics> statistics)
    {
        Optional<Table> table = metastore.getTable(tableName.getSchemaName(), tableName.getTableName());
        if (table.isEmpty() || isTransactionalTable(table.get().getParameters())) {
            return statistics;
        }
        List<HiveColumnHandle> dataColumns = getRegularColumnHandles(table.get(), typeManager, getTimestampPrecision(session)).stream()
                .filter(column -> column.getHiveType().getCategory() == PRIMITIVE)
                .collect(toImmutableList());
        Set<String> requestedColumns = dataColumns.stream()
                .map(HiveColumnHandle::getName)
                .filter(columns::contains)
                .collect(toImmutableSet());
        List<String> partitionNames = hivePartitions.stream()
                .map(HivePartition::getPartitionId)
                .filter(partitionName -> needsFileStatistics(statistics.getOrDefault(partitionName, PartitionStatistics.empty()), requestedColumns))
                .collect(toImmutableList());
        if (partitionNames.isEmpty()) {
            return statistics;
        }

        int maxFiles = getFileMetadataStatisticsMaxFiles(session);
        List<PartitionSource> sources = getPartitionSources(table.get(), partitionNames).stream()
                .limit(maxFiles)
                .collect(toImmutableList());
        if (sources.isEmpty()) {
            return statistics;
        }
        int maxFilesPerPartition = max(1, maxFiles / sources.size());

        TrinoFileSystem fileSystem = fileSystemFactory.create(session);
        List<Optional<List<TrinoFileStatus>>> listings = process(sources.stream()
                .map(source -> (Callable<Optional<List<TrinoFileStatus>>>) () -> listFiles(fileSystem, table.get(), source.location()))
                .collect(toImmutableList()));

        List<Callable<Optional<PartitionStatistics>>> readTasks = new ArrayList<>();
        List<List<TrinoFileStatus>> selectedFiles = new ArrayList<>();
        for (int i = 0; i < sources.size(); i++) {
            HiveStorageFormat format = sources.get(i).format();
            List<TrinoFileStatus> selected = listings.get(i)
                    .map(files -> selectFiles(files, maxFilesPerPartition))
                    .orElseGet(ImmutableList::of);
            selectedFiles.add(selected);
            for (TrinoFileStatus file : selected) {
                readTasks.add(() -> fileMetadataStatisticsReader.readStatistics(session, fileSystem, file, format, dataColumns));
            }
        }
        Iterator<Optional<PartitionStatistics>> fileStatistics = process(readTasks).iterator();

        Map<String, PartitionStatistics> result = new LinkedHashMap<>(statistics);
        for (int i = 0; i < sources.size(); i++) {
            String partitionName = sources.get(i).partitionName();
            List<PartitionStatistics> readStatistics = new ArrayList<>();
            long sampledBytes = 0;
            for (TrinoFileStatus file : selectedFiles.get(i)) {
                Optional<PartitionStatistics> statisticsOfFile = fileStatistics.next();
                if (statisticsOfFile.isPresent()) {
                    readStatistics.add(statisticsOfFile.get());
                    sampledBytes += file.getLength();
                }
            }
            if (listings.get(i).isEmpty() || (readStatistics.isEmpty() && !selectedFiles.get(i).isEmpty())) {
                continue;
            }

            PartitionStatistics derivedStatistics = new PartitionStatistics(createZeroStatistics(), ImmutableMap.of());
            if (!readStatistics.isEmpty()) {
                long totalBytes = listings.get(i).get().stream()
                        .mapToLong(TrinoFileStatus::getLength)
                        .sum();
                PartitionStatistics sampledStatistics = readStatistics.stream()
                        .reduce(MERGE_INCREMENTAL::updatePartitionStatistics)
                        .orElseThrow();
                derivedStatistics = scaleStatistics(sampledStatistics, sampledBytes, totalBytes);
            }
            derivedStatistics = new PartitionStatistics(derivedStatistics.basicStatistics(), filterKeys(derivedStatistics.columnStatistics(), requestedColumns::contains));

            PartitionStatistics mergedStatistics = mergeWithMetastoreStatistics(statistics.getOrDefault(partitionName, PartitionStatistics.empty()), derivedStatistics);
            try {
                validatePartitionStatistics(tableName, ImmutableMap.of(partitionName, mergedStatistics));
            }
            catch (TrinoException e) {
                if (!e.getErrorCode().equals(HIVE_CORRUPTED_COLUMN_STATISTICS.toErrorCode())) {
                    throw e;
                }
                log.debug(e, "Ignoring statistics derived from files of %s partition %s", tableName, partitionName);
                continue;
            }
            result.put(partitionName, mergedStatistics);
        }
        return ImmutableMap.copyOf(result);
    }

    private List<PartitionSource> getPartitionSources(Table table, List<String> partitionNames)
    {
        if (table.getPartitionColumns().isEmpty()) {
            return getStorageFormat(table.getStorage())
                    .map(format -> ImmutableList.of(new PartitionSource(UNPARTITIONED_ID, table.getStorage().getLocation(), format)))
                    .orElseGet(ImmutableList::of);
        }
        Map<String, Optional<Partition>> partitions = metastore.getPartitionsByNames(table.getDatabaseName(), table.getTableName(), partitionNames);
        ImmutableList.Builder<PartitionSource> sources = ImmutableList.builder();
        for (String partitionName : partitionNames) {
            Optional<Partition> partition = partitions.getOrDefault(partitionName, Optional.empty());
            if (partition.isEmpty() || !hasSameColumns(partition.get().getColumns(), table.getDataColumns())) {
                continue;
            }
            Storage storage = partition.get().getStorage();
            getStorageFormat(storage).ifPresent(format -> sources.add(new PartitionSource(partitionName, storage.getLocation(), format)));
        }
        return sources.build();
    }

    private static Optional<HiveStorageFormat> getStorageFormat(Storage storage)
    {
        return getHiveStorageFormat(storage.getStorageFormat())
                .filter(format -> format == PARQUET || format == ORC);
    }

    private static boolean hasSameColumns(List<Column> partitionColumns, List<Column> tableColumns)
    {
        if (partitionColumns.size() != tableColumns.size()) {
            return false;
        }
        for (int i = 0; i < partitionColumns.size(); i++) {
            Column partitionColumn = partitionColumns.get(i);
            Column tableColumn = tableColumns.get(i);
            if (!partitionColumn.getName().equals(tableColumn.getName()) || !partitionColumn.getType().equals(tableColumn.getType())) {
                return false;
            }
        }
        return true;
    }

    private Optional<List<TrinoFileStatus>> listFiles(TrinoFileSystem fileSystem, Table table, String location)
    {
        try {
            return Optional.of(ImmutableList.copyOf(new HiveFileIterator(table, Location.of(location), fileSystem, directoryLister, recursiveDirWalkerEnabled ? RECURSE : IGNORED)));
        }
        catch (RuntimeException e) {
            log.debug(e, "Failed to list files in %s", location);
            return Optional.empty();
        }
    }

    private <T> List<T> process(List<Callable<T>> tasks)
    {
        try {
            return processWithAdditionalThreads(tasks, metadataFetchingExecutor);
        }
        catch (ExecutionException e) {
            throw new RuntimeException(e.getCause());
        }
    }

    @VisibleForTesting
    static boolean needsFileStatistics(PartitionStatistics statistics, Set<String> columns)
    {
        return statistics.basicStatistics().getRowCount().isEmpty() || !statistics.columnStatistics().keySet().containsAll(columns);
    }

    @VisibleForTesting
    static List<TrinoFileStatus> selectFiles(List<TrinoFileStatus> files, int maxFiles)
    {
        checkArgument(maxFiles > 0, "maxFiles must be greater than zero");
        List<TrinoFileStatus> nonEmptyFiles = files.stream()
                .filter(file -> file.getLength() > 0)
                .collect(toImmutableList());
        if (nonEmptyFiles.size() <= maxFiles) {
            return nonEmptyFiles;
        }
        HashFunction hashFunction = murmur3_128();
        Comparator<Entry<TrinoFileStatus, Long>> hashComparator = Comparator
                .<Entry<TrinoFileStatus, Long>, Long>comparing(Entry::getValue)
                .thenComparing(entry -> entry.getKey().getPath());
        return nonEmptyFiles.stream()
                .map(file -> Map.entry(file, hashFunction.hashUnencodedChars(file.getPath()).asLong()))
                .sorted(hashComparator)
                .limit(maxFiles)
                .map(Entry::getKey)
                .collect(toImmutableList());
    }

    @VisibleForTesting
    static PartitionStatistics scaleStatistics(PartitionStatistics statistics, long sampledBytes, long totalBytes)
    {
        checkArgument(sampledBytes > 0, "sampledBytes must be greater than zero");
        checkArgument(totalBytes >= sampledBytes, "totalBytes must be greater than or equal to sampledBytes");
        if (sampledBytes == totalBytes) {
            return statistics;
        }
        double scale = (double) totalBytes / sampledBytes;
        HiveBasicStatistics basicStatistics = statistics.basicStatistics();
        OptionalLong rowCount = scale(basicStatistics.getRowCount(), scale);
        Map<String, HiveColumnStatistics> columnStatistics = statistics.columnStatistics().entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> withNullsCount(entry.getValue(), capNullsCount(scale(entry.getValue().getNullsCount(), scale), rowCount))));
        return new PartitionStatistics(
                new HiveBasicStatistics(basicStatistics.getFileCount(), rowCount, basicStatistics.getInMemoryDataSizeInBytes(), basicStatistics.getOnDiskDataSizeInBytes()),
                columnStatistics);
    }

    @VisibleForTesting
    static PartitionStatistics mergeWithMetastoreStatistics(PartitionStatistics metastoreStatistics, PartitionStatistics fileStatistics)
    {
        HiveBasicStatistics basicStatistics = metastoreStatistics.basicStatistics();
        OptionalLong fileRowCount = fileStatistics.basicStatistics().getRowCount();
        if (basicStatistics.getRowCount().isEmpty()) {
            basicStatistics = new HiveBasicStatistics(basicStatistics.getFileCount(), fileRowCount, basicStatistics.getInMemoryDataSizeInBytes(), basicStatistics.getOnDiskDataSizeInBytes());
        }
        OptionalLong rowCount = basicStatistics.getRowCount();

        Map<String, HiveColumnStatistics> columnStatistics = new HashMap<>(metastoreStatistics.columnStatistics());
        fileStatistics.columnStatistics().forEach((column, statistics) -> {
            OptionalLong nullsCount = statistics.getNullsCount();
            if (nullsCount.isPresent() && rowCount.isPresent() && fileRowCount.isPresent() && fileRowCount.orElseThrow() > 0) {
                nullsCount = OptionalLong.of(round((double) nullsCount.orElseThrow() * rowCount.orElseThrow() / fileRowCount.orElseThrow()));
            }
            columnStatistics.putIfAbsent(column, withNullsCount(statistics, capNullsCount(nullsCount, rowCount)));
        });
        return new PartitionStatistics(basicStatistics, columnStatistics);
    }

    private static OptionalLong scale(OptionalLong value, double scale)
    {
        if (value.isEmpty()) {
            return value;
        }
        return OptionalLong.of(round(value.orElseThrow() * scale));
    }

    private static OptionalLong capNullsCount(OptionalLong nullsCount, OptionalLong rowCount)
    {
        if (nullsCount.isEmpty() || rowCount.isEmpty()) {
            return nullsCount;
        }
        return OptionalLong.of(min(nullsCount.orElseThrow(), rowCount.orElseThrow()));
    }

    private static HiveColumnStatistics withNullsCount(HiveColumnStatistics statistics, OptionalLong nullsCount)
    {
        return new HiveColumnStatistics(
                statistics.getIntegerStatistics(),
                statistics.getDoubleStatistics(),
                statistics.getDecimalStatistics(),
                statistics.getDateStatistics(),
                statistics.getBooleanStatistics(),
                statistics.getMaxValueSizeInBytes(),
                statistics.getAverageColumnLength(),
                nullsCount,
                statistics.getDistinctValuesWithNullCount());
    }

    private record PartitionSource(String partitionName, String location, HiveStorageFormat format)
    {
        private PartitionSource
        {
            requireNonNull(partitionName, "partitionName is null");
            requireNonNull(location, "location is null");
            requireNonNull(format, "format is null");
        }
    }
}
