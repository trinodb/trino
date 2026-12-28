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

import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import com.google.common.io.Resources;
import io.airlift.slice.Slice;
import io.airlift.stats.CounterStat;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.ForwardingTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.cache.NoopSplitAffinityProvider;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.HiveBucketProperty;
import io.trino.metastore.HivePartition;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.plugin.hive.HiveColumnHandle.ColumnType;
import io.trino.plugin.hive.fs.CachingDirectoryLister;
import io.trino.plugin.hive.fs.DirectoryLister;
import io.trino.plugin.hive.fs.TrinoFileStatus;
import io.trino.plugin.hive.util.HiveBucketing.HiveBucketFilter;
import io.trino.plugin.hive.util.InternalHiveSplitFactory;
import io.trino.plugin.hive.util.ValidWriteIdList;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorExpressionEvaluator.EvaluationResult;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.io.IOException;
import java.io.OutputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.google.common.base.Predicates.alwaysTrue;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.io.Resources.getResource;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.hive.formats.HiveClassNames.SYMLINK_TEXT_INPUT_FORMAT_CLASS;
import static io.trino.hive.thrift.metastore.hive_metastoreConstants.FILE_INPUT_FORMAT;
import static io.trino.metastore.HiveType.HIVE_INT;
import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.plugin.hive.BackgroundHiveSplitLoader.BucketSplitInfo.createBucketSplitInfo;
import static io.trino.plugin.hive.BackgroundHiveSplitLoader.getBucketNumber;
import static io.trino.plugin.hive.BackgroundHiveSplitLoader.hasAttemptId;
import static io.trino.plugin.hive.DynamicFilterState.completedState;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveColumnHandle.pathColumnHandle;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_BAD_DATA;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_INVALID_BUCKET_FILES;
import static io.trino.plugin.hive.HiveStorageFormat.AVRO;
import static io.trino.plugin.hive.HiveStorageFormat.CSV;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveTableProperties.TRANSACTIONAL;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.HiveTestUtils.getHiveSession;
import static io.trino.plugin.hive.HiveTimestampPrecision.DEFAULT_PRECISION;
import static io.trino.plugin.hive.TableType.MANAGED_TABLE;
import static io.trino.plugin.hive.util.HiveBucketing.BucketingVersion.BUCKETING_V1;
import static io.trino.plugin.hive.util.HiveUtil.getRegularColumnHandles;
import static io.trino.plugin.hive.util.SerdeConstants.FOOTER_COUNT;
import static io.trino.plugin.hive.util.SerdeConstants.HEADER_COUNT;
import static io.trino.plugin.hive.util.SerdeConstants.SERIALIZATION_LIB;
import static io.trino.spi.expression.StandardFunctions.LIKE_FUNCTION_NAME;
import static io.trino.spi.predicate.TupleDomain.withColumnDomains;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestBackgroundHiveSplitLoader
{
    private static final int BUCKET_COUNT = 2;

    private static final Location LOCATION = Location.of("memory:///db_name/table_name/000000_0");
    private static final Location FILTERED_LOCATION = Location.of("memory:///db_name/table_name/000000_1");

    private static final TupleDomain<HiveColumnHandle> LOCATION_DOMAIN = withColumnDomains(Map.of(pathColumnHandle(), Domain.singleValue(VARCHAR, utf8Slice(LOCATION.toString()))));

    private static final List<Location> TEST_LOCATIONS = List.of(LOCATION, FILTERED_LOCATION);

    private static final List<Column> PARTITION_COLUMNS = List.of(new Column("partitionColumn", HIVE_INT, Optional.empty(), Map.of()));
    private static final List<HiveColumnHandle> BUCKET_COLUMN_HANDLES = List.of(createBaseColumn("col1", 0, HIVE_INT, INTEGER, ColumnType.REGULAR, Optional.empty()));

    private static final String TABLE_PATH = "memory:///db_name/table_name";
    private static final Table SIMPLE_TABLE = table(TABLE_PATH, List.of(), Optional.empty(), Map.of());
    private static final Table PARTITIONED_TABLE = table(TABLE_PATH, PARTITION_COLUMNS, Optional.of(new HiveBucketProperty(List.of("col1"), BUCKET_COUNT, List.of())), Map.of());

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    public void testNoPathFilter()
            throws Exception
    {
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(TEST_LOCATIONS, TupleDomain.none(), Constraint.alwaysTrue());

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);

        assertThat(drain(hiveSplitSource)).hasSize(2);
    }

    @Test
    public void testCsv()
            throws Exception
    {
        FileEntry file = new FileEntry(LOCATION, DataSize.of(2, GIGABYTE).toBytes(), Instant.now(), Optional.empty());
        assertCsvSplitCount(file, Map.of(), 32);
        assertCsvSplitCount(file, Map.of(HEADER_COUNT, "1"), 32);
        assertCsvSplitCount(file, Map.of(HEADER_COUNT, "2"), 1);
        assertCsvSplitCount(file, Map.of(FOOTER_COUNT, "1"), 1);
        assertCsvSplitCount(file, Map.of(HEADER_COUNT, "1", FOOTER_COUNT, "1"), 1);
    }

    private void assertCsvSplitCount(FileEntry file, Map<String, String> tableProperties, int expectedSplitCount)
            throws Exception
    {
        Table table = table(
                TABLE_PATH,
                List.of(),
                Optional.empty(),
                Map.copyOf(tableProperties),
                CSV.toStorageFormat());

        TrinoFileSystemFactory fileSystemFactory = new ListSingleFileFileSystemFactory(file);
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                table,
                Optional.empty(),
                Optional.empty());

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);

        assertThat(drainSplits(hiveSplitSource)).hasSize(expectedSplitCount);
    }

    @Test
    public void testPathFilter()
            throws Exception
    {
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                TEST_LOCATIONS,
                LOCATION_DOMAIN,
                Constraint.alwaysTrue());

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        List<String> paths = drain(hiveSplitSource);
        assertThat(paths).containsExactly(LOCATION.toString());
    }

    @Test
    public void testPathConstraint()
            throws Exception
    {
        Constraint constraint = new Constraint(
                TupleDomain.all(),
                new Call(
                        BOOLEAN,
                        new FunctionName("$engine_expression"), // Simulate an engine expression representing a predicate on a path-like value
                        ImmutableList.of(
                                new Constant(utf8Slice(LIKE_FUNCTION_NAME.getName()), VARCHAR),
                                new Variable("path", VARCHAR),
                                new Constant(utf8Slice("%000000_0"), VARCHAR))),
                ImmutableMap.of("path", pathColumnHandle()));

        ConnectorExpressionEvaluator evaluator = (_, expression) -> new ConnectorExpressionEvaluator.Prepared()
        {
            private final Call call = (Call) expression;
            // Strip the leading '%' to get the literal suffix to match against.
            private final String suffix = ((Slice) ((Constant) call.getArguments().get(2)).getValue()).toStringUtf8().substring(1);
            private final String pathVariable = call.getArguments().stream()
                    .filter(Variable.class::isInstance)
                    .map(arg -> ((Variable) arg).getName())
                    .findFirst()
                    .orElse(null);

            @Override
            public Set<String> getArguments()
            {
                return pathVariable != null ? ImmutableSet.of(pathVariable) : ImmutableSet.of();
            }

            @Override
            public EvaluationResult tryEvaluate(Map<String, NullableValue> bindings)
            {
                if (pathVariable == null) {
                    return new EvaluationResult.NoResult();
                }
                NullableValue pathValue = bindings.get(pathVariable);
                if (pathValue == null || pathValue.isNull()) {
                    return new EvaluationResult.NoResult();
                }

                // Simulate an engine expression evaluated by the engine
                return new EvaluationResult.Value(((Slice) pathValue.getValue()).toStringUtf8().endsWith(suffix));
            }
        };

        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                TEST_LOCATIONS,
                TupleDomain.all(),
                constraint,
                evaluator);

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        List<String> paths = drain(hiveSplitSource);
        assertThat(paths).containsExactly(LOCATION.toString());
    }

    @Test
    public void testPathFilterOneBucketMatchPartitionedTable()
            throws Exception
    {
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                TEST_LOCATIONS,
                LOCATION_DOMAIN,
                Constraint.alwaysTrue(),
                Optional.of(new HiveBucketFilter(Set.of(0, 1))),
                PARTITIONED_TABLE,
                Optional.of(new HiveTablePartitioning(true, BUCKETING_V1, BUCKET_COUNT, BUCKET_COLUMN_HANDLES, false, List.of(), true)));

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        List<String> paths = drain(hiveSplitSource);
        assertThat(paths).containsExactly(LOCATION.toString());
    }

    @Test
    public void testPathFilterBucketedPartitionedTable()
            throws Exception
    {
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                TEST_LOCATIONS,
                LOCATION_DOMAIN,
                Constraint.alwaysTrue(),
                Optional.empty(),
                PARTITIONED_TABLE,
                Optional.of(
                        new HiveTablePartitioning(
                                true,
                                BUCKETING_V1,
                                BUCKET_COUNT,
                                getRegularColumnHandles(PARTITIONED_TABLE, TESTING_TYPE_MANAGER, DEFAULT_PRECISION),
                                false,
                                List.of(),
                                true)));

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        List<String> paths = drain(hiveSplitSource);
        assertThat(paths).containsExactly(LOCATION.toString());
    }

    @Test
    public void testEmptyFileWithNoBlocks()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        // create an empty file
        fileSystemFactory.create(ConnectorIdentity.ofUser("test")).newOutputFile(LOCATION).create().close();

        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.none(),
                Optional.empty(),
                SIMPLE_TABLE,
                Optional.empty(),
                Optional.empty());

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);

        List<HiveSplit> splits = drainSplits(hiveSplitSource);
        assertThat(splits).isEmpty();
    }

    @Test
    public void testNoHangIfPartitionIsOffline()
            throws IOException
    {
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoaderOfflinePartitions();
        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);

        assertThatThrownBy(() -> drain(hiveSplitSource))
                .isInstanceOf(TrinoException.class)
                .hasMessage("OFFLINE");
        assertThatThrownBy(hiveSplitSource::isFinished)
                .isInstanceOf(TrinoException.class)
                .hasMessage("OFFLINE");
    }

    @Test
    @Timeout(30)
    public void testSplitsLoadedWithCompleteFilter()
            throws Exception
    {
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                ImmutableSet.of(),
                completedState());
        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);

        assertThat(drain(hiveSplitSource)).hasSize(2);
        assertThat(hiveSplitSource.isFinished()).isTrue();
    }

    @Test
    public void testCachedDirectoryLister()
            throws Exception
    {
        CachingDirectoryLister cachingDirectoryLister = new CachingDirectoryLister(new Duration(5, TimeUnit.MINUTES), DataSize.of(100, KILOBYTE), List.of("test_dbname.test_table"), List.of(), alwaysTrue());
        assertThat(cachingDirectoryLister.getRequestCount()).isEqualTo(0);

        int totalCount = 100;
        CountDownLatch firstVisit = new CountDownLatch(1);
        List<Future<List<HiveSplit>>> futures = new ArrayList<>();

        futures.add(executor.submit(() -> {
            BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(TEST_LOCATIONS, cachingDirectoryLister);
            HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
            backgroundHiveSplitLoader.start(hiveSplitSource);
            try {
                return drainSplits(hiveSplitSource);
            }
            finally {
                firstVisit.countDown();
            }
        }));

        for (int i = 0; i < totalCount - 1; i++) {
            futures.add(executor.submit(() -> {
                firstVisit.await();
                BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(TEST_LOCATIONS, cachingDirectoryLister);
                HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
                backgroundHiveSplitLoader.start(hiveSplitSource);
                return drainSplits(hiveSplitSource);
            }));
        }

        for (Future<List<HiveSplit>> future : futures) {
            assertThat(future.get()).hasSize(TEST_LOCATIONS.size());
        }
        assertThat(cachingDirectoryLister.getRequestCount()).isEqualTo(totalCount);
        assertThat(cachingDirectoryLister.getHitCount()).isEqualTo(totalCount - 1);
        assertThat(cachingDirectoryLister.getMissCount()).isEqualTo(1);
    }

    @Test
    public void testGetBucketNumber()
    {
        // legacy Presto naming pattern
        assertThat(getBucketNumber("20190526_072952_00009_fn7s5_bucket-00234")).isEqualTo(Optional.of(234));
        assertThat(getBucketNumber("20190526_072952_00009_fn7s5_bucket-00234.txt")).isEqualTo(Optional.of(234));
        assertThat(getBucketNumber("20190526_235847_87654_fn7s5_bucket-56789")).isEqualTo(Optional.of(56789));

        // Hive
        assertThat(getBucketNumber("0234_0")).isEqualTo(Optional.of(234));
        assertThat(getBucketNumber("000234_0")).isEqualTo(Optional.of(234));
        assertThat(getBucketNumber("0234_99")).isEqualTo(Optional.of(234));
        assertThat(getBucketNumber("0234_0.txt")).isEqualTo(Optional.of(234));
        assertThat(getBucketNumber("0234_0_copy_1")).isEqualTo(Optional.of(234));
        // starts with non-zero
        assertThat(getBucketNumber("234_99")).isEqualTo(Optional.of(234));
        assertThat(getBucketNumber("1234_0_copy_1")).isEqualTo(Optional.of(1234));

        // Hive ACID
        assertThat(getBucketNumber("bucket_1234")).isEqualTo(Optional.of(1234));
        assertThat(getBucketNumber("bucket_01234")).isEqualTo(Optional.of(1234));

        // not matching
        assertThat(getBucketNumber("0234.txt")).isEqualTo(Optional.empty());
        assertThat(getBucketNumber("0234.txt")).isEqualTo(Optional.empty());
    }

    @Test
    public void testGetAttemptId()
    {
        assertThat(hasAttemptId("bucket_00000")).isFalse();
        assertThat(hasAttemptId("bucket_00000_0")).isTrue();
        assertThat(hasAttemptId("bucket_00000_10")).isTrue();
        assertThat(hasAttemptId("bucket_00000_1000")).isTrue();
        assertThat(hasAttemptId("bucket_00000__1000")).isFalse();
        assertThat(hasAttemptId("bucket_00000_a")).isFalse();
        assertThat(hasAttemptId("bucket_00000_ad")).isFalse();
        assertThat(hasAttemptId("base_00000_00")).isFalse();
    }

    @Test
    @Timeout(60)
    public void testPropagateException()
            throws IOException
    {
        testPropagateException(false, 1);
        testPropagateException(true, 1);
        testPropagateException(false, 2);
        testPropagateException(true, 2);
        testPropagateException(false, 4);
        testPropagateException(true, 4);
    }

    private void testPropagateException(boolean error, int threads)
            throws IOException
    {
        AtomicBoolean iteratorUsedAfterException = new AtomicBoolean();

        TrinoFileSystemFactory fileSystemFactory = createTestingFileSystem(TEST_LOCATIONS);
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = new BackgroundHiveSplitLoader(
                SIMPLE_TABLE,
                new Iterator<>()
                {
                    private boolean threw;

                    @Override
                    public boolean hasNext()
                    {
                        iteratorUsedAfterException.compareAndSet(false, threw);
                        return !threw;
                    }

                    @Override
                    public HivePartitionMetadata next()
                    {
                        iteratorUsedAfterException.compareAndSet(false, threw);
                        threw = true;
                        if (error) {
                            throw new Error("loading error occurred");
                        }
                        throw new RuntimeException("loading error occurred");
                    }
                },
                TupleDomain.all(),
                Constraint.alwaysTrue(),
                TESTING_TYPE_MANAGER,
                createBucketSplitInfo(Optional.empty(), Optional.empty()),
                SESSION,
                fileSystemFactory,
                new CachingDirectoryLister(new HiveConfig()),
                executor,
                threads,
                false,
                false,
                Optional.empty(),
                Optional.empty(),
                100,
                ImmutableSet.of(),
                completedState(),
                ConnectorExpressionEvaluator.NO_OP);

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);

        assertThatThrownBy(() -> drain(hiveSplitSource))
                .hasMessageEndingWith("loading error occurred");

        assertThatThrownBy(hiveSplitSource::isFinished)
                .hasMessageEndingWith("loading error occurred");

        if (threads == 1) {
            assertThat(iteratorUsedAfterException.get()).isFalse();
        }
    }

    @Test
    public void testMultipleSplitsPerBucket()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new ListSingleFileFileSystemFactory(new FileEntry(LOCATION, DataSize.of(1, GIGABYTE).toBytes(), Instant.now(), Optional.empty()));
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                SIMPLE_TABLE,
                Optional.of(new HiveTablePartitioning(true, BUCKETING_V1, BUCKET_COUNT, BUCKET_COLUMN_HANDLES, false, List.of(), true)),
                Optional.empty());

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);

        assertThat(drainSplits(hiveSplitSource)).hasSize(16);
    }

    @Test
    public void testSplitsGenerationWithAbortedTransactions()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        Location tableLocation = Location.of("memory:///my_table");

        Table table = table(
                tableLocation.toString(),
                List.of(),
                Optional.empty(),
                Map.of(
                        TRANSACTIONAL, "true",
                        "transactional_properties", "insert_only"));

        List<Location> fileLocations = List.of(
                tableLocation.appendPath("delta_0000001_0000001_0000/_orc_acid_version"),
                tableLocation.appendPath("delta_0000001_0000001_0000/bucket_00000"),
                tableLocation.appendPath("delta_0000002_0000002_0000/_orc_acid_version"),
                tableLocation.appendPath("delta_0000002_0000002_0000/bucket_00000"),
                tableLocation.appendPath("delta_0000003_0000003_0000/_orc_acid_version"),
                tableLocation.appendPath("delta_0000003_0000003_0000/bucket_00000"));

        for (Location fileLocation : fileLocations) {
            createOrcAcidFile(fileSystem, fileLocation);
        }

        // ValidWriteIdList is of format <currentTxn>$<schema>.<table>:<highWatermark>:<minOpenWriteId>::<AbortedTxns>
        // This writeId list has high watermark transaction=3 and aborted transaction=2
        String validWriteIdsList = format("4$%s.%s:3:9223372036854775807::2", table.getDatabaseName(), table.getTableName());

        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.none(),
                Optional.empty(),
                table,
                Optional.empty(),
                Optional.of(new ValidWriteIdList(validWriteIdsList)));

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        List<String> splits = drain(hiveSplitSource);
        assertThat(splits).contains(fileLocations.get(1).toString());
        assertThat(splits).contains(fileLocations.get(5).toString());
    }

    @Test
    public void testFullAcidTableWithOriginalFiles()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        Location tableLocation = Location.of("memory:///my_table");

        Table table = table(
                tableLocation.toString(),
                List.of(),
                Optional.empty(),
                Map.of(TRANSACTIONAL, "true"));

        Location originalFile = tableLocation.appendPath("000000_1");
        try (OutputStream outputStream = fileSystem.newOutputFile(originalFile).create()) {
            outputStream.write("test".getBytes(UTF_8));
        }
        List<Location> fileLocations = List.of(
                tableLocation.appendPath("delta_0000002_0000002_0000/_orc_acid_version"),
                tableLocation.appendPath("delta_0000002_0000002_0000/bucket_00000"));
        for (Location fileLocation : fileLocations) {
            createOrcAcidFile(fileSystem, fileLocation);
        }

        // ValidWriteIdsList is of format <currentTxn>$<schema>.<table>:<highWatermark>:<minOpenWriteId>::<AbortedTxns>
        // This writeId list has high watermark transaction=3
        ValidWriteIdList validWriteIdsList = new ValidWriteIdList(format("4$%s.%s:3:9223372036854775807::", table.getDatabaseName(), table.getTableName()));

        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                table,
                Optional.empty(),
                Optional.of(validWriteIdsList));
        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        List<String> splits = drain(hiveSplitSource);
        assertThat(splits).contains(originalFile.toString());
        assertThat(splits).contains(fileLocations.get(1).toString());
    }

    @Test
    public void testFullAcidTableWithOriginalFilesWithoutBuckets()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        Location tableLocation = Location.of("memory:///my_table");

        Table table = table(
                tableLocation.toString(),
                List.of(),
                Optional.empty(),
                Map.of(TRANSACTIONAL, "true"));

        Location originalFile = tableLocation.appendPath("data.csv");
        try (OutputStream outputStream = fileSystem.newOutputFile(originalFile).create()) {
            outputStream.write("test".getBytes(UTF_8));
        }

        // ValidWriteIdsList is of format <currentTxn>$<schema>.<table>:<highWatermark>:<minOpenWriteId>::<AbortedTxns>
        // This writeId list has high watermark transaction=3
        ValidWriteIdList validWriteIdsList = new ValidWriteIdList(format("4$%s.%s:3:9223372036854775807::", table.getDatabaseName(), table.getTableName()));

        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                table,
                Optional.empty(),
                Optional.of(validWriteIdsList));
        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        List<String> splits = drain(hiveSplitSource);
        assertThat(splits).contains(originalFile.toString());
    }

    @Test
    public void testVersionValidationNoOrcAcidVersionFile()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        Location tableLocation = Location.of("memory:///my_table");

        Table table = table(
                tableLocation.toString(),
                List.of(),
                Optional.empty(),
                Map.of(TRANSACTIONAL, "true"));

        List<Location> fileLocations = List.of(
                tableLocation.appendPath("000000_1"),
                // no /delta_0000002_0000002_0000/_orc_acid_version file
                tableLocation.appendPath("delta_0000002_0000002_0000/bucket_00000"));

        for (Location fileLocation : fileLocations) {
            createOrcAcidFile(fileSystem, fileLocation);
        }

        // ValidWriteIdsList is of format <currentTxn>$<schema>.<table>:<highWatermark>:<minOpenWriteId>::<AbortedTxns>
        // This writeId list has high watermark transaction=3
        ValidWriteIdList validWriteIdsList = new ValidWriteIdList(format("4$%s.%s:3:9223372036854775807::", table.getDatabaseName(), table.getTableName()));

        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                table,
                Optional.empty(),
                Optional.of(validWriteIdsList));

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);

        // We should have it marked in all splits that further ORC ACID validation is required
        assertThat(drainSplits(hiveSplitSource)).extracting(HiveSplit::getAcidInfo)
                .allMatch(Optional::isPresent)
                .extracting(Optional::get)
                .noneMatch(AcidInfo::orcAcidVersionValidated);
    }

    @Test
    public void testVersionValidationOrcAcidVersionFileHasVersion2()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        Location tableLocation = Location.of("memory:///my_table");

        Table table = table(
                tableLocation.toString(),
                List.of(),
                Optional.empty(),
                Map.of(TRANSACTIONAL, "true"));

        List<Location> fileLocations = List.of(
                tableLocation.appendPath("000000_1"), // _orc_acid_version does not exist, so it's assumed to be "ORC ACID version 0"
                tableLocation.appendPath("delta_0000002_0000002_0000/_orc_acid_version"),
                tableLocation.appendPath("delta_0000002_0000002_0000/bucket_00000"));

        for (Location fileLocation : fileLocations) {
            createOrcAcidFile(fileSystem, fileLocation, 2);
        }

        // ValidWriteIdsList is of format <currentTxn>$<schema>.<table>:<highWatermark>:<minOpenWriteId>::<AbortedTxns>
        // This writeId list has high watermark transaction=3
        ValidWriteIdList validWriteIdsList = new ValidWriteIdList(format("4$%s.%s:3:9223372036854775807::", table.getDatabaseName(), table.getTableName()));

        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                table,
                Optional.empty(),
                Optional.of(validWriteIdsList));

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);

        // We should have it marked in all splits that NO further ORC ACID validation is required
        assertThat(drainSplits(hiveSplitSource)).extracting(HiveSplit::getAcidInfo)
                .allMatch(acidInfo -> acidInfo.isEmpty() || acidInfo.get().orcAcidVersionValidated());
    }

    @Test
    public void testVersionValidationOrcAcidVersionFileHasVersion1()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        Location tableLocation = Location.of("memory:///my_table");

        Table table = table(
                tableLocation.toString(),
                List.of(),
                Optional.empty(),
                Map.of(TRANSACTIONAL, "true"));

        List<Location> fileLocations = List.of(
                tableLocation.appendPath("000000_1"),
                tableLocation.appendPath("delta_0000002_0000002_0000/_orc_acid_version"),
                tableLocation.appendPath("delta_0000002_0000002_0000/bucket_00000"));

        for (Location fileLocation : fileLocations) {
            // _orc_acid_version_exists but has version 1
            createOrcAcidFile(fileSystem, fileLocation, 1);
        }

        // ValidWriteIdsList is of format <currentTxn>$<schema>.<table>:<highWatermark>:<minOpenWriteId>::<AbortedTxns>
        // This writeId list has high watermark transaction=3
        ValidWriteIdList validWriteIdsList = new ValidWriteIdList(format("4$%s.%s:3:9223372036854775807::", table.getDatabaseName(), table.getTableName()));

        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                table,
                Optional.empty(),
                Optional.of(validWriteIdsList));

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);

        // We should have it marked in all splits that further ORC ACID validation is required
        assertThat(drainSplits(hiveSplitSource)).extracting(HiveSplit::getAcidInfo)
                .allMatch(Optional::isPresent)
                .extracting(Optional::get)
                .noneMatch(AcidInfo::orcAcidVersionValidated);
    }

    @Test
    public void testDeleteDeltaPruningUnbucketedTable()
            throws Exception
    {
        MemoryFileSystemFactory delegateFactory = new MemoryFileSystemFactory();
        AtomicInteger existsCount = new AtomicInteger();
        TrinoFileSystemFactory fileSystemFactory = countingExistsFileSystemFactory(delegateFactory, existsCount);
        TrinoFileSystem fileSystem = delegateFactory.create(ConnectorIdentity.ofUser("test"));
        Location tableLocation = Location.of("memory:///my_table");

        Table table = table(
                tableLocation.toString(),
                List.of(),
                Optional.empty(),
                Map.of(TRANSACTIONAL, "true"));

        List<Location> fileLocations = List.of(
                tableLocation.appendPath("base_0000001/_orc_acid_version"),
                tableLocation.appendPath("base_0000001/bucket_00000"),
                tableLocation.appendPath("base_0000001/bucket_00001"),
                tableLocation.appendPath("base_0000001/bucket_00002"),
                tableLocation.appendPath("delta_0000002_0000002_0000/bucket_00000"),
                tableLocation.appendPath("delete_delta_0000003_0000003_0000/bucket_00000"),
                tableLocation.appendPath("delete_delta_0000004_0000004_0000/bucket_00000"),
                tableLocation.appendPath("delete_delta_0000004_0000004_0000/bucket_00001"),
                tableLocation.appendPath("delete_delta_0000005_0000005_0000/bucket_00003"));
        for (Location fileLocation : fileLocations) {
            createOrcAcidFile(fileSystem, fileLocation, 2);
        }

        ValidWriteIdList validWriteIdsList = new ValidWriteIdList(format("10$%s.%s:10:9223372036854775807::", table.getDatabaseName(), table.getTableName()));
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                table,
                Optional.empty(),
                Optional.of(validWriteIdsList));

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        Map<String, HiveSplit> splitsByPath = drainSplits(hiveSplitSource).stream()
                .collect(Collectors.toMap(HiveSplit::getPath, Function.identity()));

        assertThat(splitsByPath).containsOnlyKeys(
                tableLocation.appendPath("base_0000001/bucket_00000").toString(),
                tableLocation.appendPath("base_0000001/bucket_00001").toString(),
                tableLocation.appendPath("base_0000001/bucket_00002").toString(),
                tableLocation.appendPath("delta_0000002_0000002_0000/bucket_00000").toString());

        AcidInfo bucket0BaseAcidInfo = splitsByPath.get(tableLocation.appendPath("base_0000001/bucket_00000").toString()).getAcidInfo().orElseThrow();
        assertThat(bucket0BaseAcidInfo.deleteDeltaDirectories())
                .containsExactly("delete_delta_0000003_0000003_0000", "delete_delta_0000004_0000004_0000");
        assertThat(bucket0BaseAcidInfo.orcAcidVersionValidated()).isTrue();

        AcidInfo bucket0DeltaAcidInfo = splitsByPath.get(tableLocation.appendPath("delta_0000002_0000002_0000/bucket_00000").toString()).getAcidInfo().orElseThrow();
        assertThat(bucket0DeltaAcidInfo).isSameAs(bucket0BaseAcidInfo);

        AcidInfo bucket1AcidInfo = splitsByPath.get(tableLocation.appendPath("base_0000001/bucket_00001").toString()).getAcidInfo().orElseThrow();
        assertThat(bucket1AcidInfo.deleteDeltaDirectories()).containsExactly("delete_delta_0000004_0000004_0000");
        assertThat(bucket1AcidInfo.orcAcidVersionValidated()).isTrue();

        assertThat(splitsByPath.get(tableLocation.appendPath("base_0000001/bucket_00002").toString()).getAcidInfo()).isEmpty();
        assertThat(existsCount.get()).isZero();
    }

    @Test
    public void testDeleteDeltaPruningBucketedTable()
            throws Exception
    {
        MemoryFileSystemFactory delegateFactory = new MemoryFileSystemFactory();
        AtomicInteger existsCount = new AtomicInteger();
        TrinoFileSystemFactory fileSystemFactory = countingExistsFileSystemFactory(delegateFactory, existsCount);
        TrinoFileSystem fileSystem = delegateFactory.create(ConnectorIdentity.ofUser("test"));
        Location tableLocation = Location.of("memory:///my_bucketed_table");
        int bucketCount = 3;

        Table table = table(
                tableLocation.toString(),
                List.of(),
                Optional.of(new HiveBucketProperty(List.of("col1"), bucketCount, List.of())),
                Map.of(TRANSACTIONAL, "true"));

        List<Location> fileLocations = List.of(
                tableLocation.appendPath("base_0000001/_orc_acid_version"),
                tableLocation.appendPath("base_0000001/bucket_00000"),
                tableLocation.appendPath("base_0000001/bucket_00001"),
                tableLocation.appendPath("base_0000001/bucket_00002"),
                tableLocation.appendPath("delete_delta_0000002_0000002_0000/bucket_00000"),
                tableLocation.appendPath("delete_delta_0000003_0000003_0000/bucket_00001"));
        for (Location fileLocation : fileLocations) {
            createOrcAcidFile(fileSystem, fileLocation, 2);
        }

        ValidWriteIdList validWriteIdsList = new ValidWriteIdList(format("10$%s.%s:10:9223372036854775807::", table.getDatabaseName(), table.getTableName()));
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                table,
                Optional.of(new HiveTablePartitioning(true, BUCKETING_V1, bucketCount, BUCKET_COLUMN_HANDLES, false, List.of(), true)),
                Optional.of(validWriteIdsList));

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        Map<String, HiveSplit> splitsByPath = drainSplits(hiveSplitSource).stream()
                .collect(Collectors.toMap(HiveSplit::getPath, Function.identity()));

        assertThat(splitsByPath.get(tableLocation.appendPath("base_0000001/bucket_00000").toString()).getAcidInfo())
                .isPresent()
                .get()
                .extracting(AcidInfo::deleteDeltaDirectories)
                .isEqualTo(List.of("delete_delta_0000002_0000002_0000"));
        assertThat(splitsByPath.get(tableLocation.appendPath("base_0000001/bucket_00001").toString()).getAcidInfo())
                .isPresent()
                .get()
                .extracting(AcidInfo::deleteDeltaDirectories)
                .isEqualTo(List.of("delete_delta_0000003_0000003_0000"));
        assertThat(splitsByPath.get(tableLocation.appendPath("base_0000001/bucket_00002").toString()).getAcidInfo())
                .isEmpty();
        assertThat(existsCount.get()).isZero();
    }

    @Test
    public void testDeleteDeltaPruningWithAttemptId()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        Location tableLocation = Location.of("memory:///my_attempt_table");

        Table table = table(
                tableLocation.toString(),
                List.of(),
                Optional.empty(),
                Map.of(TRANSACTIONAL, "true"));

        List<Location> fileLocations = List.of(
                tableLocation.appendPath("delta_0000001_0000001_0000/_orc_acid_version"),
                tableLocation.appendPath("delta_0000001_0000001_0000/bucket_00000_0"),
                tableLocation.appendPath("delta_0000001_0000001_0000/bucket_00001_0"),
                tableLocation.appendPath("delete_delta_0000002_0000002_0000/bucket_00000"));
        for (Location fileLocation : fileLocations) {
            createOrcAcidFile(fileSystem, fileLocation, 2);
        }

        ValidWriteIdList validWriteIdsList = new ValidWriteIdList(format("10$%s.%s:10:9223372036854775807::", table.getDatabaseName(), table.getTableName()));
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                table,
                Optional.empty(),
                Optional.of(validWriteIdsList));

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        Map<String, HiveSplit> splitsByPath = drainSplits(hiveSplitSource).stream()
                .collect(Collectors.toMap(HiveSplit::getPath, Function.identity()));

        assertThat(splitsByPath.get(tableLocation.appendPath("delta_0000001_0000001_0000/bucket_00000_0").toString()).getAcidInfo())
                .isPresent()
                .get()
                .extracting(AcidInfo::deleteDeltaDirectories)
                .isEqualTo(List.of("delete_delta_0000002_0000002_0000"));
        assertThat(splitsByPath.get(tableLocation.appendPath("delta_0000001_0000001_0000/bucket_00001_0").toString()).getAcidInfo())
                .isEmpty();
    }

    @Test
    public void testDeleteDeltaPruningOriginalFilesRetainAcidInfo()
            throws Exception
    {
        for (boolean bucketed : List.of(false, true)) {
            TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
            TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
            Location tableLocation = Location.of("memory:///my_original_table_" + bucketed);

            Table table = table(
                    tableLocation.toString(),
                    List.of(),
                    bucketed ? Optional.of(new HiveBucketProperty(List.of("col1"), BUCKET_COUNT, List.of())) : Optional.empty(),
                    Map.of(TRANSACTIONAL, "true"));

            List<Location> fileLocations = List.of(
                    tableLocation.appendPath("000000_0"),
                    tableLocation.appendPath("000000_0_copy_1"),
                    tableLocation.appendPath("000001_0"),
                    tableLocation.appendPath("delete_delta_0000002_0000002_0000/_orc_acid_version"),
                    tableLocation.appendPath("delete_delta_0000002_0000002_0000/bucket_00000"));
            for (Location fileLocation : fileLocations) {
                createOrcAcidFile(fileSystem, fileLocation, 2);
            }

            ValidWriteIdList validWriteIdsList = new ValidWriteIdList(format("10$%s.%s:10:9223372036854775807::", table.getDatabaseName(), table.getTableName()));
            Optional<HiveTablePartitioning> partitioning = bucketed
                    ? Optional.of(new HiveTablePartitioning(true, BUCKETING_V1, BUCKET_COUNT, BUCKET_COLUMN_HANDLES, false, List.of(), true))
                    : Optional.empty();
            BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                    fileSystemFactory,
                    TupleDomain.all(),
                    Optional.empty(),
                    table,
                    partitioning,
                    Optional.of(validWriteIdsList));

            HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
            backgroundHiveSplitLoader.start(hiveSplitSource);
            Map<String, HiveSplit> splitsByPath = drainSplits(hiveSplitSource).stream()
                    .collect(Collectors.toMap(HiveSplit::getPath, Function.identity()));

            AcidInfo bucket0First = splitsByPath.get(tableLocation.appendPath("000000_0").toString()).getAcidInfo().orElseThrow();
            AcidInfo bucket0Copy = splitsByPath.get(tableLocation.appendPath("000000_0_copy_1").toString()).getAcidInfo().orElseThrow();
            assertThat(bucket0Copy).isSameAs(bucket0First);
            assertThat(bucket0First.bucketId()).isEqualTo(0);
            assertThat(bucket0First.deleteDeltaDirectories()).containsExactly("delete_delta_0000002_0000002_0000");
            assertThat(bucket0First.originalFiles()).extracting(AcidInfo.OriginalFileInfo::name)
                    .containsExactly("000000_0", "000000_0_copy_1");
            assertThat(bucket0First.orcAcidVersionValidated()).isTrue();

            // Bucket 1 has no matching delete deltas, but MUST retain AcidInfo with originalFiles
            AcidInfo bucket1 = splitsByPath.get(tableLocation.appendPath("000001_0").toString()).getAcidInfo().orElseThrow();
            assertThat(bucket1.bucketId()).isEqualTo(1);
            assertThat(bucket1.deleteDeltaDirectories()).isEmpty();
            assertThat(bucket1.originalFiles()).extracting(AcidInfo.OriginalFileInfo::name)
                    .containsExactly("000001_0");
            assertThat(bucket1.orcAcidVersionValidated()).isTrue();
        }
    }

    @Test
    public void testDeleteDeltaPruningRetainsAcidInfoWhenVersionNotValidated()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        Location tableLocation = Location.of("memory:///my_unvalidated_table");

        Table table = table(
                tableLocation.toString(),
                List.of(),
                Optional.empty(),
                Map.of(TRANSACTIONAL, "true"));

        List<Location> fileLocations = List.of(
                tableLocation.appendPath("delta_0000001_0000001_0000/bucket_00000"),
                tableLocation.appendPath("delta_0000001_0000001_0000/bucket_00001"),
                tableLocation.appendPath("delete_delta_0000002_0000002_0000/bucket_00000"));
        for (Location fileLocation : fileLocations) {
            createOrcAcidFile(fileSystem, fileLocation);
        }

        ValidWriteIdList validWriteIdsList = new ValidWriteIdList(format("10$%s.%s:10:9223372036854775807::", table.getDatabaseName(), table.getTableName()));
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                table,
                Optional.empty(),
                Optional.of(validWriteIdsList));

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        Map<String, HiveSplit> splitsByPath = drainSplits(hiveSplitSource).stream()
                .collect(Collectors.toMap(HiveSplit::getPath, Function.identity()));

        AcidInfo bucket0 = splitsByPath.get(tableLocation.appendPath("delta_0000001_0000001_0000/bucket_00000").toString()).getAcidInfo().orElseThrow();
        assertThat(bucket0.orcAcidVersionValidated()).isFalse();
        assertThat(bucket0.deleteDeltaDirectories()).containsExactly("delete_delta_0000002_0000002_0000");

        // Bucket 1 has no matching delete deltas, but MUST retain AcidInfo because orcAcidVersionValidated is false
        AcidInfo bucket1 = splitsByPath.get(tableLocation.appendPath("delta_0000001_0000001_0000/bucket_00001").toString()).getAcidInfo().orElseThrow();
        assertThat(bucket1.orcAcidVersionValidated()).isFalse();
        assertThat(bucket1.deleteDeltaDirectories()).isEmpty();
    }

    @Test
    public void testInsertOnlyTableRejectsUnmatchedDeleteDelta()
            throws Exception
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        Location tableLocation = Location.of("memory:///my_insert_only_table");

        Table table = table(
                tableLocation.toString(),
                List.of(),
                Optional.empty(),
                Map.of(
                        TRANSACTIONAL, "true",
                        "transactional_properties", "insert_only"));

        createOrcAcidFile(fileSystem, tableLocation.appendPath("delta_0000001_0000001_0000/bucket_00000"));
        createOrcAcidFile(fileSystem, tableLocation.appendPath("delete_delta_0000002_0000002_0000/bucket_00001"));

        ValidWriteIdList validWriteIdsList = new ValidWriteIdList(format("10$%s.%s:10:9223372036854775807::", table.getDatabaseName(), table.getTableName()));
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Optional.empty(),
                table,
                Optional.empty(),
                Optional.of(validWriteIdsList));

        HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
        backgroundHiveSplitLoader.start(hiveSplitSource);
        assertTrinoExceptionThrownBy(() -> drainSplits(hiveSplitSource))
                .hasErrorCode(HIVE_BAD_DATA)
                .hasMessageContaining("Unexpected delete delta for a non full ACID table");
    }

    @Test
    public void testValidateFileBuckets()
    {
        ListMultimap<Integer, TrinoFileStatus> bucketFiles = ArrayListMultimap.create();
        bucketFiles.put(1, null);
        bucketFiles.put(3, null);
        bucketFiles.put(4, null);
        bucketFiles.put(6, null);
        bucketFiles.put(9, null);

        assertTrinoExceptionThrownBy(() -> BackgroundHiveSplitLoader.validateFileBuckets(bucketFiles, 1, "tableName", "partitionName"))
                .hasErrorCode(HIVE_INVALID_BUCKET_FILES)
                .hasMessage("Hive table 'tableName' is corrupt. The highest bucket number in the directory (9) exceeds the bucket number range " +
                        "defined by the declared bucket count (1) for partition: partitionName");

        assertTrinoExceptionThrownBy(() -> BackgroundHiveSplitLoader.validateFileBuckets(bucketFiles, 5, "tableName", "partitionName"))
                .hasErrorCode(HIVE_INVALID_BUCKET_FILES)
                .hasMessage("Hive table 'tableName' is corrupt. The highest bucket number in the directory (9) exceeds the bucket number range " +
                        "defined by the declared bucket count (5) for partition: partitionName");

        assertTrinoExceptionThrownBy(() -> BackgroundHiveSplitLoader.validateFileBuckets(bucketFiles, 9, "tableName", "partitionName"))
                .hasErrorCode(HIVE_INVALID_BUCKET_FILES)
                .hasMessage("Hive table 'tableName' is corrupt. The highest bucket number in the directory (9) exceeds the bucket number range " +
                        "defined by the declared bucket count (9) for partition: partitionName");

        BackgroundHiveSplitLoader.validateFileBuckets(bucketFiles, 10, "tableName", "partitionName");
        BackgroundHiveSplitLoader.validateFileBuckets(bucketFiles, 20, "tableName", "partitionName");
        BackgroundHiveSplitLoader.validateFileBuckets(bucketFiles, 30, "tableName", "partitionName");
    }

    @Test
    public void testBuildManifestFileIterator()
            throws IOException
    {
        CachingDirectoryLister directoryLister = new CachingDirectoryLister(new Duration(0, TimeUnit.MINUTES), DataSize.ofBytes(0), List.of(), List.of(), alwaysTrue());
        Map<String, String> schema = ImmutableMap.<String, String>builder()
                .put(FILE_INPUT_FORMAT, SYMLINK_TEXT_INPUT_FORMAT_CLASS)
                .put(SERIALIZATION_LIB, AVRO.getSerde())
                .buildOrThrow();

        Location firstFilePath = Location.of("memory:///db_name/table_name/file1");
        Location secondFilePath = Location.of("memory:///db_name/table_name/file2");
        List<Location> locations = List.of(firstFilePath, secondFilePath);

        InternalHiveSplitFactory splitFactory = new InternalHiveSplitFactory(
                "partition",
                AVRO,
                schema,
                List.of(),
                TupleDomain.all(),
                Constraint.alwaysTrue(),
                () -> true,
                ImmutableMap.of(),
                Optional.empty(),
                Optional.empty(),
                DataSize.of(512, MEGABYTE),
                false,
                Optional.empty(),
                SESSION,
                ConnectorExpressionEvaluator.NO_OP);
        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                locations,
                directoryLister);
        Iterator<InternalHiveSplit> splitIterator = backgroundHiveSplitLoader.buildManifestFileIterator(
                splitFactory,
                Location.of(TABLE_PATH),
                locations,
                true);
        List<InternalHiveSplit> splits = ImmutableList.copyOf(splitIterator);
        assertThat(splits).hasSize(2);
        assertThat(splits.get(0).getPath()).isEqualTo(firstFilePath.toString());
        assertThat(splits.get(1).getPath()).isEqualTo(secondFilePath.toString());
    }

    @Test
    public void testBuildManifestFileIteratorNestedDirectory()
            throws IOException
    {
        CachingDirectoryLister directoryLister = new CachingDirectoryLister(new Duration(5, TimeUnit.MINUTES), DataSize.of(100, KILOBYTE), List.of(), List.of(), alwaysTrue());
        Map<String, String> schema = ImmutableMap.<String, String>builder()
                .put(FILE_INPUT_FORMAT, SYMLINK_TEXT_INPUT_FORMAT_CLASS)
                .put(SERIALIZATION_LIB, AVRO.getSerde())
                .buildOrThrow();

        Location filePath = Location.of("memory:///db_name/table_name/file1");
        Location directoryPath = Location.of("memory:///db_name/table_name/dir/file2");
        List<Location> locations = List.of(filePath, directoryPath);

        InternalHiveSplitFactory splitFactory = new InternalHiveSplitFactory(
                "partition",
                AVRO,
                schema,
                List.of(),
                TupleDomain.all(),
                Constraint.alwaysTrue(),
                () -> true,
                ImmutableMap.of(),
                Optional.empty(),
                Optional.empty(),
                DataSize.of(512, MEGABYTE),
                false,
                Optional.empty(),
                SESSION,
                ConnectorExpressionEvaluator.NO_OP);

        BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                locations,
                directoryLister);
        Iterator<InternalHiveSplit> splitIterator = backgroundHiveSplitLoader.buildManifestFileIterator(
                splitFactory,
                Location.of(TABLE_PATH),
                locations,
                false);
        List<InternalHiveSplit> splits = ImmutableList.copyOf(splitIterator);
        assertThat(splits).hasSize(2);
        assertThat(splits.get(0).getPath()).isEqualTo(filePath.toString());
        assertThat(splits.get(1).getPath()).isEqualTo(directoryPath.toString());
    }

    @Test
    public void testBuildManifestFileIteratorWithCacheInvalidation()
            throws IOException
    {
        CachingDirectoryLister directoryLister = new CachingDirectoryLister(new Duration(5, TimeUnit.MINUTES), DataSize.of(1, MEGABYTE), List.of("*"), List.of("*"), alwaysTrue());
        Map<String, String> schema = ImmutableMap.<String, String>builder()
                .put(FILE_INPUT_FORMAT, SYMLINK_TEXT_INPUT_FORMAT_CLASS)
                .put(SERIALIZATION_LIB, AVRO.getSerde())
                .buildOrThrow();

        InternalHiveSplitFactory splitFactory = new InternalHiveSplitFactory(
                "partition",
                AVRO,
                schema,
                List.of(),
                TupleDomain.all(),
                Constraint.alwaysTrue(),
                () -> true,
                ImmutableMap.of(),
                Optional.empty(),
                Optional.empty(),
                DataSize.of(512, MEGABYTE),
                false,
                Optional.empty(),
                SESSION,
                ConnectorExpressionEvaluator.NO_OP);

        Location firstFilePath = Location.of("memory:///db_name/table_name/file1");
        List<Location> locations1 = List.of(firstFilePath);
        BackgroundHiveSplitLoader backgroundHiveSplitLoader1 = backgroundHiveSplitLoader(
                locations1,
                directoryLister);
        Iterator<InternalHiveSplit> splitIterator1 = backgroundHiveSplitLoader1.buildManifestFileIterator(
                splitFactory,
                Location.of(TABLE_PATH),
                locations1,
                true);
        List<InternalHiveSplit> splits1 = ImmutableList.copyOf(splitIterator1);
        assertThat(splits1).hasSize(1);
        assertThat(splits1.get(0).getPath()).isEqualTo(firstFilePath.toString());

        Location secondFilePath = Location.of("memory:///db_name/table_name/file2");
        List<Location> locations2 = List.of(firstFilePath, secondFilePath);
        BackgroundHiveSplitLoader backgroundHiveSplitLoader2 = backgroundHiveSplitLoader(
                locations2,
                directoryLister);
        Iterator<InternalHiveSplit> splitIterator2 = backgroundHiveSplitLoader2.buildManifestFileIterator(
                splitFactory,
                Location.of(TABLE_PATH),
                locations2,
                true);
        List<InternalHiveSplit> splits2 = ImmutableList.copyOf(splitIterator2);
        assertThat(splits2).hasSize(2);
        assertThat(splits2.get(0).getPath()).isEqualTo(firstFilePath.toString());
        assertThat(splits2.get(1).getPath()).isEqualTo(secondFilePath.toString());
    }

    @Test
    public void testMaxPartitions()
            throws Exception
    {
        CachingDirectoryLister directoryLister = new CachingDirectoryLister(new Duration(0, TimeUnit.MINUTES), DataSize.ofBytes(0), List.of(), List.of(), alwaysTrue());
        // zero partitions
        {
            BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                    List.of(),
                    List.of(),
                    directoryLister,
                    0);
            HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
            backgroundHiveSplitLoader.start(hiveSplitSource);
            assertThat(drainSplits(hiveSplitSource)).isEmpty();
        }

        // single partition, not crossing the limit
        {
            BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                    List.of(createPartitionMetadata()),
                    TEST_LOCATIONS,
                    directoryLister,
                    1);
            HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
            backgroundHiveSplitLoader.start(hiveSplitSource);
            assertThat(drainSplits(hiveSplitSource)).hasSize(TEST_LOCATIONS.size());
        }

        // single partition, crossing the limit
        {
            int partitionLimit = 0;
            BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                    List.of(createPartitionMetadata()),
                    TEST_LOCATIONS,
                    directoryLister,
                    partitionLimit);
            HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
            backgroundHiveSplitLoader.start(hiveSplitSource);
            assertThatThrownBy(() -> drainSplits(hiveSplitSource))
                    .isInstanceOf(TrinoException.class)
                    .hasMessage(format(
                            "Query over table '%s' can potentially read more than %s partitions",
                            SIMPLE_TABLE.getSchemaTableName(),
                            partitionLimit));
        }

        // multiple partitions, not crossing the limit
        {
            int partitionLimit = 3;
            List<HivePartitionMetadata> partitions = List.of(createPartitionMetadata(), createPartitionMetadata(), createPartitionMetadata());
            BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                    partitions,
                    TEST_LOCATIONS,
                    directoryLister,
                    partitionLimit);
            HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
            backgroundHiveSplitLoader.start(hiveSplitSource);
            assertThat(drainSplits(hiveSplitSource)).hasSize(TEST_LOCATIONS.size() * partitions.size());
        }

        // multiple partitions, crossing the limit
        {
            int partitionLimit = 3;
            BackgroundHiveSplitLoader backgroundHiveSplitLoader = backgroundHiveSplitLoader(
                    List.of(createPartitionMetadata(), createPartitionMetadata(), createPartitionMetadata(), createPartitionMetadata()),
                    TEST_LOCATIONS,
                    directoryLister,
                    partitionLimit);
            HiveSplitSource hiveSplitSource = hiveSplitSource(backgroundHiveSplitLoader);
            backgroundHiveSplitLoader.start(hiveSplitSource);
            assertThatThrownBy(() -> drainSplits(hiveSplitSource))
                    .isInstanceOf(TrinoException.class)
                    .hasMessage(format(
                            "Query over table '%s' can potentially read more than %s partitions",
                            SIMPLE_TABLE.getSchemaTableName(),
                            partitionLimit));
        }
    }

    private static HivePartitionMetadata createPartitionMetadata()
    {
        return new HivePartitionMetadata(
                new HivePartition(SIMPLE_TABLE.getSchemaTableName()),
                Optional.empty(),
                ImmutableMap.of());
    }

    private static void createOrcAcidFile(TrinoFileSystem fileSystem, Location location)
            throws IOException
    {
        createOrcAcidFile(fileSystem, location, 2);
    }

    private static void createOrcAcidFile(TrinoFileSystem fileSystem, Location location, int orcAcidVersion)
            throws IOException
    {
        try (OutputStream outputStream = fileSystem.newOutputFile(location).create()) {
            if (location.fileName().equals("_orc_acid_version")) {
                outputStream.write(String.valueOf(orcAcidVersion).getBytes(UTF_8));
                return;
            }
            Resources.copy(getResource("fullacidNationTableWithOriginalFiles/000000_0"), outputStream);
        }
    }

    private static List<String> drain(HiveSplitSource source)
            throws Exception
    {
        return drainSplits(source).stream()
                .map(HiveSplit::getPath)
                .toList();
    }

    private static List<HiveSplit> drainSplits(HiveSplitSource source)
            throws Exception
    {
        ImmutableList.Builder<HiveSplit> splits = ImmutableList.builder();
        DynamicFilterSnapshot dynamicFilterSnapshot = new DynamicFilterSnapshot(TupleDomain.all(), true);
        while (!source.isFinished()) {
            List<ConnectorSplit> batch;
            try {
                batch = source.getNextBatch(100, dynamicFilterSnapshot).get();
            }
            catch (ExecutionException e) {
                throwIfUnchecked(e.getCause());
                throw e;
            }
            batch.stream()
                    .map(HiveSplit.class::cast)
                    .forEach(splits::add);
        }
        return splits.build();
    }

    private BackgroundHiveSplitLoader backgroundHiveSplitLoader(
            Set<ColumnHandle> dynamicFilterColumns,
            DynamicFilterState dynamicFilterState)
            throws IOException
    {
        TrinoFileSystemFactory fileSystemFactory = createTestingFileSystem(TEST_LOCATIONS);
        return backgroundHiveSplitLoader(
                fileSystemFactory,
                TupleDomain.all(),
                Constraint.alwaysTrue(),
                Optional.empty(),
                SIMPLE_TABLE,
                Optional.empty(),
                Optional.empty(),
                dynamicFilterColumns,
                dynamicFilterState);
    }

    private static TrinoFileSystemFactory createTestingFileSystem(Collection<Location> locations)
            throws IOException
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        for (Location location : locations) {
            try (OutputStream outputStream = fileSystem.newOutputFile(location).create()) {
                outputStream.write(new byte[10]);
            }
        }
        return fileSystemFactory;
    }

    private BackgroundHiveSplitLoader backgroundHiveSplitLoader(
            List<Location> locations,
            TupleDomain<HiveColumnHandle> tupleDomain,
            Constraint constraint)
            throws IOException
    {
        return backgroundHiveSplitLoader(
                locations,
                tupleDomain,
                constraint,
                Optional.empty(),
                SIMPLE_TABLE,
                Optional.empty());
    }

    private BackgroundHiveSplitLoader backgroundHiveSplitLoader(
            List<Location> locations,
            TupleDomain<HiveColumnHandle> tupleDomain,
            Constraint constraint,
            ConnectorExpressionEvaluator evaluator)
            throws IOException
    {
        List<HivePartitionMetadata> hivePartitionMetadatas = List.of(
                new HivePartitionMetadata(
                        new HivePartition(new SchemaTableName("testSchema", "table_name")),
                        Optional.empty(),
                        ImmutableMap.of()));
        TrinoFileSystemFactory fileSystemFactory = createTestingFileSystem(locations);
        return new BackgroundHiveSplitLoader(
                SIMPLE_TABLE,
                hivePartitionMetadatas.iterator(),
                tupleDomain,
                constraint,
                TESTING_TYPE_MANAGER,
                createBucketSplitInfo(Optional.empty(), Optional.empty()),
                SESSION,
                fileSystemFactory,
                new CachingDirectoryLister(new HiveConfig()),
                executor,
                2,
                false,
                false,
                Optional.empty(),
                Optional.empty(),
                100,
                ImmutableSet.of(),
                completedState(),
                evaluator);
    }

    private BackgroundHiveSplitLoader backgroundHiveSplitLoader(
            List<Location> locations,
            TupleDomain<HiveColumnHandle> compactEffectivePredicate,
            Constraint constraint,
            Optional<HiveBucketFilter> hiveBucketFilter,
            Table table,
            Optional<HiveTablePartitioning> tablePartitioning)
            throws IOException
    {
        TrinoFileSystemFactory fileSystemFactory = createTestingFileSystem(locations);
        return backgroundHiveSplitLoader(
                fileSystemFactory,
                compactEffectivePredicate,
                constraint,
                hiveBucketFilter,
                table,
                tablePartitioning,
                Optional.empty(),
                ImmutableSet.of(),
                completedState());
    }

    private BackgroundHiveSplitLoader backgroundHiveSplitLoader(
            TrinoFileSystemFactory fileSystemFactory,
            TupleDomain<HiveColumnHandle> compactEffectivePredicate,
            Optional<HiveBucketFilter> hiveBucketFilter,
            Table table,
            Optional<HiveTablePartitioning> tablePartitioning,
            Optional<ValidWriteIdList> validWriteIds)
    {
        return backgroundHiveSplitLoader(
                fileSystemFactory,
                compactEffectivePredicate,
                Constraint.alwaysTrue(),
                hiveBucketFilter,
                table,
                tablePartitioning,
                validWriteIds,
                ImmutableSet.of(),
                completedState());
    }

    private BackgroundHiveSplitLoader backgroundHiveSplitLoader(
            TrinoFileSystemFactory fileSystemFactory,
            TupleDomain<HiveColumnHandle> compactEffectivePredicate,
            Constraint constraint,
            Optional<HiveBucketFilter> hiveBucketFilter,
            Table table,
            Optional<HiveTablePartitioning> tablePartitioning,
            Optional<ValidWriteIdList> validWriteIds,
            Set<ColumnHandle> dynamicFilterColumns,
            DynamicFilterState dynamicFilterState)
    {
        List<HivePartitionMetadata> hivePartitionMetadatas =
                List.of(
                        new HivePartitionMetadata(
                                new HivePartition(new SchemaTableName("testSchema", "table_name")),
                                Optional.empty(),
                                ImmutableMap.of()));

        return new BackgroundHiveSplitLoader(
                table,
                hivePartitionMetadatas.iterator(),
                compactEffectivePredicate,
                constraint,
                TESTING_TYPE_MANAGER,
                createBucketSplitInfo(tablePartitioning, hiveBucketFilter),
                SESSION,
                fileSystemFactory,
                new CachingDirectoryLister(new HiveConfig()),
                executor,
                2,
                false,
                false,
                validWriteIds,
                Optional.empty(),
                100,
                dynamicFilterColumns,
                dynamicFilterState,
                ConnectorExpressionEvaluator.NO_OP);
    }

    private BackgroundHiveSplitLoader backgroundHiveSplitLoader(
            List<Location> locations,
            DirectoryLister directoryLister)
            throws IOException
    {
        List<HivePartitionMetadata> partitions = List.of(
                new HivePartitionMetadata(
                        new HivePartition(new SchemaTableName("testSchema", "table_name")),
                        Optional.empty(),
                        ImmutableMap.of()));
        return backgroundHiveSplitLoader(partitions, locations, directoryLister, 100);
    }

    private BackgroundHiveSplitLoader backgroundHiveSplitLoader(
            List<HivePartitionMetadata> partitions,
            List<Location> locations,
            DirectoryLister directoryLister,
            int maxPartitions)
            throws IOException
    {
        ConnectorSession connectorSession = getHiveSession(new HiveConfig()
                .setMaxSplitSize(DataSize.of(1, GIGABYTE)));

        TrinoFileSystemFactory fileSystemFactory = createTestingFileSystem(locations);
        return new BackgroundHiveSplitLoader(
                SIMPLE_TABLE,
                partitions.iterator(),
                TupleDomain.none(),
                Constraint.alwaysTrue(),
                TESTING_TYPE_MANAGER,
                Optional.empty(),
                connectorSession,
                fileSystemFactory,
                directoryLister,
                executor,
                2,
                false,
                false,
                Optional.empty(),
                Optional.empty(),
                maxPartitions,
                ImmutableSet.of(),
                completedState(),
                ConnectorExpressionEvaluator.NO_OP);
    }

    private BackgroundHiveSplitLoader backgroundHiveSplitLoaderOfflinePartitions()
            throws IOException
    {
        ConnectorSession connectorSession = getHiveSession(new HiveConfig()
                .setMaxSplitSize(DataSize.of(1, GIGABYTE)));

        TrinoFileSystemFactory fileSystemFactory = createTestingFileSystem(TEST_LOCATIONS);
        return new BackgroundHiveSplitLoader(
                SIMPLE_TABLE,
                createPartitionMetadataWithOfflinePartitions(),
                TupleDomain.all(),
                Constraint.alwaysTrue(),
                TESTING_TYPE_MANAGER,
                createBucketSplitInfo(Optional.empty(), Optional.empty()),
                connectorSession,
                fileSystemFactory,
                new CachingDirectoryLister(new HiveConfig()),
                executor,
                2,
                false,
                false,
                Optional.empty(),
                Optional.empty(),
                100,
                ImmutableSet.of(),
                completedState(),
                ConnectorExpressionEvaluator.NO_OP);
    }

    private static Iterator<HivePartitionMetadata> createPartitionMetadataWithOfflinePartitions()
            throws RuntimeException
    {
        return new AbstractIterator<>()
        {
            // This iterator is crafted to return a valid partition for the first calls to
            // hasNext() and next(), and then it should throw for the second call to hasNext()
            private int position = -1;

            @Override
            protected HivePartitionMetadata computeNext()
            {
                position++;
                return switch (position) {
                    case 0 -> new HivePartitionMetadata(new HivePartition(new SchemaTableName("testSchema", "table_name")), Optional.empty(), ImmutableMap.of());
                    case 1 -> throw new RuntimeException("OFFLINE");
                    default -> endOfData();
                };
            }
        };
    }

    private HiveSplitSource hiveSplitSource(HiveSplitLoader hiveSplitLoader)
    {
        return HiveSplitSource.allAtOnce(
                SESSION,
                SIMPLE_TABLE.getDatabaseName(),
                SIMPLE_TABLE.getTableName(),
                1,
                DataSize.of(32, MEGABYTE),
                Integer.MAX_VALUE,
                hiveSplitLoader,
                executor,
                new CounterStat(),
                new NoopSplitAffinityProvider(),
                false,
                completedState());
    }

    private static Table table(
            String location,
            List<Column> partitionColumns,
            Optional<HiveBucketProperty> bucketProperty,
            Map<String, String> tableParameters)
    {
        return table(
                location,
                partitionColumns,
                bucketProperty,
                tableParameters,
                ORC.toStorageFormat());
    }

    private static Table table(
            String location,
            List<Column> partitionColumns,
            Optional<HiveBucketProperty> bucketProperty,
            Map<String, String> tableParameters,
            StorageFormat storageFormat)
    {
        Table.Builder tableBuilder = Table.builder();
        tableBuilder.getStorageBuilder()
                .setStorageFormat(storageFormat)
                .setLocation(location)
                .setSkewed(false)
                .setBucketProperty(bucketProperty);

        return tableBuilder
                .setDatabaseName("test_dbname")
                .setOwner(Optional.of("testOwner"))
                .setTableName("test_table")
                .setTableType(MANAGED_TABLE.name())
                .setDataColumns(List.of(new Column("col1", HIVE_STRING, Optional.empty(), Map.of())))
                .setParameters(tableParameters)
                .setPartitionColumns(partitionColumns)
                .build();
    }

    private static TrinoFileSystemFactory countingExistsFileSystemFactory(TrinoFileSystemFactory delegateFactory, AtomicInteger existsCount)
    {
        return identity -> new ForwardingTrinoFileSystem(delegateFactory.create(identity))
        {
            @Override
            public TrinoInputFile newInputFile(Location location)
            {
                return wrap(super.newInputFile(location));
            }

            @Override
            public TrinoInputFile newInputFile(Location location, long length)
            {
                return wrap(super.newInputFile(location, length));
            }

            @Override
            public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
            {
                return wrap(super.newInputFile(location, length, lastModified));
            }

            private TrinoInputFile wrap(TrinoInputFile delegate)
            {
                return new TrinoInputFile()
                {
                    @Override
                    public TrinoInput newInput()
                            throws IOException
                    {
                        return delegate.newInput();
                    }

                    @Override
                    public TrinoInputStream newStream()
                            throws IOException
                    {
                        return delegate.newStream();
                    }

                    @Override
                    public long length()
                            throws IOException
                    {
                        return delegate.length();
                    }

                    @Override
                    public Instant lastModified()
                            throws IOException
                    {
                        return delegate.lastModified();
                    }

                    @Override
                    public boolean exists()
                            throws IOException
                    {
                        existsCount.incrementAndGet();
                        return delegate.exists();
                    }

                    @Override
                    public Location location()
                    {
                        return delegate.location();
                    }
                };
            }
        };
    }

    private record ListSingleFileFileSystemFactory(FileEntry fileEntry)
            implements TrinoFileSystemFactory
    {
        @Override
        public TrinoFileSystem create(ConnectorIdentity identity)
        {
            return new TrinoFileSystem()
            {
                @Override
                public Optional<Boolean> directoryExists(Location location)
                {
                    return Optional.empty();
                }

                @Override
                public FileIterator listFiles(Location location)
                {
                    Iterator<FileEntry> iterator = List.of(fileEntry).iterator();
                    return new FileIterator()
                    {
                        @Override
                        public boolean hasNext()
                        {
                            return iterator.hasNext();
                        }

                        @Override
                        public FileEntry next()
                        {
                            return iterator.next();
                        }
                    };
                }

                @Override
                public TrinoInputFile newInputFile(Location location)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public TrinoInputFile newInputFile(Location location, long length)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public TrinoOutputFile newOutputFile(Location location)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void deleteFile(Location location)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void deleteDirectory(Location location)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void renameFile(Location source, Location target)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void createDirectory(Location location)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void renameDirectory(Location source, Location target)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public Set<Location> listDirectories(Location location)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
                {
                    throw new UnsupportedOperationException();
                }
            };
        }
    }
}
