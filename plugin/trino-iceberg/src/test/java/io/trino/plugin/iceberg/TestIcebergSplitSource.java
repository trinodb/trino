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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Streams;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.cache.NoopSplitAffinityProvider;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.cache.CachingHiveMetastore;
import io.trino.plugin.hive.TrinoViewHiveMetastore;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.orc.OrcWriterConfig;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.plugin.iceberg.catalog.file.FileMetastoreTableOperationsProvider;
import io.trino.plugin.iceberg.catalog.hms.TrinoHiveCatalog;
import io.trino.plugin.iceberg.encryption.DefaultEncryptionManagerFactory;
import io.trino.plugin.iceberg.encryption.DeletionVectorDecryptionData;
import io.trino.plugin.iceberg.encryption.IcebergEncryptionConfig;
import io.trino.plugin.iceberg.encryption.ParquetFileDecryptionData;
import io.trino.spi.SplitWeight;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Int128;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.testing.TestingConnectorSession;
import io.trino.testing.sql.TestTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedInputFile;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionKeyMetadata;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.EncryptionTestHelpers;
import org.apache.iceberg.encryption.NativeEncryptionInputFile;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.encryption.NativeEncryptionOutputFile;
import org.apache.iceberg.formats.FileWriterBuilder;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.metrics.InMemoryMetricsReporter;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.SerializableFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Maps.transformValues;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.trino.metastore.cache.CachingHiveMetastore.createPerTransactionCache;
import static io.trino.plugin.iceberg.IcebergSplitSource.createFileStatisticsDomain;
import static io.trino.plugin.iceberg.IcebergSplitSource.deleteFileDecryptionData;
import static io.trino.plugin.iceberg.IcebergSplitSource.parquetFileDecryptionData;
import static io.trino.plugin.iceberg.IcebergTestUtils.FILE_IO_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.IcebergTestUtils.getHiveMetastore;
import static io.trino.plugin.iceberg.IcebergTestUtils.withSmallRowGroups;
import static io.trino.plugin.iceberg.util.EqualityDeleteUtils.writeEqualityDeleteForTable;
import static io.trino.spi.connector.Constraint.alwaysTrue;
import static io.trino.spi.predicate.FloatingPointValueSet.nanValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.tpch.TpchTable.NATION;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.Float.floatToRawIntBits;
import static java.util.Locale.ENGLISH;
import static org.apache.iceberg.TableProperties.ENCRYPTION_TABLE_KEY;
import static org.apache.iceberg.encryption.EncryptedFiles.encryptedOutput;
import static org.apache.iceberg.formats.FormatModelRegistry.positionDeleteWriteBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestIcebergSplitSource
        extends AbstractTestQueryFramework
{
    private static final ConnectorSession SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(new IcebergSessionProperties(
                    new IcebergConfig(),
                    new IcebergEncryptionConfig(),
                    new OrcReaderConfig(),
                    new OrcWriterConfig(),
                    new ParquetReaderConfig(),
                    new ParquetWriterConfig())
                    .getSessionProperties())
            .build();

    private static final EncryptionManager NON_NATIVE_ENCRYPTION_MANAGER = new EncryptionManager()
    {
        @Override
        public InputFile decrypt(EncryptedInputFile encrypted)
        {
            return encrypted.encryptedInputFile();
        }

        @Override
        public EncryptedOutputFile encrypt(OutputFile rawOutput)
        {
            throw new UnsupportedOperationException();
        }
    };

    private TrinoFileSystemFactory fileSystemFactory;
    private TrinoCatalog catalog;
    private HiveMetastore metastore;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = IcebergQueryRunner.builder()
                .setInitialTables(NATION)
                .build();

        metastore = getHiveMetastore(queryRunner);

        this.fileSystemFactory = getFileSystemFactory(queryRunner);
        CachingHiveMetastore cachingHiveMetastore = createPerTransactionCache(metastore, 1000);
        this.catalog = new TrinoHiveCatalog(
                new CatalogName("hive"),
                cachingHiveMetastore,
                new TrinoViewHiveMetastore(cachingHiveMetastore, false, "trino-version", "test"),
                fileSystemFactory,
                FILE_IO_FACTORY,
                TESTING_TYPE_MANAGER,
                new FileMetastoreTableOperationsProvider(fileSystemFactory, FILE_IO_FACTORY, new DefaultEncryptionManagerFactory(Optional.of(new TestingFileMetastoreKeyManagementClient()))),
                false,
                false,
                false,
                new IcebergConfig().isHideMaterializedViewStorageTable(),
                directExecutor(),
                newDirectExecutorService());

        return queryRunner;
    }

    @Test
    public void testFileStatisticsDomain()
            throws Exception
    {
        SchemaTableName schemaTableName = new SchemaTableName("tpch", "nation");
        Table nationTable = catalog.loadTable(SESSION, schemaTableName);
        IcebergTableHandle tableHandle = createTableHandle(schemaTableName, nationTable, TupleDomain.all());

        IcebergSplit split = generateSplit(nationTable, tableHandle);
        assertThat(split.fileStatisticsDomain()).isEqualTo(TupleDomain.all());
        assertThat(split.parquetFileDecryptionData()).isEmpty();

        IcebergColumnHandle nationKey = IcebergColumnHandle.optional(new ColumnIdentity(1, "nationkey", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                .columnType(BIGINT)
                .build();
        tableHandle = createTableHandle(schemaTableName, nationTable, TupleDomain.fromFixedValues(ImmutableMap.of(nationKey, NullableValue.of(BIGINT, 1L))));
        split = generateSplit(nationTable, tableHandle);
        assertThat(split.fileStatisticsDomain()).isEqualTo(TupleDomain.withColumnDomains(
                ImmutableMap.of(nationKey, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 0L, true, 24L, true)), false))));

        IcebergColumnHandle regionKey = IcebergColumnHandle.optional(new ColumnIdentity(3, "regionkey", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                .columnType(BIGINT)
                .build();
        // Stats for regionKey are included when it's in dynamicFilterColumns, even when the per-batch predicate has not yet resolved
        split = generateSplit(SESSION, nationTable, tableHandle, ImmutableSet.of(regionKey), DynamicFilterSnapshot.EMPTY);
        assertThat(split.fileStatisticsDomain()).isEqualTo(TupleDomain.withColumnDomains(
                ImmutableMap.of(
                        nationKey, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 0L, true, 24L, true)), false),
                        regionKey, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 0L, true, 4L, true)), false))));
    }

    @Test
    public void testLargeDynamicFilterValueSetPruning()
            throws Exception
    {
        SchemaTableName schemaTableName = new SchemaTableName("tpch", "nation");
        Table nationTable = catalog.loadTable(SESSION, schemaTableName);
        IcebergTableHandle tableHandle = createTableHandle(schemaTableName, nationTable, TupleDomain.all());
        IcebergColumnHandle nationKey = IcebergColumnHandle.optional(new ColumnIdentity(1, "nationkey", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                .columnType(BIGINT)
                .build();

        // value set covering the file's nationkey range keeps the file
        assertThat(generateSplits(nationTable, tableHandle, nationKey, multipleValues(LongStream.rangeClosed(0, 300)))).hasSize(1);
        // Iceberg prunes the file when the span of the value set misses the file's nationkey range
        InMemoryMetricsReporter metricsReporter = new InMemoryMetricsReporter();
        assertThat(generateSplits(nationTable, tableHandle, nationKey, multipleValues(LongStream.rangeClosed(100, 400)), metricsReporter)).isEmpty();
        assertThat(metricsReporter.scanReport().scanMetrics().skippedDataFiles().value()).isEqualTo(1);
        // Trino prunes the file when the span of the value set overlaps the file but the values miss it
        metricsReporter = new InMemoryMetricsReporter();
        assertThat(generateSplits(nationTable, tableHandle, nationKey, multipleValues(LongStream.concat(LongStream.rangeClosed(-300, -1), LongStream.rangeClosed(30, 330))), metricsReporter)).isEmpty();
        assertThat(metricsReporter.scanReport().scanMetrics().skippedDataFiles().value()).isEqualTo(0);
    }

    @Test
    public void testLargeDynamicFilterValueSetBucketPruning()
            throws Exception
    {
        String tableName = "test_large_dynamic_filter_bucket_pruning";
        assertUpdate("CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['bucket(key, 2)']) AS SELECT key FROM UNNEST(sequence(0, 999)) t(key)", 1000);
        try {
            BucketedTable table = loadBucketedTable(tableName);
            SerializableFunction<Long, Integer> bucket = Transforms.<Long>bucket(2).bind(Types.LongType.get());

            // value set of one bucket prunes the file of the other bucket
            assertThat(generateSplits(table, multipleValues(LongStream.range(0, 1000).filter(value -> bucket.apply(value) == 0)))).hasSize(1);
            assertThat(generateSplits(table, multipleValues(LongStream.range(0, 1000).filter(value -> bucket.apply(value) == 1)))).hasSize(1);
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testLargeDynamicFilterValueSetBucketStatisticsPruning()
            throws Exception
    {
        String tableName = "test_large_dynamic_filter_bucket_statistics_pruning";
        assertUpdate("CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['bucket(key, 2)']) AS SELECT key FROM UNNEST(sequence(0, 499)) t(key)", 500);
        try {
            assertUpdate("INSERT INTO " + tableName + " SELECT key FROM UNNEST(sequence(500, 999)) t(key)", 500);
            BucketedTable table = loadBucketedTable(tableName);

            // Iceberg prunes the files outside the span of the value set
            InMemoryMetricsReporter metricsReporter = new InMemoryMetricsReporter();
            assertThat(generateSplits(table.table(), table.tableHandle(), table.key(), multipleValues(LongStream.range(0, 300)), metricsReporter)).hasSize(2);
            assertThat(metricsReporter.scanReport().scanMetrics().skippedDataFiles().value()).isEqualTo(2);
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testRangeBucketPruning()
            throws Exception
    {
        String tableName = "test_range_bucket_pruning";
        assertUpdate("CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['bucket(key, 8)']) AS SELECT key, key % 100 AS other FROM UNNEST(sequence(0, 999)) t(key)", 1000);
        try {
            BucketedTable table = loadBucketedTable(tableName);
            SerializableFunction<Long, Integer> bucket = Transforms.<Long>bucket(8).bind(Types.LongType.get());
            Set<Integer> allBuckets = IntStream.range(0, 8).boxed().collect(toImmutableSet());

            // range on the bucket column keeps only the files of buckets holding its values
            Set<Integer> rangeBuckets = LongStream.rangeClosed(10, 12).mapToObj(bucket::apply).collect(toImmutableSet());
            Domain range = Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 10L, true, 12L, true)), false);
            assertBucketFiles(table, generateSplits(table, range), rangeBuckets);
            assertBucketFiles(table, generateSplits(table, Domain.create(range.getValues(), true)), rangeBuckets);

            IcebergTableHandle rangeTableHandle = createTableHandle(table.tableHandle().getSchemaTableName(), table.table(), TupleDomain.withColumnDomains(ImmutableMap.of(table.key(), range)));
            assertBucketFiles(table, generateSplits(table.table(), rangeTableHandle, table.key(), Domain.all(BIGINT)), rangeBuckets);

            // ranges expand up to 1000 values for 8 buckets
            List<Long> bucketZeroValues = LongStream.iterate(2, value -> value + 1)
                    .filter(value -> bucket.apply(value) == 0)
                    .limit(999)
                    .boxed()
                    .collect(toImmutableList());
            Domain twoValueRange = Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 0L, true, 1L, true)), false);
            Domain limitValues = twoValueRange.union(Domain.multipleValues(BIGINT, bucketZeroValues.subList(0, 998)));
            assertBucketFiles(table, generateSplits(table, limitValues), ImmutableSet.of(0, bucket.apply(0L), bucket.apply(1L)));
            Domain overLimitValues = twoValueRange.union(Domain.multipleValues(BIGINT, bucketZeroValues));
            assertBucketFiles(table, generateSplits(table, overLimitValues), allBuckets);

            // range on a column other than the bucket column keeps all files
            IcebergColumnHandle other = IcebergColumnHandle.optional(new ColumnIdentity(2, "other", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                    .columnType(BIGINT)
                    .build();
            assertBucketFiles(table, generateSplits(table.table(), table.tableHandle(), other, range), allBuckets);
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    private static Domain multipleValues(LongStream values)
    {
        return Domain.multipleValues(BIGINT, values.boxed().collect(toImmutableList()));
    }

    private List<IcebergSplit> generateSplits(Table table, IcebergTableHandle tableHandle, IcebergColumnHandle column, Domain dynamicFilterDomain)
            throws Exception
    {
        return generateSplits(table, tableHandle, column, dynamicFilterDomain, new InMemoryMetricsReporter());
    }

    private List<IcebergSplit> generateSplits(Table table, IcebergTableHandle tableHandle, IcebergColumnHandle column, Domain dynamicFilterDomain, InMemoryMetricsReporter metricsReporter)
            throws Exception
    {
        TupleDomain<ColumnHandle> dynamicFilterPredicate = TupleDomain.<ColumnHandle>withColumnDomains(ImmutableMap.of(column, dynamicFilterDomain));
        return generateSplits(SESSION, table, tableHandle, ImmutableSet.of(column), new DynamicFilterSnapshot(dynamicFilterPredicate, true), metricsReporter);
    }

    private List<IcebergSplit> generateSplits(BucketedTable table, Domain keyDomain)
            throws Exception
    {
        return generateSplits(table.table(), table.tableHandle(), table.key(), keyDomain);
    }

    private BucketedTable loadBucketedTable(String tableName)
    {
        SchemaTableName schemaTableName = new SchemaTableName("tpch", tableName);
        Table table = catalog.loadTable(SESSION, schemaTableName);
        IcebergColumnHandle key = IcebergColumnHandle.optional(new ColumnIdentity(1, "key", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                .columnType(BIGINT)
                .build();
        return new BucketedTable(table, createTableHandle(schemaTableName, table, TupleDomain.all()), key);
    }

    private static void assertBucketFiles(BucketedTable table, List<IcebergSplit> splits, Set<Integer> buckets)
            throws IOException
    {
        try (CloseableIterable<FileScanTask> tasks = table.table().newScan().planFiles()) {
            List<String> bucketFiles = Streams.stream(tasks)
                    .filter(task -> buckets.contains(task.file().partition().get(0, Integer.class)))
                    .map(task -> task.file().location())
                    .collect(toImmutableList());
            assertEqualsIgnoreOrder(splits.stream().map(IcebergSplit::path).collect(toImmutableList()), bucketFiles);
        }
    }

    private record BucketedTable(Table table, IcebergTableHandle tableHandle, IcebergColumnHandle key) {}

    @Test
    public void testBigintPartitionPruning()
    {
        IcebergColumnHandle bigintColumn = IcebergColumnHandle.optional(new ColumnIdentity(1, "name", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                .columnType(BIGINT)
                .build();
        assertThat(IcebergSplitSource.partitionMatchesPredicate(
                ImmutableSet.of(bigintColumn),
                () -> ImmutableMap.of(bigintColumn, NullableValue.of(BIGINT, 1000L)),
                TupleDomain.fromFixedValues(ImmutableMap.of(bigintColumn, NullableValue.of(BIGINT, 100L))))).isFalse();
        assertThat(IcebergSplitSource.partitionMatchesPredicate(
                ImmutableSet.of(bigintColumn),
                () -> ImmutableMap.of(bigintColumn, NullableValue.of(BIGINT, 1000L)),
                TupleDomain.fromFixedValues(ImmutableMap.of(bigintColumn, NullableValue.of(BIGINT, 1000L))))).isTrue();
        assertThat(IcebergSplitSource.partitionMatchesPredicate(
                ImmutableSet.of(bigintColumn),
                () -> ImmutableMap.of(bigintColumn, NullableValue.of(BIGINT, 1000L)),
                TupleDomain.fromFixedValues(ImmutableMap.of(bigintColumn, NullableValue.asNull(BIGINT))))).isFalse();
    }

    @Test
    public void testBigintStatisticsPruning()
    {
        IcebergColumnHandle bigintColumn = IcebergColumnHandle.optional(new ColumnIdentity(1, "name", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                .columnType(BIGINT)
                .build();
        Map<Integer, Type.PrimitiveType> primitiveTypes = ImmutableMap.of(1, Types.LongType.get());
        Map<Integer, ByteBuffer> lowerBound = ImmutableMap.of(1, Conversions.toByteBuffer(Types.LongType.get(), 1000L));
        Map<Integer, ByteBuffer> upperBound = ImmutableMap.of(1, Conversions.toByteBuffer(Types.LongType.get(), 2000L));
        TupleDomain<IcebergColumnHandle> domainLowerUpperBound = TupleDomain.withColumnDomains(
                ImmutableMap.of(bigintColumn, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 1000L, true, 2000L, true)), false)));
        List<IcebergColumnHandle> predicatedColumns = ImmutableList.of(bigintColumn);

        assertThat(createFileStatisticsDomain(primitiveTypes, lowerBound, upperBound, ImmutableMap.of(1, 0L), null, predicatedColumns))
                .isEqualTo(domainLowerUpperBound);

        TupleDomain<IcebergColumnHandle> domainLowerUpperBoundAllowNulls = TupleDomain.withColumnDomains(
                ImmutableMap.of(bigintColumn, Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 1000L, true, 2000L, true)), true)));
        assertThat(createFileStatisticsDomain(primitiveTypes, lowerBound, upperBound, ImmutableMap.of(1, 1L), null, predicatedColumns))
                .isEqualTo(domainLowerUpperBoundAllowNulls);
    }

    @Test
    public void testVariantStatisticsDoNotPrune()
    {
        IcebergColumnHandle column = IcebergColumnHandle.optional(new ColumnIdentity(1, "v", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                .columnType(VARIANT)
                .build();
        // Bounds of a variant are for its shredded fields, and are not read
        Map<Integer, ByteBuffer> bounds = ImmutableMap.of(1, ByteBuffer.wrap(new byte[] {1}));

        assertThat(createFileStatisticsDomain(ImmutableMap.of(1, Types.VariantType.get()), bounds, bounds, ImmutableMap.of(1, 0L), null, ImmutableList.of(column)))
                .isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(column, Domain.notNull(VARIANT))));
    }

    @Test
    public void testFloatingPointStatisticsPruning()
    {
        for (io.trino.spi.type.Type type : ImmutableList.of(REAL, DOUBLE)) {
            Type.PrimitiveType icebergType = type.equals(REAL) ? Types.FloatType.get() : Types.DoubleType.get();
            Object bound = type.equals(REAL) ? (Object) 1.0f : 1.0;
            Object value = type.equals(REAL) ? (Object) (long) floatToRawIntBits(1.0f) : 1.0;
            IcebergColumnHandle column = IcebergColumnHandle.optional(new ColumnIdentity(1, "x", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                    .columnType(type)
                    .build();
            Map<Integer, Type.PrimitiveType> primitiveTypes = ImmutableMap.of(1, icebergType);
            Map<Integer, ByteBuffer> bounds = ImmutableMap.of(1, Conversions.toByteBuffer(icebergType, bound));
            List<IcebergColumnHandle> columns = ImmutableList.of(column);
            Domain valuesWithNaN = Domain.multipleValues(type, ImmutableList.of(value, nanValue(type)));
            TupleDomain<IcebergColumnHandle> nanPredicate = TupleDomain.withColumnDomains(ImmutableMap.of(column, Domain.singleValue(type, nanValue(type))));

            for (Map<Integer, Long> nanCounts : ImmutableList.of(ImmutableMap.<Integer, Long>of(), ImmutableMap.of(1, 1L))) {
                TupleDomain<IcebergColumnHandle> domain = createFileStatisticsDomain(primitiveTypes, bounds, bounds, ImmutableMap.of(1, 0L), nanCounts, columns);
                assertThat(domain).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(column, valuesWithNaN)));
                assertThat(domain.overlaps(nanPredicate)).isTrue();
            }
            assertThat(createFileStatisticsDomain(primitiveTypes, bounds, bounds, ImmutableMap.of(1, 0L), null, columns))
                    .isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(column, valuesWithNaN)));
            assertThat(createFileStatisticsDomain(primitiveTypes, bounds, bounds, ImmutableMap.of(1, 0L), ImmutableMap.of(1, 0L), columns))
                    .isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(column, Domain.singleValue(type, value))));

            for (Map<Integer, ByteBuffer> lowerBounds : ImmutableList.of(bounds, ImmutableMap.<Integer, ByteBuffer>of())) {
                for (Map<Integer, ByteBuffer> upperBounds : ImmutableList.of(bounds, ImmutableMap.<Integer, ByteBuffer>of())) {
                    assertThat(createFileStatisticsDomain(primitiveTypes, lowerBounds, upperBounds, null, null, columns).overlaps(nanPredicate)).isTrue();
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"PARQUET", "ORC"})
    public void testNaNPruningWithFiniteBounds(String format)
            throws Exception
    {
        String tableName = "test_nan_pruning_" + format.toLowerCase(ENGLISH);
        assertUpdate("CREATE TABLE " + tableName + " WITH (format = '" + format + "') AS SELECT * FROM (VALUES (1.0e0), (nan())) t(x)", 2);
        try {
            Table table = catalog.loadTable(SESSION, new SchemaTableName("tpch", tableName));
            DataFile file;
            try (CloseableIterable<FileScanTask> tasks = table.newScan().includeColumnStats().planFiles()) {
                file = getOnlyElement(tasks).file().copy();
            }
            int fieldId = table.schema().findField("x").fieldId();
            Map<Integer, ByteBuffer> bounds = ImmutableMap.of(fieldId, Conversions.toByteBuffer(Types.DoubleType.get(), 1.0));
            // Iceberg bounds exclude NaN. Trino's writer omits bounds instead, so supply spec-compliant metrics.
            DataFile fileWithFiniteBounds = DataFiles.builder(table.spec())
                    .copy(file)
                    .withMetrics(new Metrics(file.recordCount(), file.columnSizes(), file.valueCounts(), file.nullValueCounts(), ImmutableMap.of(fieldId, 1L), bounds, bounds))
                    .build();
            table.newRewrite().rewriteFiles(ImmutableSet.of(file), ImmutableSet.of(fileWithFiniteBounds)).commit();

            for (String predicate : ImmutableList.of("x <> 1.0e0", "NOT (x < 2.0e0)", "x IS DISTINCT FROM 1.0e0")) {
                assertQuery("SELECT count(*) FROM " + tableName + " WHERE " + predicate, "VALUES 1");
            }
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    /**
     * Changing the type of a column creates no snapshot, so until the next one the scan of the current snapshot keeps the
     * older schema, while its tasks have the new one.
     */
    @ParameterizedTest
    @ValueSource(strings = {"PARQUET", "ORC"})
    public void testFileStatisticsDomainAfterColumnTypeChange(String format)
            throws Exception
    {
        assertFileStatisticsDomainAfterColumnTypeChange(format, "integer", BIGINT, 0L, 1L, 3L, 4L);
        assertFileStatisticsDomainAfterColumnTypeChange(format, "real", DOUBLE, 0.0, 1.0, 3.0, 4.0);
        assertFileStatisticsDomainAfterColumnTypeChange(format, "decimal(5,2)", createDecimalType(10, 2), 0L, 100L, 300L, 400L);
        assertFileStatisticsDomainAfterColumnTypeChange(format, "decimal(5,2)", createDecimalType(38, 2), Int128.valueOf(0), Int128.valueOf(100), Int128.valueOf(300), Int128.valueOf(400));
        assertFileStatisticsDomainAfterColumnTypeChange(format, "decimal(28,2)", createDecimalType(38, 2), Int128.valueOf(0), Int128.valueOf(100), Int128.valueOf(300), Int128.valueOf(400));
    }

    private void assertFileStatisticsDomainAfterColumnTypeChange(String format, String initialType, io.trino.spi.type.Type newType, Object belowMinimum, Object minimum, Object maximum, Object aboveMaximum)
            throws Exception
    {
        String tableName = "test_statistics_type_change_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s WITH (format = '%s') AS SELECT CAST(x AS %s) x FROM (VALUES 1, 2, 3) t(x)".formatted(tableName, format, initialType), 3);
        try {
            assertUpdate("ALTER TABLE %s ALTER COLUMN x SET DATA TYPE %s".formatted(tableName, newType));

            SchemaTableName schemaTableName = new SchemaTableName("tpch", tableName);
            Table table = catalog.loadTable(SESSION, schemaTableName);
            IcebergColumnHandle column = IcebergColumnHandle.optional(new ColumnIdentity(table.schema().findField("x").fieldId(), "x", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                    .columnType(newType)
                    .build();
            IcebergTableHandle tableHandle = createTableHandle(schemaTableName, table, TupleDomain.withColumnDomains(ImmutableMap.of(column, Domain.notNull(newType))));

            Domain domain = generateSplit(table, tableHandle).fileStatisticsDomain().getDomains().orElseThrow().get(column);
            assertThat(domain.includesNullableValue(minimum)).isTrue();
            assertThat(domain.includesNullableValue(maximum)).isTrue();
            assertThat(domain.includesNullableValue(aboveMaximum)).isFalse();
            assertThat(domain.includesNullableValue(belowMinimum)).isFalse();
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testNullStatisticsMaps()
    {
        IcebergColumnHandle bigintColumn = IcebergColumnHandle.optional(new ColumnIdentity(1, "name", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                .columnType(BIGINT)
                .build();
        Map<Integer, Type.PrimitiveType> primitiveTypes = ImmutableMap.of(1, Types.LongType.get());
        Map<Integer, ByteBuffer> lowerBound = ImmutableMap.of(1, Conversions.toByteBuffer(Types.LongType.get(), -1000L));
        Map<Integer, ByteBuffer> upperBound = ImmutableMap.of(1, Conversions.toByteBuffer(Types.LongType.get(), 2000L));
        TupleDomain<IcebergColumnHandle> domainLessThanUpperBound = TupleDomain.withColumnDomains(
                ImmutableMap.of(bigintColumn, Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, 2000L)), false)));
        List<IcebergColumnHandle> predicatedColumns = ImmutableList.of(bigintColumn);

        assertThat(createFileStatisticsDomain(primitiveTypes, null, upperBound, ImmutableMap.of(1, 0L), null, predicatedColumns))
                .isEqualTo(domainLessThanUpperBound);
        assertThat(createFileStatisticsDomain(primitiveTypes, ImmutableMap.of(), upperBound, ImmutableMap.of(1, 0L), null, predicatedColumns))
                .isEqualTo(domainLessThanUpperBound);

        TupleDomain<IcebergColumnHandle> domainGreaterThanLessBound = TupleDomain.withColumnDomains(
                ImmutableMap.of(bigintColumn, Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, -1000L)), false)));
        assertThat(createFileStatisticsDomain(primitiveTypes, lowerBound, null, ImmutableMap.of(1, 0L), null, predicatedColumns))
                .isEqualTo(domainGreaterThanLessBound);
        assertThat(createFileStatisticsDomain(primitiveTypes, lowerBound, ImmutableMap.of(), ImmutableMap.of(1, 0L), null, predicatedColumns))
                .isEqualTo(domainGreaterThanLessBound);

        assertThat(createFileStatisticsDomain(primitiveTypes, ImmutableMap.of(), ImmutableMap.of(), null, null, predicatedColumns))
                .isEqualTo(TupleDomain.all());
        assertThat(createFileStatisticsDomain(primitiveTypes, ImmutableMap.of(), ImmutableMap.of(), ImmutableMap.of(), null, predicatedColumns))
                .isEqualTo(TupleDomain.all());
        assertThat(createFileStatisticsDomain(primitiveTypes, ImmutableMap.of(), ImmutableMap.of(), ImmutableMap.of(1, 1L), null, predicatedColumns))
                .isEqualTo(TupleDomain.all());

        assertThat(createFileStatisticsDomain(primitiveTypes, ImmutableMap.of(), ImmutableMap.of(), ImmutableMap.of(1, 0L), null, predicatedColumns))
                .isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(bigintColumn, Domain.notNull(BIGINT))));
    }

    @Test
    public void testRowGroupMerging()
            throws Exception
    {
        SmallRowGroupNationTable nationTable = createSmallRowGroupNationTable("test_row_group_merging");
        try {
            IcebergTableHandle tableHandle = createTableHandle(nationTable.schemaTableName(), nationTable.table(), TupleDomain.all(), ImmutableSet.of(nationTable.nationKey()));

            ConnectorSession sessionWithSmallSplitSize = getSessionWithSplitSize("1B");
            List<IcebergSplit> splitsWithoutMerging = generateSplits(sessionWithSmallSplitSize, nationTable.table(), tableHandle, ImmutableSet.of(), DynamicFilterSnapshot.EMPTY);
            assertThat(splitsWithoutMerging.size()).isGreaterThan(1);

            ConnectorSession sessionWithLargeSplitSize = getSessionWithSplitSize("100MB");
            List<IcebergSplit> splitsWithMerging = generateSplits(sessionWithLargeSplitSize, nationTable.table(), tableHandle, ImmutableSet.of(), DynamicFilterSnapshot.EMPTY);
            assertThat(splitsWithMerging).hasSize(1);
            assertThat(splitsWithMerging.getFirst().length())
                    .isEqualTo(splitsWithoutMerging.stream().mapToLong(IcebergSplit::length).sum());
        }
        finally {
            assertUpdate("DROP TABLE test_row_group_merging");
        }
    }

    @Test
    public void testLimitAvoidsSplittingParquetFile()
            throws Exception
    {
        SmallRowGroupNationTable nationTable = createSmallRowGroupNationTable("test_limit_avoids_splitting");
        try {
            // Choose a split size small enough to split the file into multiple row-group splits,
            // yet larger than the estimated bytes for a small LIMIT
            ConnectorSession smallSplitSession = getSessionWithSplitSize("500B");

            IcebergTableHandle unlimitedHandle = createTableHandle(
                    nationTable.schemaTableName(),
                    nationTable.table(),
                    TupleDomain.all(),
                    ImmutableSet.of(nationTable.nationKey()),
                    OptionalLong.empty());
            List<IcebergSplit> unlimitedSplits = generateSplits(smallSplitSession, nationTable.table(), unlimitedHandle, ImmutableSet.of(), DynamicFilterSnapshot.EMPTY);
            assertThat(unlimitedSplits.size()).isGreaterThan(1);

            // Small limit fits within one target split size -> emitted as a single unsplit file for Parquet row-group/page pruning
            IcebergTableHandle smallLimitHandle = createTableHandle(
                    nationTable.schemaTableName(),
                    nationTable.table(),
                    TupleDomain.all(),
                    ImmutableSet.of(nationTable.nationKey()),
                    OptionalLong.of(1));
            List<IcebergSplit> smallLimitSplits = generateSplits(smallSplitSession, nationTable.table(), smallLimitHandle, ImmutableSet.of(), DynamicFilterSnapshot.EMPTY);
            assertThat(smallLimitSplits).hasSize(1);
            assertThat(smallLimitSplits.getFirst().start()).isZero();
            assertThat(smallLimitSplits.getFirst().length()).isEqualTo(smallLimitSplits.getFirst().fileSize());

            // Large limit exceeding target split size -> still splits for parallel execution
            IcebergTableHandle largeLimitHandle = createTableHandle(
                    nationTable.schemaTableName(),
                    nationTable.table(),
                    TupleDomain.all(),
                    ImmutableSet.of(nationTable.nationKey()),
                    OptionalLong.of(24));
            List<IcebergSplit> largeLimitSplits = generateSplits(smallSplitSession, nationTable.table(), largeLimitHandle, ImmutableSet.of(), DynamicFilterSnapshot.EMPTY);
            assertThat(largeLimitSplits.size()).isGreaterThan(1);

            // Non-trivial dynamic filter with small limit -> still splits
            DynamicFilterSnapshot dynamicFilter = new DynamicFilterSnapshot(
                    TupleDomain.withColumnDomains(ImmutableMap.of(nationTable.nationKey(), Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(BIGINT, 0L)), false))),
                    true);
            List<IcebergSplit> dynamicFilterSplits = generateSplits(smallSplitSession, nationTable.table(), smallLimitHandle, ImmutableSet.of(nationTable.nationKey()), dynamicFilter);
            assertThat(dynamicFilterSplits.size()).isGreaterThan(1);

            // Multi-file table (2 files x 25 rows) with limit 26: remaining rows on file 2 is 1,
            // but each split's reader receives full limit 26, so file 2 must still be split rather than kept whole
            SmallRowGroupNationTable twoFileNationTable = createSmallRowGroupNationTable("test_limit_avoids_splitting_multi_file", 2);
            try {
                IcebergTableHandle multiFileLimitHandle = createTableHandle(
                        twoFileNationTable.schemaTableName(),
                        twoFileNationTable.table(),
                        TupleDomain.all(),
                        ImmutableSet.of(twoFileNationTable.nationKey()),
                        OptionalLong.of(26));
                List<IcebergSplit> multiFileSplits = generateSplits(smallSplitSession, twoFileNationTable.table(), multiFileLimitHandle, ImmutableSet.of(), DynamicFilterSnapshot.EMPTY);
                assertThat(multiFileSplits.size()).isEqualTo(unlimitedSplits.size() * 2);
            }
            finally {
                assertUpdate("DROP TABLE test_limit_avoids_splitting_multi_file");
            }
        }
        finally {
            assertUpdate("DROP TABLE test_limit_avoids_splitting");
        }
    }

    private record SmallRowGroupNationTable(SchemaTableName schemaTableName, Table table, IcebergColumnHandle nationKey) {}

    private SmallRowGroupNationTable createSmallRowGroupNationTable(String tableName)
    {
        return createSmallRowGroupNationTable(tableName, 1);
    }

    private SmallRowGroupNationTable createSmallRowGroupNationTable(String tableName, int fileCount)
    {
        assertUpdate(
                withSmallRowGroups(getSession()),
                "CREATE TABLE " + tableName + " WITH (format = 'PARQUET', parquet_writer_row_group_size = '1kB') AS SELECT * FROM tpch.tiny.nation",
                25);
        for (int i = 1; i < fileCount; i++) {
            assertUpdate(withSmallRowGroups(getSession()), "INSERT INTO " + tableName + " SELECT * FROM tpch.tiny.nation", 25);
        }
        SchemaTableName schemaTableName = new SchemaTableName("tpch", tableName);
        Table table = catalog.loadTable(SESSION, schemaTableName);
        IcebergColumnHandle nationKey = IcebergColumnHandle.optional(
                        new ColumnIdentity(1, "nationkey", ColumnIdentity.TypeCategory.PRIMITIVE, ImmutableList.of()))
                .columnType(BIGINT)
                .build();
        return new SmallRowGroupNationTable(schemaTableName, table, nationKey);
    }

    private static TestingConnectorSession getSessionWithSplitSize(String splitSize)
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(new IcebergSessionProperties(
                        new IcebergConfig(),
                        new IcebergEncryptionConfig(),
                        new OrcReaderConfig(),
                        new OrcWriterConfig(),
                        new ParquetReaderConfig(),
                        new ParquetWriterConfig())
                        .getSessionProperties())
                .setPropertyValues(ImmutableMap.of(IcebergSessionProperties.SPLIT_SIZE, splitSize))
                .build();
    }

    @Test
    public void testSplitWeight()
            throws Exception
    {
        SchemaTableName schemaTableName = new SchemaTableName("tpch", "nation");
        Table nationTable = catalog.loadTable(SESSION, schemaTableName);
        // Decrease target split size so that changes in split weight are significant enough to be detected
        nationTable.updateProperties()
                .set(TableProperties.SPLIT_SIZE, "10000")
                .commit();
        IcebergTableHandle tableHandle = createTableHandle(schemaTableName, nationTable, TupleDomain.all());

        IcebergSplit split = generateSplit(nationTable, tableHandle);
        SplitWeight weightWithoutDelete = split.getSplitWeight();

        String dataFilePath = (String) computeActual("SELECT file_path FROM \"" + schemaTableName.getTableName() + "$files\" LIMIT 1").getOnlyValue();

        // Write position delete file
        FileIO fileIo = FILE_IO_FACTORY.create(fileSystemFactory.create(SESSION));
        EncryptedOutputFile encryptedFile = encryptedOutput(fileIo.newOutputFile("local:///delete_file_" + UUID.randomUUID()), EncryptionKeyMetadata.EMPTY);
        FileWriterBuilder<PositionDeleteWriter<Object>, ?> writerBuilder = positionDeleteWriteBuilder(FileFormat.PARQUET, encryptedFile);
        PositionDeleteWriter<Object> writer = writerBuilder.spec(PartitionSpec.unpartitioned()).build();
        PositionDelete<Object> record = PositionDelete.create().set(dataFilePath, 0L);

        try (Closeable ignored = writer) {
            writer.write(record);
        }
        nationTable.newRowDelta().addDeletes(writer.toDeleteFile()).commit();

        split = generateSplit(nationTable, tableHandle);
        SplitWeight splitWeightWithPositionDelete = split.getSplitWeight();
        assertThat(splitWeightWithPositionDelete.getRawValue()).isGreaterThan(weightWithoutDelete.getRawValue());

        // Write equality delete file
        writeEqualityDeleteForTable(
                nationTable,
                fileSystemFactory,
                Optional.of(nationTable.spec()),
                Optional.of(new PartitionData(new Long[] {1L})),
                ImmutableMap.of("regionkey", 1L),
                Optional.empty());

        split = generateSplit(nationTable, tableHandle);
        assertThat(split.getSplitWeight().getRawValue()).isGreaterThan(splitWeightWithPositionDelete.getRawValue());
    }

    @Test
    public void testSplitWeightUsesSessionSplitSize()
            throws Exception
    {
        SchemaTableName schemaTableName = new SchemaTableName("tpch", "nation");
        Table nationTable = catalog.loadTable(SESSION, schemaTableName);
        IcebergTableHandle tableHandle = createTableHandle(schemaTableName, nationTable, TupleDomain.all());

        ConnectorSession sessionWithSplitSize = TestingConnectorSession.builder()
                .setPropertyMetadata(new IcebergSessionProperties(
                        new IcebergConfig(),
                        new IcebergEncryptionConfig(),
                        new OrcReaderConfig(),
                        new OrcWriterConfig(),
                        new ParquetReaderConfig(),
                        new ParquetWriterConfig())
                        .getSessionProperties())
                .setPropertyValues(ImmutableMap.of(IcebergSessionProperties.SPLIT_SIZE, "512B"))
                .build();

        IcebergSplit splitWithDefaultSize = generateSplit(nationTable, tableHandle);
        IcebergSplit splitWithOverriddenSize = generateSplit(sessionWithSplitSize, nationTable, tableHandle, ImmutableSet.of(), DynamicFilterSnapshot.EMPTY);

        assertThat(splitWithOverriddenSize.getSplitWeight().getRawValue())
                .isGreaterThan(splitWithDefaultSize.getSplitWeight().getRawValue());
    }

    @Test
    public void testParquetFileDecryptionData()
    {
        byte[] expectedKey = new byte[] {1, 2, 3};
        byte[] expectedAadPrefix = new byte[] {4, 5, 6};
        ByteBuffer keyMetadata = ByteBuffer.wrap(new byte[] {7, 8, 9});

        FileIO fileIo = new FileIO()
        {
            @Override
            public InputFile newInputFile(String path)
            {
                return new TestingInputFile(path);
            }

            @Override
            public InputFile newInputFile(String path, long length)
            {
                return new TestingInputFile(path);
            }

            @Override
            public OutputFile newOutputFile(String path)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteFile(String path)
            {
                throw new UnsupportedOperationException();
            }
        };

        EncryptionManager encryptionManager = new EncryptionManager()
        {
            @Override
            public InputFile decrypt(EncryptedInputFile encrypted)
            {
                return new NativeEncryptionInputFile()
                {
                    @Override
                    public InputFile encryptedInputFile()
                    {
                        return encrypted.encryptedInputFile();
                    }

                    @Override
                    public NativeEncryptionKeyMetadata keyMetadata()
                    {
                        return new NativeEncryptionKeyMetadata()
                        {
                            @Override
                            public ByteBuffer encryptionKey()
                            {
                                return ByteBuffer.wrap(expectedKey);
                            }

                            @Override
                            public ByteBuffer aadPrefix()
                            {
                                return ByteBuffer.wrap(expectedAadPrefix);
                            }

                            @Override
                            public ByteBuffer buffer()
                            {
                                return keyMetadata;
                            }

                            @Override
                            public EncryptionKeyMetadata copy()
                            {
                                return this;
                            }
                        };
                    }

                    @Override
                    public long getLength()
                    {
                        return encrypted.encryptedInputFile().getLength();
                    }

                    @Override
                    public SeekableInputStream newStream()
                    {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public String location()
                    {
                        return encrypted.encryptedInputFile().location();
                    }

                    @Override
                    public boolean exists()
                    {
                        return encrypted.encryptedInputFile().exists();
                    }
                };
            }

            @Override
            public EncryptedOutputFile encrypt(OutputFile rawOutput)
            {
                throw new UnsupportedOperationException();
            }
        };

        assertThatThrownBy(() -> parquetFileDecryptionData(
                FileFormat.ORC,
                "memory:///test.orc",
                10,
                keyMetadata,
                fileIo,
                encryptionManager))
                .hasMessageContaining("Reading encrypted non-Parquet file is not supported");

        // Key metadata that does not resolve to a natively encrypted file must not be read as plaintext
        assertThatThrownBy(() -> parquetFileDecryptionData(
                FileFormat.PARQUET,
                "memory:///test.parquet",
                10,
                keyMetadata,
                fileIo,
                NON_NATIVE_ENCRYPTION_MANAGER))
                .hasMessageContaining("Reading file with non-native encryption is not supported");

        assertThat(parquetFileDecryptionData(
                FileFormat.PARQUET,
                "memory:///test.parquet",
                10,
                null,
                fileIo,
                encryptionManager)).isEmpty();

        Optional<ParquetFileDecryptionData> decryptionData = parquetFileDecryptionData(
                FileFormat.PARQUET,
                "memory:///test.parquet",
                10,
                keyMetadata,
                fileIo,
                encryptionManager);

        assertThat(decryptionData).isPresent();
        assertThat(decryptionData.orElseThrow().fileEncryptionKey()).containsExactly(expectedKey);
        assertThat(decryptionData.orElseThrow().fileAadPrefix()).containsExactly(expectedAadPrefix);
    }

    @Test
    public void testDeleteFileDecryptionData()
    {
        FileIO fileIo = FILE_IO_FACTORY.create(fileSystemFactory.create(SESSION));
        String location = "local:///delete-file-" + UUID.randomUUID() + ".puffin";
        EncryptionManager encryptionManager = EncryptionTestHelpers.createEncryptionManager();
        NativeEncryptionKeyMetadata keyMetadata = ((NativeEncryptionOutputFile) encryptionManager.encrypt(fileIo.newOutputFile(location))).keyMetadata();
        byte[] key = ByteBuffers.toByteArray(keyMetadata.encryptionKey());
        byte[] aadPrefix = ByteBuffers.toByteArray(keyMetadata.aadPrefix());

        assertThat(deleteFileDecryptionData(FileFormat.PUFFIN, location, 10, keyMetadata.copyWithLength(10).buffer(), fileIo, encryptionManager))
                .hasValue(new DeletionVectorDecryptionData(key, aadPrefix, 10));
        assertThatThrownBy(() -> deleteFileDecryptionData(FileFormat.PUFFIN, location, 10, keyMetadata.copyWithLength(123).buffer(), fileIo, encryptionManager))
                .hasMessageContaining("Encrypted file length in key metadata (123) does not match file size (10)");
        assertThatThrownBy(() -> deleteFileDecryptionData(FileFormat.PUFFIN, location, 10, keyMetadata.buffer(), fileIo, encryptionManager))
                .hasMessageContaining("Encrypted file length in key metadata (null) does not match file size (10)");

        // Key metadata that does not resolve to a natively encrypted file must not be read as plaintext
        assertThatThrownBy(() -> deleteFileDecryptionData(FileFormat.PUFFIN, location, 10, keyMetadata.copyWithLength(10).buffer(), fileIo, NON_NATIVE_ENCRYPTION_MANAGER))
                .hasMessageContaining("Reading file with non-native encryption is not supported");
        assertThatThrownBy(() -> deleteFileDecryptionData(FileFormat.PARQUET, location, 10, keyMetadata.buffer(), fileIo, NON_NATIVE_ENCRYPTION_MANAGER))
                .hasMessageContaining("Reading file with non-native encryption is not supported");

        // Parquet delete files are decrypted with the key and AAD prefix alone
        assertThat(deleteFileDecryptionData(FileFormat.PARQUET, location, 10, keyMetadata.buffer(), fileIo, encryptionManager))
                .hasValue(new ParquetFileDecryptionData(key, aadPrefix));
    }

    @Test
    public void testParquetFileDecryptionDataWithStandardKeyMetadataManager()
    {
        try (TestTable testTable = new TestTable(getQueryRunner()::execute, "test_standard_key_metadata_manager", "(id bigint)")) {
            FileIO fileIo = FILE_IO_FACTORY.create(fileSystemFactory.create(SESSION));
            String location = "local:///standard-key-metadata-manager-" + UUID.randomUUID() + ".parquet";
            SchemaTableName tableName = new SchemaTableName("tpch", testTable.getName());
            Table icebergTable = catalog.loadTable(SESSION, tableName);
            icebergTable.updateProperties().set(ENCRYPTION_TABLE_KEY, "test-key-id").commit();
            ((TrinoHiveCatalog) catalog).invalidateTableCache(tableName);
            try {
                EncryptionManager standardEncryptionManager = EncryptionTestHelpers.createEncryptionManager();
                NativeEncryptionOutputFile encryptedOutputFile = (NativeEncryptionOutputFile) standardEncryptionManager.encrypt(fileIo.newOutputFile(location));
                byte[] expectedKey = ByteBuffers.toByteArray(encryptedOutputFile.keyMetadata().encryptionKey());
                byte[] expectedAadPrefix = ByteBuffers.toByteArray(encryptedOutputFile.keyMetadata().aadPrefix());
                EncryptionManager tableEncryptionManager = catalog.loadTable(SESSION, tableName).encryption();

                Optional<ParquetFileDecryptionData> decryptionData = parquetFileDecryptionData(
                        FileFormat.PARQUET,
                        location,
                        10,
                        encryptedOutputFile.keyMetadata().buffer(),
                        fileIo,
                        tableEncryptionManager);

                assertThat(decryptionData).isPresent();
                assertThat(decryptionData.orElseThrow().fileEncryptionKey()).containsExactly(expectedKey);
                assertThat(decryptionData.orElseThrow().fileAadPrefix()).containsExactly(expectedAadPrefix);
            }
            finally {
                icebergTable.updateProperties().remove(ENCRYPTION_TABLE_KEY).commit();
                ((TrinoHiveCatalog) catalog).invalidateTableCache(tableName);
            }
        }
    }

    private static class TestingInputFile
            implements InputFile
    {
        private final String path;

        private TestingInputFile(String path)
        {
            this.path = path;
        }

        @Override
        public long getLength()
        {
            return 0;
        }

        @Override
        public SeekableInputStream newStream()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public String location()
        {
            return path;
        }

        @Override
        public boolean exists()
        {
            return true;
        }
    }

    private IcebergSplit generateSplit(Table nationTable, IcebergTableHandle tableHandle)
            throws Exception
    {
        return generateSplit(SESSION, nationTable, tableHandle, ImmutableSet.of(), DynamicFilterSnapshot.EMPTY);
    }

    private IcebergSplit generateSplit(ConnectorSession session, Table nationTable, IcebergTableHandle tableHandle, Set<ColumnHandle> dynamicFilterColumns, DynamicFilterSnapshot dynamicFilterSnapshot)
            throws Exception
    {
        List<IcebergSplit> splits = generateSplits(session, nationTable, tableHandle, dynamicFilterColumns, dynamicFilterSnapshot);
        assertThat(splits).hasSize(1);
        return splits.getFirst();
    }

    private List<IcebergSplit> generateSplits(ConnectorSession session, Table nationTable, IcebergTableHandle tableHandle, Set<ColumnHandle> dynamicFilterColumns, DynamicFilterSnapshot dynamicFilterSnapshot)
            throws Exception
    {
        return generateSplits(session, nationTable, tableHandle, dynamicFilterColumns, dynamicFilterSnapshot, new InMemoryMetricsReporter());
    }

    private List<IcebergSplit> generateSplits(ConnectorSession session, Table nationTable, IcebergTableHandle tableHandle, Set<ColumnHandle> dynamicFilterColumns, DynamicFilterSnapshot dynamicFilterSnapshot, InMemoryMetricsReporter metricsReporter)
            throws Exception
    {
        try (IcebergSplitSource splitSource = new IcebergSplitSource(
                new DefaultIcebergFileSystemFactory(fileSystemFactory),
                session,
                tableHandle,
                nationTable,
                nationTable.newScan().useSnapshot(nationTable.currentSnapshot().snapshotId()).metricsReporter(metricsReporter),
                Optional.empty(),
                alwaysTrue(),
                TESTING_TYPE_MANAGER,
                false,
                0,
                new NoopSplitAffinityProvider(),
                metricsReporter,
                newDirectExecutorService(),
                dynamicFilterColumns,
                ConnectorExpressionEvaluator.NO_OP)) {
            ImmutableList.Builder<IcebergSplit> builder = ImmutableList.builder();
            while (!splitSource.isFinished()) {
                splitSource.getNextBatch(100, dynamicFilterSnapshot).get()
                        .stream()
                        .map(IcebergSplit.class::cast)
                        .forEach(builder::add);
            }
            assertThat(splitSource.isFinished()).isTrue();
            return builder.build();
        }
    }

    private static IcebergTableHandle createTableHandle(SchemaTableName schemaTableName, Table table, TupleDomain<IcebergColumnHandle> unenforcedPredicate)
    {
        return createTableHandle(schemaTableName, table, unenforcedPredicate, ImmutableSet.of());
    }

    private static IcebergTableHandle createTableHandle(
            SchemaTableName schemaTableName,
            Table nationTable,
            TupleDomain<IcebergColumnHandle> unenforcedPredicate,
            Set<IcebergColumnHandle> projectedColumns)
    {
        return createTableHandle(schemaTableName, nationTable, unenforcedPredicate, projectedColumns, OptionalLong.empty());
    }

    private static IcebergTableHandle createTableHandle(
            SchemaTableName schemaTableName,
            Table nationTable,
            TupleDomain<IcebergColumnHandle> unenforcedPredicate,
            Set<IcebergColumnHandle> projectedColumns,
            OptionalLong limit)
    {
        return new IcebergTableHandle(
                schemaTableName.getSchemaName(),
                schemaTableName.getTableName(),
                TableType.DATA,
                OptionalLong.empty(),
                SchemaParser.toJson(nationTable.schema()),
                nationTable.spec() == null ? OptionalInt.empty() : OptionalInt.of(nationTable.spec().specId()),
                transformValues(nationTable.specs(), PartitionSpecParser::toJson),
                Optional.empty(),
                1,
                unenforcedPredicate,
                TupleDomain.all(),
                ImmutableSet.of(),
                limit,
                projectedColumns,
                Optional.empty(),
                nationTable.location(),
                nationTable.properties(),
                Optional.empty(),
                false,
                Optional.empty(),
                ImmutableSet.of(),
                Optional.of(false));
    }
}
