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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Key;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.v2.DriverControl;
import io.trino.execution.v2.ExecutionContext;
import io.trino.execution.v2.V2DriverHarness;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.SlabRunReader;
import io.trino.execution.v2.spill.SlabRunWriter;
import io.trino.execution.v2.spill.SortedRunMerger;
import io.trino.execution.v2.spill.SpillRunDescriptor;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.operator.SimplePageWithPositionComparator;
import io.trino.operator.TaskContext;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.util.AutoCloseableCloser;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spill.filesystem.FileSystemSpillPlugin;
import io.trino.spiller.LocalSpillManager;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.containers.Minio;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;

import static com.google.common.io.MoreFiles.listFiles;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.execution.v2.spill.SpillStorage.AttachMode.EXCLUSIVE;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.containers.Minio.MINIO_REGION;
import static io.trino.testing.containers.Minio.MINIO_ROOT_PASSWORD;
import static io.trino.testing.containers.Minio.MINIO_ROOT_USER;
import static java.util.UUID.randomUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

// Servers that spill to object storage. Most tests write runs themselves, without the operators that spill.
@TestInstance(PER_CLASS)
final class TestTieredSpillMinio
{
    private static final List<Type> LONGS = ImmutableList.of(BIGINT);
    // The types that SlabRunWriter writes
    private static final List<Type> SLABS = ImmutableList.of(INTEGER, VARBINARY);
    private static final long LOCAL_SPILL_BYTES = DataSize.of(8, MEGABYTE).toBytes();
    private static final int PAGE_ROWS = 4096;
    private static final long BUFFER_BYTES = DataSize.of(256, KILOBYTE).toBytes();

    private final String bucket = "spill-bucket-" + randomUUID();
    private final AutoCloseableCloser closer = AutoCloseableCloser.create();

    private Minio minio;
    private S3Client client;

    @BeforeAll
    void setup()
    {
        minio = closer.register(Minio.builder().build());
        minio.start();
        minio.createBucket(bucket);
        client = closer.register(minio.createS3Client());
    }

    @AfterAll
    void tearDown()
            throws Exception
    {
        closer.close();
    }

    @Test
    void testSortedRunsMoveToObjectStorage(@TempDir Path spillPath)
            throws Exception
    {
        try (TestingTrinoServer server = createServer("sorted", ImmutableMap.of(
                "spiller-max-used-space-threshold", "1.0",
                "spiller-spill-path", spillPath.toString(),
                "max-spill-per-node", LOCAL_SPILL_BYTES + "B",
                "spill.tier.min-residency", "0s",
                "spill.tier.min-remote-object-size", "1MB"));
                V2DriverHarness harness = V2DriverHarness.create()) {
            SpillStorage storage = storage(server);
            SpillSpaceTracker localSpill = localSpill(server);
            ExecutionContext context = context(task(harness, server));

            // Twice as much data as the local disk takes
            int runCount = 8;
            int runRows = 64 * PAGE_ROWS;
            List<SpillRunHandle> runs = new ArrayList<>();
            for (int run = 0; run < runCount; run++) {
                // Together the runs hold consecutive keys
                runs.add(writeRun(storage, run, runCount, runRows, context));
                if (run == 0) {
                    assertThat(objects("sorted")).isEmpty();
                    assertThat(listFiles(spillPath)).hasSize(1);
                }
            }
            assertThat(runs.stream().mapToLong(SpillRunHandle::diskBytes).sum()).isGreaterThan(2 * LOCAL_SPILL_BYTES);
            // At 80% of its budget, the disk manager moves runs off local disk
            assertEventually(() -> assertThat(localSpill.getCurrentBytes()).isLessThan(LOCAL_SPILL_BYTES * 8 / 10));
            assertThat(objects("sorted")).isNotEmpty();
            assertThat(runs).anyMatch(storage::isRemote);

            try (SortedRunMerger merger = new SortedRunMerger(
                    storage,
                    runs,
                    LONGS,
                    new SimplePageWithPositionComparator(LONGS, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST), new TypeOperators()),
                    4,
                    new SpillRunMetrics(),
                    context)) {
                while (merger.runCount() > 4) {
                    merger.mergeIntermediatePass(4, DataSize.of(64, MEGABYTE).toBytes());
                }
                merger.startFinalMerge(Optional.empty(), SortedRunMerger.finalMergeBytes(storage, 4, false));
                long expected = 0;
                for (Page page = merger.nextPage(); page != null; page = merger.nextPage()) {
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        long key = BIGINT.getLong(page.getBlock(0), position);
                        if (key != expected) {
                            assertThat(key).isEqualTo(expected);
                        }
                        expected++;
                    }
                }
                assertThat(expected).isEqualTo((long) runCount * runRows);
            }

            // The merge deletes the runs it has read
            assertEventually(() -> {
                assertThat(objects("sorted")).isEmpty();
                assertThat(listFiles(spillPath)).isEmpty();
                assertThat(localSpill.getCurrentBytes()).isZero();
            });
        }
    }

    @Test
    void testPublishedRunMovesToAnotherServer()
            throws Exception
    {
        // These servers have no local disk for spill
        try (TestingTrinoServer writingServer = createServer("published", ImmutableMap.of());
                TestingTrinoServer readingServer = createServer("published", ImmutableMap.of());
                V2DriverHarness harness = V2DriverHarness.create()) {
            // Enough for several parts of a multipart upload
            byte[] slab = new byte[512 * 1024];
            new Random(42).nextBytes(slab);
            int slabCount = 80;

            SpillStorage writingStorage = storage(writingServer);
            TaskContext writingTask = task(harness, writingServer);
            ExecutionContext writingContext = context(writingTask);
            SpillRunHandle run;
            try (SlabRunWriter writer = SlabRunWriter.create(writingStorage, BUFFER_BYTES, writingContext)) {
                writer.writeHeader(slabCount);
                for (int i = 0; i < slabCount; i++) {
                    slab[0] = (byte) i;
                    writer.appendSlab(slab, slab.length);
                }
                run = writer.seal();
            }
            SpillRunDescriptor descriptor = writingStorage.publishRun(run, writingContext);
            writingStorage.deleteTaskRuns(writingTask.getTaskId());

            SpillStorage readingStorage = storage(readingServer);
            TaskContext readingTask = task(harness, readingServer);
            SpillRunHandle attached = readingStorage.attachRun(descriptor, SLABS, readingTask.getTaskId(), EXCLUSIVE);
            try (SlabRunReader reader = SlabRunReader.open(readingStorage, attached, BUFFER_BYTES, context(readingTask))) {
                assertThat(reader.readHeader(1)).containsExactly(slabCount);
                for (int i = 0; i < slabCount; i++) {
                    slab[0] = (byte) i;
                    assertThat(Arrays.equals(reader.readSlab(), slab)).describedAs("slab %s is unchanged", i).isTrue();
                }
                assertThat(reader.readSlab()).isNull();
            }
            assertThat(objects("published")).hasSize(1);

            readingStorage.deleteTaskRuns(readingTask.getTaskId());
            assertEventually(() -> assertThat(objects("published")).isEmpty());
        }
    }

    @Test
    void testQuerySpillsWithoutLocalDisk()
            throws Exception
    {
        // The groups take about 30 MB on each node
        String sql = "SELECT count(*), sum(c), checksum(text) FROM (SELECT orderkey, linenumber, rpad(comment, 1000, 'x') text, count(*) c FROM lineitem GROUP BY 1, 2, 3)";
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                .setSystemProperty(TASK_CONCURRENCY, "2")
                .build();
        try (DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(1)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addExtraProperty("spill.tier.enabled", "true")
                .build()) {
            queryRunner.getServers().forEach(server -> loadObjectStore(server, "query"));
            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch");

            MaterializedResultWithPlan spilled = queryRunner.executeWithPlan(
                    Session.builder(session)
                            .setSystemProperty(SPILL_ENABLED, "true")
                            .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "20MB")
                            .build(),
                    sql);
            assertThat(spillRuns(queryRunner, spilled)).isPositive();
            assertEventually(() -> assertThat(objects("query")).isEmpty());

            MaterializedResultWithPlan inMemory = queryRunner.executeWithPlan(session, sql);
            assertThat(spillRuns(queryRunner, inMemory)).isZero();
            assertThat(spilled.result().getMaterializedRows()).isEqualTo(inMemory.result().getMaterializedRows());
        }
    }

    private static long spillRuns(DistributedQueryRunner queryRunner, MaterializedResultWithPlan result)
    {
        return queryRunner.getCoordinator().getFullQueryInfo(result.queryId()).getQueryStats().getOperatorSummaries().stream()
                .map(operator -> operator.getMetrics().getMetrics().get("Spill runs written"))
                .filter(LongCount.class::isInstance)
                .mapToLong(count -> ((LongCount) count).getTotal())
                .sum();
    }

    private TestingTrinoServer createServer(String directory, Map<String, String> properties)
    {
        TestingTrinoServer server = TestingTrinoServer.builder()
                .setProperties(ImmutableMap.<String, String>builder()
                        .putAll(properties)
                        .put("experimental.v2-execution-enabled", "true")
                        .put("spill.tier.enabled", "true")
                        .buildOrThrow())
                .build();
        loadObjectStore(server, directory);
        return server;
    }

    private void loadObjectStore(TestingTrinoServer server, String directory)
    {
        server.installPlugin(new FileSystemSpillPlugin());
        server.loadSpillObjectStore("filesystem", ImmutableMap.<String, String>builder()
                .put("fs.s3.enabled", "true")
                .put("fs.location", "s3://%s/%s/".formatted(bucket, directory))
                .put("s3.endpoint", minio.getMinioAddress())
                .put("s3.region", MINIO_REGION)
                .put("s3.path-style-access", "true")
                .put("s3.aws-access-key", MINIO_ROOT_USER)
                .put("s3.aws-secret-key", MINIO_ROOT_PASSWORD)
                .buildOrThrow());
    }

    private static SpillStorage storage(TestingTrinoServer server)
    {
        return server.getInstance(new Key<Optional<SpillStorage>>() {}).orElseThrow();
    }

    private static SpillSpaceTracker localSpill(TestingTrinoServer server)
    {
        return server.getInstance(Key.get(LocalSpillManager.class)).getSpillSpaceTracker();
    }

    private static TaskContext task(V2DriverHarness harness, TestingTrinoServer server)
    {
        return harness.budgetedTask(DataSize.of(256, MEGABYTE), DataSize.of(256, MEGABYTE), MaintenanceHeadroom.NONE, localSpill(server));
    }

    private static ExecutionContext context(TaskContext task)
    {
        return V2DriverHarness.executionContext(task.addPipelineContext(0, true, true, false).addDriverContext(), new BlockingControl());
    }

    private static SpillRunHandle writeRun(SpillStorage storage, long firstKey, long keyStep, int rows, ExecutionContext context)
    {
        try (SpillRunWriter writer = storage.createRun(LONGS, BUFFER_BYTES, context)) {
            for (int start = 0; start < rows; start += PAGE_ROWS) {
                long[] keys = new long[PAGE_ROWS];
                for (int i = 0; i < PAGE_ROWS; i++) {
                    keys[i] = firstKey + (start + i) * keyStep;
                }
                writer.append(new Page(new LongArrayBlock(PAGE_ROWS, Optional.empty(), keys)));
            }
            return writer.seal();
        }
    }

    private List<String> objects(String directory)
    {
        return client.listObjectsV2(request -> request.bucket(bucket).prefix(directory + "/")).contents().stream()
                .map(S3Object::key)
                .toList();
    }

    // Blocks the thread that plays the driver.
    private static final class BlockingControl
            implements DriverControl
    {
        @Override
        public void checkpoint() {}

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            getFutureValue(future);
        }

        @Override
        public void observe(ListenableFuture<?> future) {}
    }
}
