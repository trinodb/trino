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
package io.trino.filesystem.s3;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.s3.S3Context.S3SseContext;
import io.trino.filesystem.s3.S3FileSystemConfig.ObjectCannedAcl;
import io.trino.filesystem.s3.S3FileSystemConfig.S3ChecksumAlgorithm;
import io.trino.filesystem.s3.S3FileSystemConfig.S3SseType;
import io.trino.filesystem.s3.S3FileSystemConfig.StorageClassType;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestS3OutputStream
{
    private static final int PART_SIZE = toIntExact(DataSize.of(5, MEGABYTE).toBytes());
    private static final S3Location LOCATION = new S3Location(Location.of("s3://bucket/path/file.parquet"));
    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-s3-output-%s"));

    @AfterAll
    void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    void testSmallAndExactPartSizePutObject()
            throws Exception
    {
        for (int size : new int[] {0, 123, PART_SIZE}) {
            FakeS3Client client = new FakeS3Client(true);
            AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
            byte[] data = sequentialBytes(size);
            try (S3OutputStream outputStream = newStream(memory, client, 2)) {
                outputStream.write(data);
            }
            assertThat(memory.getBytes()).isZero();
            assertThat(client.putObjectCount.get()).isEqualTo(1);
            assertThat(client.createCount.get()).isZero();
            assertThat(client.putObjectData.get()).isEqualTo(data);
        }
    }

    @Test
    void testConcurrencyBoundAndOutOfOrderPartSorting()
            throws Exception
    {
        CountDownLatch firstTwoStarted = new CountDownLatch(2);
        CountDownLatch part3Started = new CountDownLatch(1);
        CountDownLatch releasePart1 = new CountDownLatch(1);
        CountDownLatch releasePart2 = new CountDownLatch(1);

        FakeS3Client client = new FakeS3Client(true);
        client.onUploadPart = request -> {
            switch (request.partNumber()) {
                case 1 -> {
                    firstTwoStarted.countDown();
                    assertThat(awaitUninterruptibly(releasePart1, 5, SECONDS)).isTrue();
                }
                case 2 -> {
                    firstTwoStarted.countDown();
                    assertThat(awaitUninterruptibly(releasePart2, 5, SECONDS)).isTrue();
                }
                case 3 -> part3Started.countDown();
                default -> {}
            }
            return UploadPartResponse.builder().eTag("etag-" + request.partNumber()).build();
        };

        try {
            AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
            byte[] part1 = sequentialBytes(PART_SIZE, 1);
            byte[] part2 = sequentialBytes(PART_SIZE, 2);
            byte[] part3 = sequentialBytes(PART_SIZE, 3);
            S3OutputStream outputStream = newStream(memory, client, 2);
            outputStream.write(part1);
            outputStream.flush();
            outputStream.write(part2);
            outputStream.flush();
            assertThat(firstTwoStarted.await(5, SECONDS)).isTrue();

            // With 2 slots occupied, part 3 must wait until a slot frees; releasing part 2 first collects it before part 1
            AtomicReference<Thread> part3Thread = new AtomicReference<>();
            Future<?> writePart3 = executor.submit(() -> {
                outputStream.write(part3);
                part3Thread.set(Thread.currentThread());
                outputStream.flush();
                return null;
            });
            awaitBlocked(writePart3, part3Thread);
            assertThat(writePart3.isDone()).isFalse();
            assertThat(part3Started.getCount()).isEqualTo(1);
            assertThat(client.maxObservedConcurrentUploads.get()).isEqualTo(2);

            releasePart2.countDown();
            assertThat(part3Started.await(5, SECONDS)).isTrue();
            writePart3.get(5, SECONDS);
            assertThat(client.maxObservedConcurrentUploads.get()).isEqualTo(2);

            releasePart1.countDown();
            outputStream.close();

            assertThat(memory.getBytes()).isZero();
            assertThat(client.createCount.get()).isEqualTo(1);
            assertThat(client.completeRequest.get().multipartUpload().parts())
                    .extracting(CompletedPart::partNumber)
                    .containsExactly(1, 2, 3);
            byte[] expected = new byte[PART_SIZE * 3];
            System.arraycopy(part1, 0, expected, 0, PART_SIZE);
            System.arraycopy(part2, 0, expected, PART_SIZE, PART_SIZE);
            System.arraycopy(part3, 0, expected, PART_SIZE * 2, PART_SIZE);
            assertThat(client.assembledData()).isEqualTo(expected);
        }
        finally {
            releasePart1.countDown();
            releasePart2.countDown();
        }
    }

    @Test
    void testMemoryReleasedOnWritingThreadForDeltaTrackingSinks()
            throws Exception
    {
        // Reproduces HivePageSink / AbstractDeltaLakePageSink arithmetic: sample before/after each write and add delta
        FakeS3Client client = new FakeS3Client(false);
        AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
        byte[] part = sequentialBytes(PART_SIZE);
        long trackedMemory = 0;

        S3OutputStream outputStream = newStream(memory, client, 2);
        trackedMemory += memory.getBytes();
        for (int i = 0; i < 5; i++) {
            long before = memory.getBytes();
            outputStream.write(part);
            outputStream.flush();
            long after = memory.getBytes();
            trackedMemory += (after - before);
        }
        long beforeClose = memory.getBytes();
        outputStream.close();
        trackedMemory -= beforeClose;

        assertThat(memory.getBytes()).isZero();
        assertThat(trackedMemory).isZero();
    }

    @Test
    void testMemoryDropsWhenCompletedPartsAreCollectedBeforeClose()
            throws Exception
    {
        CountDownLatch releaseFirstTwo = new CountDownLatch(1);
        CountDownLatch firstTwoTasksFinished = new CountDownLatch(2);
        FakeS3Client client = new FakeS3Client(false);
        client.onUploadPart = request -> {
            if (request.partNumber() <= 2) {
                assertThat(awaitUninterruptibly(releaseFirstTwo, 5, SECONDS)).isTrue();
            }
            return UploadPartResponse.builder().eTag("etag-" + request.partNumber()).build();
        };

        AtomicInteger submitted = new AtomicInteger();
        Executor trackingExecutor = task -> {
            int taskNumber = submitted.incrementAndGet();
            executor.execute(() -> {
                try {
                    task.run();
                }
                finally {
                    if (taskNumber <= 2) {
                        firstTwoTasksFinished.countDown();
                    }
                }
            });
        };

        try {
            AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
            try (S3OutputStream outputStream = newStream(memory, trackingExecutor, client, 2)) {
                outputStream.write(sequentialBytes(PART_SIZE));
                outputStream.flush();
                long memoryWithOneInFlight = memory.getBytes();

                outputStream.write(sequentialBytes(PART_SIZE));
                outputStream.flush();
                long memoryWithTwoInFlight = memory.getBytes();
                assertThat(memoryWithTwoInFlight).isGreaterThan(memoryWithOneInFlight);

                releaseFirstTwo.countDown();
                assertThat(firstTwoTasksFinished.await(5, SECONDS)).isTrue();

                // Calling flush() with an empty buffer collects finished parts and releases their memory immediately
                outputStream.flush();
                assertThat(memory.getBytes()).isLessThan(memoryWithOneInFlight);

                // Flushing part 3 keeps memory below the two-part peak
                outputStream.write(sequentialBytes(PART_SIZE));
                outputStream.flush();
                assertThat(memory.getBytes()).isLessThan(memoryWithTwoInFlight);
            }
            assertThat(memory.getBytes()).isZero();
        }
        finally {
            releaseFirstTwo.countDown();
        }
    }

    @Test
    void testPartFailureAwaitsRunningPartAndAbortsMultipartOnce()
            throws Exception
    {
        CountDownLatch part2Started = new CountDownLatch(1);
        CountDownLatch releasePart2 = new CountDownLatch(1);
        CountDownLatch part2Done = new CountDownLatch(1);
        FakeS3Client client = new FakeS3Client(false);
        client.onUploadPart = request -> {
            if (request.partNumber() == 1) {
                assertThat(awaitUninterruptibly(part2Started, 5, SECONDS)).isTrue();
                throw SdkClientException.create("part 1 boom");
            }
            part2Started.countDown();
            assertThat(awaitUninterruptibly(releasePart2, 5, SECONDS)).isTrue();
            part2Done.countDown();
            return UploadPartResponse.builder().eTag("etag-2").build();
        };

        try {
            AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
            S3OutputStream outputStream = newStream(memory, client, 2);
            outputStream.write(sequentialBytes(PART_SIZE * 2));
            Future<?> closeFuture = executor.submit(() -> assertThatThrownBy(outputStream::close)
                    .isInstanceOf(IOException.class)
                    .hasMessage("Streaming upload failed: " + LOCATION));

            assertThat(part2Started.await(5, SECONDS)).isTrue();
            releasePart2.countDown();
            closeFuture.get(5, SECONDS);

            assertThat(part2Done.getCount()).isZero();
            assertThat(client.abortCount.get()).isEqualTo(1);
            assertThat(client.completeRequest.get()).isNull();
            assertThat(memory.getBytes()).isZero();
        }
        finally {
            releasePart2.countDown();
        }
    }

    @Test
    void testAbortAwaitsRunningPartAndCancelsQueuedPartsImmediately()
            throws Exception
    {
        CountDownLatch part1Started = new CountDownLatch(1);
        CountDownLatch releasePart1 = new CountDownLatch(1);
        FakeS3Client client = new FakeS3Client(false);
        client.onUploadPart = _ -> {
            part1Started.countDown();
            assertThat(awaitUninterruptibly(releasePart1, 5, SECONDS)).isTrue();
            return UploadPartResponse.builder().eTag("etag-1").build();
        };

        try {
            // Part 1 runs on executor; part 2 stays permanently queued until after abort()
            AtomicInteger submissions = new AtomicInteger();
            AtomicReference<Runnable> queuedPart2 = new AtomicReference<>();
            Executor queueingExecutor = task -> {
                if (submissions.incrementAndGet() == 1) {
                    executor.execute(task);
                }
                else {
                    queuedPart2.set(task);
                }
            };
            AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
            S3OutputStream outputStream = newStream(memory, queueingExecutor, client, 2);
            outputStream.write(sequentialBytes(PART_SIZE));
            outputStream.flush();
            assertThat(part1Started.await(5, SECONDS)).isTrue();

            outputStream.write(sequentialBytes(PART_SIZE));
            outputStream.flush(); // part 2 stays queued

            AtomicReference<Thread> abortThread = new AtomicReference<>();
            Future<?> abortFuture = executor.submit(() -> {
                abortThread.set(Thread.currentThread());
                outputStream.abort();
                return null;
            });
            awaitBlocked(abortFuture, abortThread);
            assertThat(abortFuture.isDone()).isFalse();
            assertThat(client.abortCount.get()).isZero();

            // Releasing running part 1 lets abort() finish immediately without waiting for queued part 2
            releasePart1.countDown();
            abortFuture.get(5, SECONDS);
            assertThat(client.abortCount.get()).isEqualTo(1);
            assertThat(memory.getBytes()).isZero();

            // Even if the queued runnable later runs, it was already cancelled and does not upload
            queuedPart2.get().run();
            assertThat(client.maxObservedConcurrentUploads.get()).isEqualTo(1);
            assertThat(memory.getBytes()).isZero();
        }
        finally {
            releasePart1.countDown();
        }
    }

    @Test
    void testAbortRetriesAfterFailedAbort()
            throws Exception
    {
        CountDownLatch part1Started = new CountDownLatch(1);
        CountDownLatch releasePart1 = new CountDownLatch(1);
        FakeS3Client client = new FakeS3Client(false);
        client.onUploadPart = _ -> {
            part1Started.countDown();
            assertThat(awaitUninterruptibly(releasePart1, 5, SECONDS)).isTrue();
            throw SdkClientException.create("upload failed");
        };
        AtomicBoolean failFirstAbort = new AtomicBoolean(true);
        client.onAbortMultipartUpload = _ -> {
            if (failFirstAbort.compareAndSet(true, false)) {
                throw SdkClientException.create("abort interrupted");
            }
            return AbortMultipartUploadResponse.builder().build();
        };

        try {
            AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
            S3OutputStream outputStream = newStream(memory, client, 2);
            outputStream.write(sequentialBytes(PART_SIZE));
            outputStream.flush();
            assertThat(part1Started.await(5, SECONDS)).isTrue();
            releasePart1.countDown();

            assertThatThrownBy(outputStream::close)
                    .isInstanceOf(IOException.class)
                    .hasMessage("Streaming upload failed: " + LOCATION);
            assertThat(client.abortCount.get()).isEqualTo(1);

            // Subsequent abort() must retry abortMultipartUpload because the first attempt threw
            outputStream.abort();
            assertThat(client.abortCount.get()).isEqualTo(2);

            // Once abort succeeds, further abort() calls are no-ops
            outputStream.abort();
            assertThat(client.abortCount.get()).isEqualTo(2);
            assertThat(memory.getBytes()).isZero();
        }
        finally {
            releasePart1.countDown();
        }
    }

    @Test
    void testSynchronousExecutorRejectionCleansUpAndFailsStream()
            throws Exception
    {
        CountDownLatch part1Started = new CountDownLatch(1);
        CountDownLatch releasePart1 = new CountDownLatch(1);
        CountDownLatch part1Done = new CountDownLatch(1);
        FakeS3Client client = new FakeS3Client(false);
        client.onUploadPart = request -> {
            part1Started.countDown();
            assertThat(awaitUninterruptibly(releasePart1, 5, SECONDS)).isTrue();
            part1Done.countDown();
            return UploadPartResponse.builder().eTag("etag-" + request.partNumber()).build();
        };

        try {
            CountDownLatch part2Rejected = new CountDownLatch(1);
            AtomicInteger submissions = new AtomicInteger();
            Executor failingExecutor = task -> {
                if (submissions.incrementAndGet() == 2) {
                    part2Rejected.countDown();
                    throw new RejectedExecutionException("simulated executor rejection");
                }
                executor.execute(task);
            };
            AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
            S3OutputStream outputStream = newStream(memory, failingExecutor, client, 2);
            outputStream.write(sequentialBytes(PART_SIZE + 128));
            assertThat(part1Started.await(5, SECONDS)).isTrue();

            AtomicReference<Thread> closingThread = new AtomicReference<>();
            Future<?> closeFuture = executor.submit(() -> {
                closingThread.set(Thread.currentThread());
                assertThatThrownBy(outputStream::close)
                        .isInstanceOf(RejectedExecutionException.class)
                        .hasMessage("simulated executor rejection");
            });
            assertThat(part2Rejected.await(5, SECONDS)).isTrue();
            awaitBlocked(closeFuture, closingThread);
            assertThat(closeFuture.isDone()).isFalse();
            assertThat(client.abortCount.get()).isZero();
            releasePart1.countDown();
            closeFuture.get(5, SECONDS);

            assertThat(part1Done.getCount()).isZero();
            assertThat(client.abortCount.get()).isEqualTo(1);
            assertThat(client.completeRequest.get()).isNull();
            assertThat(memory.getBytes()).isZero();
        }
        finally {
            releasePart1.countDown();
        }
    }

    @Test
    void testMemoryContextFailureInFlushBufferMarksStreamFailed()
            throws Exception
    {
        FakeS3Client client = new FakeS3Client(false);
        AtomicBoolean failSetBytes = new AtomicBoolean();
        AggregatedMemoryContext delegate = newSimpleAggregatedMemoryContext();
        AggregatedMemoryContext failingMemory = new FailingMemoryContext(delegate, failSetBytes);

        S3OutputStream outputStream = newStream(failingMemory, client, 2);
        outputStream.write(sequentialBytes(PART_SIZE));
        failSetBytes.set(true);

        assertThatThrownBy(outputStream::flush)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("simulated memory failure");

        failSetBytes.set(false);
        outputStream.close();
        assertThat(client.completeRequest.get()).isNull();
        assertThat(client.putObjectCount.get()).isZero();
        assertThat(delegate.getBytes()).isZero();
    }

    @Test
    void testCreateMultipartUploadFailurePropagatesToSiblingPart()
            throws Exception
    {
        CountDownLatch createStarted = new CountDownLatch(1);
        CountDownLatch releaseCreate = new CountDownLatch(1);
        FakeS3Client client = new FakeS3Client(false);
        client.onCreateMultipartUpload = _ -> {
            createStarted.countDown();
            assertThat(awaitUninterruptibly(releaseCreate, 5, SECONDS)).isTrue();
            throw SdkClientException.create("create multipart denied");
        };

        AtomicInteger submissions = new AtomicInteger();
        AtomicReference<Thread> firstPartThread = new AtomicReference<>();
        Executor trackingExecutor = task -> {
            int taskNumber = submissions.incrementAndGet();
            executor.execute(() -> {
                if (taskNumber == 1) {
                    // Let part 2 call createMultipartUpload first so part 1 (drained first) waits on uploadIdLock
                    assertThat(awaitUninterruptibly(createStarted, 5, SECONDS)).isTrue();
                    firstPartThread.set(Thread.currentThread());
                }
                task.run();
            });
        };

        try {
            AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
            S3OutputStream outputStream = newStream(memory, trackingExecutor, client, 2);
            outputStream.write(sequentialBytes(PART_SIZE));
            outputStream.flush();
            outputStream.write(sequentialBytes(PART_SIZE));
            outputStream.flush();
            assertThat(createStarted.await(5, SECONDS)).isTrue();

            // Part 1 is drained first and is blocked waiting on uploadIdLock while part 2 fails createMultipartUpload
            awaitState(firstPartThread, Thread.State.BLOCKED);
            releaseCreate.countDown();

            assertThatThrownBy(outputStream::close)
                    .isInstanceOf(IOException.class)
                    .hasMessage("Streaming upload failed: " + LOCATION)
                    .hasRootCauseMessage("create multipart denied");
            assertThat(client.createCount.get()).isEqualTo(1);
            assertThat(client.abortCount.get()).isZero();
            assertThat(memory.getBytes()).isZero();
        }
        finally {
            createStarted.countDown();
            releaseCreate.countDown();
        }
    }

    @Test
    void testAbortTreatsNoSuchUploadAsAlreadyAborted()
            throws Exception
    {
        CountDownLatch part1Uploaded = new CountDownLatch(1);
        FakeS3Client client = new FakeS3Client(false);
        client.onUploadPart = request -> {
            part1Uploaded.countDown();
            return UploadPartResponse.builder().eTag("etag-" + request.partNumber()).build();
        };
        client.onAbortMultipartUpload = _ -> {
            throw S3Exception.builder()
                    .statusCode(404)
                    .awsErrorDetails(AwsErrorDetails.builder().errorCode("NoSuchUpload").build())
                    .build();
        };

        AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
        S3OutputStream outputStream = newStream(memory, client, 2);
        outputStream.write(sequentialBytes(PART_SIZE));
        outputStream.flush();
        assertThat(part1Uploaded.await(5, SECONDS)).isTrue();

        outputStream.abort();
        assertThat(client.abortCount.get()).isEqualTo(1);
        assertThat(memory.getBytes()).isZero();

        // Marked completed on NoSuchUpload, so subsequent abort() calls are no-ops
        outputStream.abort();
        assertThat(client.abortCount.get()).isEqualTo(1);
    }

    @Test
    void testRetryableErrorCodesThrowRecoverableIOException()
            throws Exception
    {
        assertRecoverablePutFailure(s3Exception(400, "RequestTimeout"));
        assertRecoverablePutFailure(s3Exception(400, "RequestTimeoutException"));
        assertRecoverablePutFailure(s3Exception(400, "PriorRequestNotComplete"));
        assertRecoverablePutFailure(s3Exception(200, "InternalError"));
        assertRecoverablePutFailure(s3Exception(404, "NoSuchUpload"));
        assertRecoverablePutFailure(SdkClientException.create("connection reset"));
    }

    @Test
    void testPutObjectErrorClassification()
            throws Exception
    {
        assertFatalPutFailure(s3Exception(400, "InvalidArgument"));
        assertFatalPutFailure(s3Exception(403, "AccessDenied"));
        assertRecoverablePutFailure(s3Exception(503, "SlowDown"));
    }

    @Test
    void testMultipartUploadErrorClassification()
            throws Exception
    {
        AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();

        FakeS3Client fatalCreate = new FakeS3Client(false);
        fatalCreate.onCreateMultipartUpload = _ -> {
            throw s3Exception(403, "AccessDenied");
        };
        S3OutputStream fatalCreateStream = newStream(memory, fatalCreate, 2);
        fatalCreateStream.write(sequentialBytes(PART_SIZE + 128));
        assertFatal(fatalCreateStream::close, memory);

        FakeS3Client transientCreate = new FakeS3Client(false);
        transientCreate.onCreateMultipartUpload = _ -> {
            throw s3Exception(503, "SlowDown");
        };
        S3OutputStream transientCreateStream = newStream(memory, transientCreate, 2);
        transientCreateStream.write(sequentialBytes(PART_SIZE + 128));
        assertRecoverable(transientCreateStream::close, memory);

        FakeS3Client fatalComplete = new FakeS3Client(false);
        fatalComplete.onCompleteMultipartUpload = _ -> {
            throw s3Exception(403, "AccessDenied");
        };
        S3OutputStream fatalCompleteStream = newStream(memory, fatalComplete, 2);
        fatalCompleteStream.write(sequentialBytes(PART_SIZE + 128));
        assertFatal(fatalCompleteStream::close, memory);

        FakeS3Client transientComplete = new FakeS3Client(false);
        transientComplete.onCompleteMultipartUpload = _ -> {
            throw s3Exception(200, "InternalError");
        };
        S3OutputStream transientCompleteStream = newStream(memory, transientComplete, 2);
        transientCompleteStream.write(sequentialBytes(PART_SIZE + 128));
        assertRecoverable(transientCompleteStream::close, memory);

        FakeS3Client noSuchUploadComplete = new FakeS3Client(false);
        noSuchUploadComplete.onCompleteMultipartUpload = _ -> {
            throw s3Exception(404, "NoSuchUpload");
        };
        S3OutputStream noSuchUploadCompleteStream = newStream(memory, noSuchUploadComplete, 2);
        noSuchUploadCompleteStream.write(sequentialBytes(PART_SIZE + 128));
        assertRecoverable(noSuchUploadCompleteStream::close, memory);
    }

    @Test
    void testAbortMultipartUploadErrorClassification()
            throws Exception
    {
        AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();

        CountDownLatch fatalPartStarted = new CountDownLatch(1);
        FakeS3Client fatalAbort = new FakeS3Client(false);
        fatalAbort.onUploadPart = request -> {
            fatalPartStarted.countDown();
            return UploadPartResponse.builder().eTag("etag-" + request.partNumber()).build();
        };
        fatalAbort.onAbortMultipartUpload = _ -> {
            throw s3Exception(403, "AccessDenied");
        };
        S3OutputStream fatalAbortStream = newStream(memory, fatalAbort, 2);
        fatalAbortStream.write(sequentialBytes(PART_SIZE));
        fatalAbortStream.flush();
        assertThat(fatalPartStarted.await(5, SECONDS)).isTrue();
        assertFatal(fatalAbortStream::abort, memory);

        CountDownLatch transientPartStarted = new CountDownLatch(1);
        FakeS3Client transientAbort = new FakeS3Client(false);
        transientAbort.onUploadPart = request -> {
            transientPartStarted.countDown();
            return UploadPartResponse.builder().eTag("etag-" + request.partNumber()).build();
        };
        transientAbort.onAbortMultipartUpload = _ -> {
            throw s3Exception(503, "SlowDown");
        };
        S3OutputStream transientAbortStream = newStream(memory, transientAbort, 2);
        transientAbortStream.write(sequentialBytes(PART_SIZE));
        transientAbortStream.flush();
        assertThat(transientPartStarted.await(5, SECONDS)).isTrue();
        assertRecoverable(transientAbortStream::abort, memory);
    }

    @Test
    void testPartFailurePrefersUnrecoverableCause()
            throws Exception
    {
        CountDownLatch bothPartsStarted = new CountDownLatch(2);
        FakeS3Client client = new FakeS3Client(false);
        client.onUploadPart = request -> {
            bothPartsStarted.countDown();
            try {
                assertThat(bothPartsStarted.await(5, SECONDS)).isTrue();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
            if (request.partNumber() == 1) {
                throw SdkClientException.create("connection reset");
            }
            throw s3Exception(403, "AccessDenied");
        };

        AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
        S3OutputStream outputStream = newStream(memory, client, 2);
        outputStream.write(sequentialBytes(PART_SIZE * 2));
        outputStream.flush();
        assertFatal(outputStream::close, memory);
    }

    private void assertFatalPutFailure(RuntimeException failure)
            throws Exception
    {
        FakeS3Client client = new FakeS3Client(false);
        client.onPutObject = _ -> {
            throw failure;
        };
        AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
        S3OutputStream outputStream = newStream(memory, client, 2);
        outputStream.write(sequentialBytes(128));
        assertFatal(outputStream::close, memory);
    }

    private void assertRecoverablePutFailure(RuntimeException failure)
            throws Exception
    {
        FakeS3Client client = new FakeS3Client(false);
        client.onPutObject = _ -> {
            throw failure;
        };
        AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
        S3OutputStream outputStream = newStream(memory, client, 2);
        outputStream.write(sequentialBytes(128));
        assertRecoverable(outputStream::close, memory);
    }

    private static void assertFatal(ThrowingCallable action, AggregatedMemoryContext memory)
    {
        assertThatThrownBy(action)
                .isInstanceOf(TrinoFileSystemException.class)
                .satisfies(e -> assertThat(TrinoFileSystem.isUnrecoverableException(e)).isTrue());
        assertThat(memory.getBytes()).isZero();
    }

    private static void assertRecoverable(ThrowingCallable action, AggregatedMemoryContext memory)
    {
        assertThatThrownBy(action)
                .isInstanceOf(IOException.class)
                .isNotInstanceOf(TrinoFileSystemException.class)
                .satisfies(e -> assertThat(TrinoFileSystem.isUnrecoverableException(e)).isFalse());
        assertThat(memory.getBytes()).isZero();
    }

    private static S3Exception s3Exception(int statusCode, String errorCode)
    {
        return (S3Exception) S3Exception.builder()
                .statusCode(statusCode)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode(errorCode).build())
                .build();
    }

    private static void awaitBlocked(Future<?> future, AtomicReference<Thread> threadReference)
    {
        long deadline = System.nanoTime() + SECONDS.toNanos(5);
        while (!future.isDone()) {
            Thread thread = threadReference.get();
            if (thread != null && thread.getState() == Thread.State.WAITING) {
                return;
            }
            assertThat(System.nanoTime()).isLessThan(deadline);
            LockSupport.parkNanos(MILLISECONDS.toNanos(1));
        }
    }

    private static void awaitState(AtomicReference<Thread> threadReference, Thread.State expectedState)
    {
        long deadline = System.nanoTime() + SECONDS.toNanos(5);
        while (true) {
            Thread thread = threadReference.get();
            if (thread != null && thread.getState() == expectedState) {
                return;
            }
            assertThat(System.nanoTime()).isLessThan(deadline);
            LockSupport.parkNanos(MILLISECONDS.toNanos(1));
        }
    }

    private S3OutputStream newStream(AggregatedMemoryContext memory, S3Client client, int maxConcurrentUploads)
    {
        return newStream(memory, executor, client, maxConcurrentUploads);
    }

    private S3OutputStream newStream(AggregatedMemoryContext memory, Executor uploadExecutor, S3Client client, int maxConcurrentUploads)
    {
        S3Context context = new S3Context(
                PART_SIZE,
                maxConcurrentUploads,
                false,
                S3SseContext.of(S3SseType.NONE, null, null),
                Optional.empty(),
                StorageClassType.STANDARD,
                ObjectCannedAcl.NONE,
                S3ChecksumAlgorithm.DEFAULT);
        return new S3OutputStream(memory, uploadExecutor, client, context, LOCATION, Optional.empty());
    }

    private static byte[] sequentialBytes(int length)
    {
        return sequentialBytes(length, 0);
    }

    private static byte[] sequentialBytes(int length, int seed)
    {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) (((i + seed) * 31) & 0xFF);
        }
        return data;
    }

    private static final class FailingMemoryContext
            implements AggregatedMemoryContext
    {
        private final AggregatedMemoryContext delegate;
        private final AtomicBoolean failSetBytes;

        private FailingMemoryContext(AggregatedMemoryContext delegate, AtomicBoolean failSetBytes)
        {
            this.delegate = delegate;
            this.failSetBytes = failSetBytes;
        }

        @Override
        public AggregatedMemoryContext newAggregatedMemoryContext()
        {
            return delegate.newAggregatedMemoryContext();
        }

        @Override
        public LocalMemoryContext newLocalMemoryContext(String allocationTag)
        {
            LocalMemoryContext local = delegate.newLocalMemoryContext(allocationTag);
            return new LocalMemoryContext()
            {
                @Override
                public long getBytes()
                {
                    return local.getBytes();
                }

                @Override
                public ListenableFuture<Void> setBytes(long bytes)
                {
                    if (failSetBytes.get()) {
                        throw new IllegalStateException("simulated memory failure");
                    }
                    return local.setBytes(bytes);
                }

                @Override
                public ListenableFuture<Void> addBytes(long delta)
                {
                    return local.addBytes(delta);
                }

                @Override
                public boolean trySetBytes(long bytes)
                {
                    return local.trySetBytes(bytes);
                }

                @Override
                public void close()
                {
                    local.close();
                }
            };
        }

        @Override
        public long getBytes()
        {
            return delegate.getBytes();
        }

        @Override
        public void close()
        {
            delegate.close();
        }
    }

    private static final class FakeS3Client
            implements S3Client
    {
        private final boolean capturePayloads;
        final AtomicInteger putObjectCount = new AtomicInteger();
        final AtomicReference<byte[]> putObjectData = new AtomicReference<>();
        final AtomicInteger createCount = new AtomicInteger();
        final Map<Integer, byte[]> uploadedParts = new ConcurrentHashMap<>();
        final AtomicReference<CompleteMultipartUploadRequest> completeRequest = new AtomicReference<>();
        final AtomicInteger abortCount = new AtomicInteger();
        final AtomicInteger currentUploads = new AtomicInteger();
        final AtomicInteger maxObservedConcurrentUploads = new AtomicInteger();
        volatile Function<PutObjectRequest, PutObjectResponse> onPutObject =
                _ -> PutObjectResponse.builder().eTag("put-etag").build();
        volatile Function<CreateMultipartUploadRequest, CreateMultipartUploadResponse> onCreateMultipartUpload =
                _ -> CreateMultipartUploadResponse.builder().uploadId("upload-1").build();
        volatile Function<UploadPartRequest, UploadPartResponse> onUploadPart =
                request -> UploadPartResponse.builder().eTag("etag-" + request.partNumber()).build();
        volatile Function<CompleteMultipartUploadRequest, CompleteMultipartUploadResponse> onCompleteMultipartUpload =
                _ -> CompleteMultipartUploadResponse.builder().eTag("final-etag").build();
        volatile Function<AbortMultipartUploadRequest, AbortMultipartUploadResponse> onAbortMultipartUpload =
                _ -> AbortMultipartUploadResponse.builder().build();

        private FakeS3Client(boolean capturePayloads)
        {
            this.capturePayloads = capturePayloads;
        }

        byte[] assembledData()
        {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            for (CompletedPart part : completeRequest.get().multipartUpload().parts()) {
                out.writeBytes(uploadedParts.get(part.partNumber()));
            }
            return out.toByteArray();
        }

        @Override
        public PutObjectResponse putObject(PutObjectRequest request, RequestBody requestBody)
        {
            putObjectCount.incrementAndGet();
            if (capturePayloads) {
                putObjectData.set(readBody(requestBody));
            }
            else {
                drainBody(requestBody);
            }
            return onPutObject.apply(request);
        }

        @Override
        public CreateMultipartUploadResponse createMultipartUpload(CreateMultipartUploadRequest request)
        {
            createCount.incrementAndGet();
            return onCreateMultipartUpload.apply(request);
        }

        @Override
        public UploadPartResponse uploadPart(UploadPartRequest request, RequestBody requestBody)
        {
            int active = currentUploads.incrementAndGet();
            maxObservedConcurrentUploads.accumulateAndGet(active, Math::max);
            try {
                if (capturePayloads) {
                    uploadedParts.put(request.partNumber(), readBody(requestBody));
                }
                else {
                    drainBody(requestBody);
                }
                return onUploadPart.apply(request);
            }
            finally {
                currentUploads.decrementAndGet();
            }
        }

        @Override
        public CompleteMultipartUploadResponse completeMultipartUpload(CompleteMultipartUploadRequest request)
        {
            completeRequest.set(request);
            return onCompleteMultipartUpload.apply(request);
        }

        @Override
        public AbortMultipartUploadResponse abortMultipartUpload(AbortMultipartUploadRequest request)
        {
            abortCount.incrementAndGet();
            return onAbortMultipartUpload.apply(request);
        }

        @Override
        public String serviceName()
        {
            return "s3";
        }

        @Override
        public void close() {}

        private static byte[] readBody(RequestBody requestBody)
        {
            try (InputStream input = requestBody.contentStreamProvider().newStream()) {
                return input.readAllBytes();
            }
            catch (IOException e) {
                throw new RuntimeException(e);
            }
        }

        private static void drainBody(RequestBody requestBody)
        {
            try (InputStream input = requestBody.contentStreamProvider().newStream()) {
                input.transferTo(OutputStream.nullOutputStream());
            }
            catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }
}
