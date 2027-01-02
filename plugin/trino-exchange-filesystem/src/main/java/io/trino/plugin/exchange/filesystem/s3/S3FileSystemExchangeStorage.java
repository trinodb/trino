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
package io.trino.plugin.exchange.filesystem.s3;

import com.google.api.gax.paging.Page;
import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageOptions;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Multimap;
import com.google.common.io.Closer;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.Duration;
import io.trino.annotation.NotThreadSafe;
import io.trino.cache.NonEvictableLoadingCache;
import io.trino.plugin.exchange.filesystem.BufferedExchangeStorageReader;
import io.trino.plugin.exchange.filesystem.ExchangeSourceFile;
import io.trino.plugin.exchange.filesystem.ExchangeStorageReader;
import io.trino.plugin.exchange.filesystem.ExchangeStorageWriter;
import io.trino.plugin.exchange.filesystem.FileStatus;
import io.trino.plugin.exchange.filesystem.FileSystemExchangeStorage;
import io.trino.plugin.exchange.filesystem.MetricsBuilder;
import io.trino.plugin.exchange.filesystem.MetricsBuilder.DistributionMetricBuilder;
import io.trino.plugin.exchange.filesystem.s3.ExchangeS3Config.S3SseType;
import jakarta.annotation.PreDestroy;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.internal.retry.SdkDefaultRetryStrategy;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.LegacyMd5Plugin;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3AsyncClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.StorageClass;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.paginators.ListObjectsV2Publisher;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.StsClientBuilder;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Strings.nullToEmpty;
import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.util.concurrent.Futures.getDone;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static io.airlift.concurrent.MoreFutures.asVoid;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static io.airlift.concurrent.Threads.threadsNamed;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.plugin.exchange.filesystem.FileSystemExchangeFutures.translateFailures;
import static io.trino.plugin.exchange.filesystem.FileSystemExchangeManager.PATH_SEPARATOR;
import static io.trino.plugin.exchange.filesystem.s3.ExchangeS3Config.S3SseType.KMS;
import static io.trino.plugin.exchange.filesystem.s3.S3FileSystemExchangeStorage.CompatibilityMode.GCP;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElseGet;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static software.amazon.awssdk.core.async.AsyncRequestBody.fromByteBufferUnsafe;
import static software.amazon.awssdk.core.client.config.SdkAdvancedClientOption.USER_AGENT_PREFIX;
import static software.amazon.awssdk.core.client.config.SdkAdvancedClientOption.USER_AGENT_SUFFIX;
import static software.amazon.awssdk.services.s3.model.ServerSideEncryption.AES256;
import static software.amazon.awssdk.services.s3.model.ServerSideEncryption.AWS_KMS;

public class S3FileSystemExchangeStorage
        implements FileSystemExchangeStorage
{
    private static final Logger log = Logger.get(S3FileSystemExchangeStorage.class);
    private static final int GCS_DELETE_BATCH_SIZE = 100;
    private static final int GCS_DELETE_CONCURRENCY = 16;

    public enum CompatibilityMode
    {
        AWS,
        GCP,
    }

    private final S3FileSystemExchangeStorageStats stats;
    private final Optional<Region> region;
    private final Optional<String> endpoint;
    private final int multiUploadPartSize;
    private final NonEvictableLoadingCache<String, S3AsyncClient> s3Clients;
    private final StorageClass storageClass;
    private final CompatibilityMode compatibilityMode;
    private final S3SseContext s3SseContext;

    // GCS specific
    private final Optional<Storage> gcsClient;
    private final Optional<ListeningExecutorService> gcsDeleteExecutor;

    @Inject
    public S3FileSystemExchangeStorage(S3FileSystemExchangeStorageStats stats, ExchangeS3Config config, CompatibilityMode compatibilityMode)
            throws IOException
    {
        this.stats = requireNonNull(stats, "stats is null");
        this.region = config.getS3Region();
        this.endpoint = config.getS3Endpoint();
        this.multiUploadPartSize = toIntExact(config.getS3UploadPartSize().toBytes());
        this.storageClass = config.getStorageClass();
        this.compatibilityMode = requireNonNull(compatibilityMode, "compatibilityMode is null");
        this.s3SseContext = new S3SseContext(config.getSseType(), config.getSseKmsKeyId());

        s3Clients = buildNonEvictableCache(
                CacheBuilder.newBuilder(),
                new CacheLoader<>()
                {
                    @Override
                    public S3AsyncClient load(String bucketName)
                    {
                        AwsCredentialsProvider credentialsProvider = createAwsCredentialsProvider(config);
                        ClientOverrideConfiguration overrideConfig = ClientOverrideConfiguration.builder()
                                .retryStrategy(SdkDefaultRetryStrategy.forRetryMode(config.getRetryMode()).toBuilder()
                                        .maxAttempts(config.getS3MaxErrorRetries())
                                        .build())
                                .putAdvancedOption(USER_AGENT_PREFIX, "")
                                .putAdvancedOption(USER_AGENT_SUFFIX, "Trino-exchange")
                                .build();
                        S3AsyncClient client = createS3AsyncClient(
                                credentialsProvider,
                                overrideConfig,
                                config.isS3PathStyleAccess(),
                                config.getAsyncClientConcurrency(),
                                config.getAsyncClientMaxPendingConnectionAcquires(),
                                config.getConnectionAcquisitionTimeout());
                        return new S3AsyncClientWrapper(client)
                        {
                            @Override
                            protected void handle(RequestType requestType, CompletableFuture<?> responseFuture)
                            {
                                stats.requestStarted(requestType);
                                responseFuture.whenComplete((_, failure) -> {
                                    if (failure != null && failure.getMessage() != null && failure.getMessage().contains("Maximum pending connection acquisitions exceeded")) {
                                        log.error(failure, "Encountered 'Maximum pending connection acquisitions exceeded' error. Active requests: %s", stats.getActiveRequestsSummary());
                                    }
                                    stats.requestCompleted(requestType);
                                });
                            }
                        };
                    }
                });

        if (compatibilityMode == GCP) {
            Optional<String> gcsJsonKeyFilePath = config.getGcsJsonKeyFilePath();
            Optional<String> gcsJsonKey = config.getGcsJsonKey();
            verify(!(gcsJsonKeyFilePath.isPresent() && gcsJsonKey.isPresent()),
                    "gcsJsonKeyFilePath and gcsJsonKey shouldn't be set at the same time");
            if (gcsJsonKeyFilePath.isPresent()) {
                Credentials credentials = GoogleCredentials.fromStream(new FileInputStream(gcsJsonKeyFilePath.get()));
                this.gcsClient = Optional.of(StorageOptions.newBuilder().setCredentials(credentials).build().getService());
            }
            else if (gcsJsonKey.isPresent()) {
                Credentials credentials = GoogleCredentials.fromStream(new ByteArrayInputStream(gcsJsonKey.get().getBytes(StandardCharsets.UTF_8)));
                this.gcsClient = Optional.of(StorageOptions.newBuilder().setCredentials(credentials).build().getService());
            }
            else {
                this.gcsClient = Optional.of(StorageOptions.getDefaultInstance().getService());
            }
            ThreadPoolExecutor executor = new ThreadPoolExecutor(
                    100,
                    100,
                    60L,
                    SECONDS,
                    new LinkedBlockingQueue<>(),
                    threadsNamed("gcs-delete-%s"));
            executor.allowCoreThreadTimeOut(true);
            this.gcsDeleteExecutor = Optional.of(listeningDecorator(executor));
        }
        else {
            this.gcsClient = Optional.empty();
            this.gcsDeleteExecutor = Optional.empty();
        }
    }

    @Override
    public void createDirectories(URI dir)
    {
        // Nothing to do for S3
    }

    @Override
    public ExchangeStorageReader createExchangeStorageReader(List<ExchangeSourceFile> sourceFiles, int maxPageStorageSize, MetricsBuilder metricsBuilder)
    {
        return createBufferedReader(stats, s3Clients, multiUploadPartSize, sourceFiles, metricsBuilder, maxPageStorageSize);
    }

    @Override
    public ExchangeStorageWriter createExchangeStorageWriter(URI file)
    {
        String bucketName = getBucketName(file);
        String key = keyFromUri(file);

        return new S3ExchangeStorageWriter(stats, s3Clients.getUnchecked(bucketName), bucketName, key, multiUploadPartSize, storageClass, s3SseContext);
    }

    @Override
    public ListenableFuture<Void> createEmptyFile(URI file)
    {
        String bucketName = getBucketName(file);
        PutObjectRequest request = PutObjectRequest.builder()
                .bucket(bucketName)
                .key(keyFromUri(file))
                .storageClass(storageClass)
                .applyMutation(builder -> setEncryptionSettings(builder, s3SseContext))
                .build();

        return stats.getCreateEmptyFile().record(translateFailures(toListenableFuture(s3Clients.getUnchecked(bucketName).putObject(request, AsyncRequestBody.empty()))));
    }

    @Override
    public ListenableFuture<Void> deleteRecursively(List<URI> directories)
    {
        if (compatibilityMode == GCP) {
            return deleteRecursivelyGcp(directories);
        }

        ImmutableMultimap.Builder<String, ListenableFuture<List<String>>> bucketToListObjectsFuturesBuilder = ImmutableMultimap.builder();
        for (URI dir : directories) {
            ImmutableList.Builder<String> keys = ImmutableList.builder();
            ListenableFuture<List<String>> listObjectsFuture = Futures.transform(
                    toListenableFuture(listObjectsRecursively(dir)
                            .subscribe(listObjectsV2Response -> listObjectsV2Response.contents().stream()
                                    .map(S3Object::key)
                                    .forEach(keys::add))),
                    _ -> keys.build(),
                    directExecutor());
            bucketToListObjectsFuturesBuilder.put(getBucketName(dir), listObjectsFuture);
        }
        Multimap<String, ListenableFuture<List<String>>> bucketToListObjectsFutures = bucketToListObjectsFuturesBuilder.build();

        ImmutableList.Builder<ListenableFuture<List<DeleteObjectsResponse>>> deleteObjectsFutures = ImmutableList.builder();
        for (String bucketName : bucketToListObjectsFutures.keySet()) {
            deleteObjectsFutures.add(Futures.transformAsync(
                    Futures.allAsList(bucketToListObjectsFutures.get(bucketName)),
                    keys -> deleteObjects(
                            bucketName,
                            keys.stream()
                                    .flatMap(Collection::stream)
                                    .collect(toImmutableList())),
                    directExecutor()));
        }
        return translateFailures(Futures.allAsList(deleteObjectsFutures.build()));
    }

    private ListenableFuture<Void> deleteRecursivelyGcp(List<URI> directories)
    {
        // GCS is not compatible with S3's multi-object delete API https://cloud.google.com/storage/docs/migrating#methods-comparison
        Storage storage = gcsClient.orElseThrow(() -> new IllegalStateException("gcsClient is expected to be initialized"));
        ListeningExecutorService deleteExecutor = gcsDeleteExecutor.orElseThrow(() -> new IllegalStateException("gcsDeleteExecutor is expected to be initialized"));
        return deleteRecursivelyGcp(storage, deleteExecutor, stats, directories);
    }

    @VisibleForTesting
    static ListenableFuture<Void> deleteRecursivelyGcp(
            Storage storage,
            ListeningExecutorService deleteExecutor,
            S3FileSystemExchangeStorageStats stats,
            List<URI> directories)
    {
        for (URI dir : directories) {
            checkArgument(isDirectory(dir), "deleteRecursively called on file uri %s", dir);
        }
        if (directories.isEmpty()) {
            return stats.getDeleteRecursively().record(immediateVoidFuture());
        }

        ListenableFuture<List<List<BlobId>>> listFuture = listBlobsGcp(storage, deleteExecutor, directories);

        ListenableFuture<Void> deleteFuture = Futures.transformAsync(
                listFuture,
                blobIdLists -> {
                    List<BlobId> blobIds = blobIdLists.stream()
                            .flatMap(Collection::stream)
                            .collect(toImmutableSet())
                            .asList();
                    if (blobIds.isEmpty()) {
                        return immediateVoidFuture();
                    }
                    return deleteGcsBatches(storage, deleteExecutor, blobIds);
                },
                directExecutor());

        return stats.getDeleteRecursively().record(translateFailures(deleteFuture));
    }

    private static ListenableFuture<List<List<BlobId>>> listBlobsGcp(
            Storage storage,
            ListeningExecutorService deleteExecutor,
            List<URI> directories)
    {
        AtomicInteger nextIndex = new AtomicInteger();
        AtomicBoolean failed = new AtomicBoolean();
        int workerCount = min(directories.size(), GCS_DELETE_CONCURRENCY);
        ImmutableList.Builder<ListenableFuture<List<BlobId>>> workerFutures = ImmutableList.builderWithExpectedSize(workerCount);
        for (int i = 0; i < workerCount; i++) {
            try {
                workerFutures.add(deleteExecutor.submit(() -> {
                    ImmutableList.Builder<BlobId> blobIds = ImmutableList.builder();
                    while (!failed.get()) {
                        int index = nextIndex.getAndIncrement();
                        if (index >= directories.size()) {
                            break;
                        }
                        try {
                            URI dir = directories.get(index);
                            Page<Blob> blobs = storage.list(getBucketName(dir), Storage.BlobListOption.prefix(keyFromUri(dir) + PATH_SEPARATOR));
                            for (Blob blob : blobs.iterateAll()) {
                                blobIds.add(blob.getBlobId());
                            }
                        }
                        catch (Throwable t) {
                            failed.set(true);
                            throw t;
                        }
                    }
                    return blobIds.build();
                }));
            }
            catch (RejectedExecutionException e) {
                if (i == 0) {
                    throw e;
                }
                break;
            }
        }
        return Futures.allAsList(workerFutures.build());
    }

    private static ListenableFuture<Void> deleteGcsBatches(Storage storage, ListeningExecutorService deleteExecutor, List<BlobId> blobIds)
    {
        List<List<BlobId>> batches = Lists.partition(blobIds, GCS_DELETE_BATCH_SIZE);
        AtomicInteger nextIndex = new AtomicInteger();
        int workerCount = min(batches.size(), GCS_DELETE_CONCURRENCY);
        ImmutableList.Builder<ListenableFuture<Void>> workerFutures = ImmutableList.builderWithExpectedSize(workerCount);
        for (int i = 0; i < workerCount; i++) {
            try {
                workerFutures.add(deleteExecutor.submit(() -> {
                    Throwable failure = null;
                    while (true) {
                        int index = nextIndex.getAndIncrement();
                        if (index >= batches.size()) {
                            break;
                        }
                        try {
                            deleteGcsBatch(storage, batches.get(index));
                        }
                        catch (Exception e) {
                            if (failure == null) {
                                failure = e;
                            }
                            else {
                                failure.addSuppressed(e);
                            }
                        }
                    }
                    if (failure != null) {
                        throwIfUnchecked(failure);
                        throw new RuntimeException(failure);
                    }
                    return null;
                }));
            }
            catch (RejectedExecutionException e) {
                if (i == 0) {
                    throw e;
                }
                break;
            }
        }
        List<ListenableFuture<Void>> futures = workerFutures.build();
        return Futures.whenAllComplete(futures).call(() -> {
            Throwable failure = null;
            for (ListenableFuture<Void> workerFuture : futures) {
                try {
                    getDone(workerFuture);
                }
                catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    if (failure == null) {
                        failure = cause;
                    }
                    else {
                        failure.addSuppressed(cause);
                    }
                }
            }
            if (failure != null) {
                throwIfUnchecked(failure);
                throw new RuntimeException(failure);
            }
            return null;
        }, directExecutor());
    }

    private static void deleteGcsBatch(Storage storage, List<BlobId> blobIds)
    {
        StorageBatch batch = storage.batch();
        List<StorageBatchResult<Boolean>> results = new ArrayList<>(blobIds.size());
        for (BlobId blobId : blobIds) {
            results.add(batch.delete(blobId));
        }
        batch.submit();
        results.forEach(StorageBatchResult::get);
    }

    @Override
    public ListenableFuture<List<FileStatus>> listFilesRecursively(URI dir)
    {
        ImmutableList.Builder<FileStatus> fileStatuses = ImmutableList.builder();
        return stats.getListFilesRecursively().record(Futures.transform(
                toListenableFuture(listObjectsRecursively(dir)
                        .subscribe(listObjectsV2Response -> {
                            for (S3Object s3Object : listObjectsV2Response.contents()) {
                                URI uri;
                                try {
                                    uri = new URI(dir.getScheme(), dir.getHost(), PATH_SEPARATOR + s3Object.key(), dir.getFragment());
                                }
                                catch (URISyntaxException e) {
                                    throw new IllegalArgumentException(e);
                                }
                                fileStatuses.add(new FileStatus(uri.toString(), s3Object.size()));
                            }
                        })),
                _ -> fileStatuses.build(),
                directExecutor()));
    }

    @Override
    public int getWriteBufferSize()
    {
        return multiUploadPartSize;
    }

    @PreDestroy
    @Override
    public void close()
            throws IOException
    {
        try (Closer closer = Closer.create()) {
            s3Clients.asMap().values().forEach(client -> closer.register(client::close));
            gcsDeleteExecutor.ifPresent(listeningExecutorService -> closer.register(listeningExecutorService::shutdown));
        }
    }

    private ListObjectsV2Publisher listObjectsRecursively(URI dir)
    {
        checkArgument(isDirectory(dir), "listObjectsRecursively called on file uri %s", dir);

        String bucketName = getBucketName(dir);
        ListObjectsV2Request request = ListObjectsV2Request.builder()
                .bucket(bucketName)
                .prefix(keyFromUri(dir) + PATH_SEPARATOR)
                .build();

        return s3Clients.getUnchecked(bucketName).listObjectsV2Paginator(request);
    }

    private ListenableFuture<List<DeleteObjectsResponse>> deleteObjects(String bucketName, List<String> keys)
    {
        List<List<String>> subList = Lists.partition(keys, 1000); //  deleteObjects has a limit of 1000
        stats.getDeleteObjectsEntriesCount().add(keys.size());
        return stats.getDeleteObjects().record(Futures.allAsList(subList.stream().map(list -> {
            DeleteObjectsRequest request = DeleteObjectsRequest.builder()
                    .bucket(bucketName)
                    .delete(Delete.builder().objects(list.stream().map(key -> ObjectIdentifier.builder().key(key).build()).collect(toImmutableList())).build())
                    .build();
            return toListenableFuture(s3Clients.getUnchecked(bucketName).deleteObjects(request));
        }).collect(toImmutableList())));
    }

    /**
     * Helper function used to work around the fact that if you use an S3 bucket with an '_' that java.net.URI
     * behaves differently and sets the host value to null whereas S3 buckets without '_' have a properly
     * set host field. '_' is only allowed in S3 bucket names in us-east-1.
     *
     * @param uri The URI from which to extract a host value.
     * @return The host value where uri.getAuthority() is used when uri.getHost() returns null as long as no UserInfo is present.
     * @throws IllegalArgumentException If the bucket cannot be determined from the URI.
     */
    private static String getBucketName(URI uri)
    {
        if (uri.getHost() != null) {
            return uri.getHost();
        }

        if (uri.getUserInfo() == null) {
            return uri.getAuthority();
        }

        throw new IllegalArgumentException("Unable to determine S3 bucket from URI.");
    }

    private static String keyFromUri(URI uri)
    {
        checkArgument(uri.isAbsolute(), "Uri is not absolute: %s", uri);
        String key = nullToEmpty(uri.getPath());
        if (key.startsWith(PATH_SEPARATOR)) {
            key = key.substring(PATH_SEPARATOR.length());
        }
        if (key.endsWith(PATH_SEPARATOR)) {
            key = key.substring(0, key.length() - PATH_SEPARATOR.length());
        }
        return key;
    }

    private static boolean isDirectory(URI uri)
    {
        return uri.toString().endsWith(PATH_SEPARATOR);
    }

    private static AwsCredentialsProvider createAwsCredentialsProvider(ExchangeS3Config config)
    {
        String accessKey = config.getS3AwsAccessKey();
        String secretKey = config.getS3AwsSecretKey();

        if (accessKey == null && secretKey != null) {
            throw new IllegalArgumentException("AWS access key set but secret is not set; make sure you set exchange.s3.aws-secret-key config property");
        }

        if (accessKey != null && secretKey == null) {
            throw new IllegalArgumentException("AWS secret key set but access is not set; make sure you set exchange.s3.aws-access-key config property");
        }

        if (accessKey != null) {
            checkArgument(
                    config.getS3IamRole().isEmpty(),
                    "IAM role is not compatible with access key based authentication; make sure you set only one of exchange.s3.aws-access-key, exchange.s3.iam-role config properties");
            checkArgument(
                    config.getS3ExternalId().isEmpty(),
                    "External ID is not compatible with access key based authentication; make sure you set only one of exchange.s3.aws-access-key, exchange.s3.external-id config properties");

            return StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey));
        }

        if (config.getS3ExternalId().isPresent() && config.getS3IamRole().isEmpty()) {
            throw new IllegalArgumentException("External ID can only be used with IAM role based authentication; make sure you set exchange.s3.iam-role config property");
        }

        if (config.getS3IamRole().isPresent()) {
            AssumeRoleRequest.Builder assumeRoleRequest = AssumeRoleRequest.builder()
                    .roleArn(config.getS3IamRole().get())
                    .roleSessionName("trino-exchange");
            config.getS3ExternalId().ifPresent(assumeRoleRequest::externalId);

            StsClientBuilder stsClientBuilder = StsClient.builder();
            config.getS3Region().ifPresent(stsClientBuilder::region);

            return StsAssumeRoleCredentialsProvider.builder()
                    .stsClient(stsClientBuilder.build())
                    .refreshRequest(assumeRoleRequest.build())
                    .asyncCredentialUpdateEnabled(true)
                    .build();
        }

        return DefaultCredentialsProvider.builder().build();
    }

    private S3AsyncClient createS3AsyncClient(
            AwsCredentialsProvider credentialsProvider,
            ClientOverrideConfiguration overrideConfig,
            boolean isS3PathStyleAccess,
            int maxConcurrency,
            int maxPendingConnectionAcquires,
            Duration connectionAcquisitionTimeout)
    {
        S3AsyncClientBuilder clientBuilder = S3AsyncClient.builder()
                .credentialsProvider(credentialsProvider)
                .overrideConfiguration(overrideConfig)
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(isS3PathStyleAccess)
                        .build())
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                .addPlugin(LegacyMd5Plugin.create())
                .httpClientBuilder(NettyNioAsyncHttpClient.builder()
                        .maxConcurrency(maxConcurrency)
                        .maxPendingConnectionAcquires(maxPendingConnectionAcquires)
                        .connectionAcquisitionTimeout(java.time.Duration.ofMillis(connectionAcquisitionTimeout.toMillis())));

        endpoint.map(URI::create).ifPresent(clientBuilder::endpointOverride);
        if (endpoint.isEmpty() && region.isEmpty()) {
            throw new IllegalArgumentException("region is expected to be set");
        }
        region.ifPresent(clientBuilder::region);
        return clientBuilder.build();
    }

    private record S3SseContext(S3SseType sseType, Optional<String> sseKmsKeyId)
    {
        S3SseContext
        {
            requireNonNull(sseType, "sseType is null");
            checkArgument(sseType == KMS ^ sseKmsKeyId.isEmpty(), "sseKmsKeyId is supposed to be set only when sseType is KMS");
        }
    }

    private static void setEncryptionSettings(PutObjectRequest.Builder builder, S3SseContext context)
    {
        switch (context.sseType()) {
            case NONE -> {}
            case S3 -> builder.serverSideEncryption(AES256);
            case KMS -> builder.serverSideEncryption(AWS_KMS).ssekmsKeyId(context.sseKmsKeyId().orElseThrow());
        }
    }

    private static void setEncryptionSettings(CreateMultipartUploadRequest.Builder builder, S3SseContext context)
    {
        switch (context.sseType()) {
            case NONE -> {}
            case S3 -> builder.serverSideEncryption(AES256);
            case KMS -> builder.serverSideEncryption(AWS_KMS).ssekmsKeyId(context.sseKmsKeyId().orElseThrow());
        }
    }

    @VisibleForTesting
    static ExchangeStorageReader createBufferedReader(
            S3FileSystemExchangeStorageStats stats,
            Function<String, S3AsyncClient> s3AsyncClientProvider,
            int partSize,
            List<ExchangeSourceFile> sourceFiles,
            MetricsBuilder metricsBuilder,
            int maxPageStorageSize)
    {
        DistributionMetricBuilder successMetric = metricsBuilder.getDistributionMetric("FileSystemExchangeSource.s3GetObjectRequestsSuccess");
        DistributionMetricBuilder failureMetric = metricsBuilder.getDistributionMetric("FileSystemExchangeSource.s3GetObjectRequestsFailed");
        return new BufferedExchangeStorageReader(fileUri -> {
            String key = keyFromUri(fileUri);
            String bucketName = getBucketName(fileUri);
            S3AsyncClient client = s3AsyncClientProvider.apply(bucketName);
            return (fileOffset, length, buffer, bufferOffset) -> {
                GetObjectRequest request = GetObjectRequest.builder()
                        .key(key)
                        .bucket(bucketName)
                        .range("bytes=" + fileOffset + "-" + (fileOffset + length - 1))
                        .build();
                ListenableFuture<GetObjectResponse> future = toListenableFuture(client.getObject(request, BufferWriteAsyncResponseTransformer.toBufferWrite(buffer, bufferOffset, length)));
                stats.getGetObject().record(future);
                stats.getGetObjectDataSizeInBytes().add(length);
                recordDistributionMetric(future, successMetric, failureMetric);
                return asVoid(mapReadFailure(future, fileUri));
            };
        }, sourceFiles, metricsBuilder, partSize, maxPageStorageSize);
    }

    private static <T> void recordDistributionMetric(ListenableFuture<T> future, DistributionMetricBuilder successMetric, DistributionMetricBuilder failureMetric)
    {
        Stopwatch stopwatch = Stopwatch.createStarted();
        Futures.addCallback(future, new FutureCallback<T>()
        {
            @Override
            public void onSuccess(T result)
            {
                successMetric.add(stopwatch.elapsed(MILLISECONDS));
            }

            @Override
            public void onFailure(Throwable t)
            {
                failureMetric.add(stopwatch.elapsed(MILLISECONDS));
            }
        }, directExecutor());
    }

    // A single buffer fill spans multiple files, so the failed file is only known when the request is issued
    private static <T> ListenableFuture<T> mapReadFailure(ListenableFuture<T> future, URI file)
    {
        return Futures.catching(future, RuntimeException.class, failure -> {
            throw new UncheckedIOException(toReadFailure(failure, file));
        }, directExecutor());
    }

    @VisibleForTesting
    static IOException toReadFailure(RuntimeException failure, URI file)
    {
        for (Throwable throwable : getCausalChain(failure)) {
            if (throwable instanceof NoSuchKeyException || (throwable instanceof S3Exception s3Exception && s3Exception.statusCode() == HTTP_NOT_FOUND)) {
                NoSuchFileException missingFile = new NoSuchFileException(file.toString());
                missingFile.initCause(failure);
                return missingFile;
            }
        }
        return new IOException(failure);
    }

    @NotThreadSafe
    private static class S3ExchangeStorageWriter
            implements ExchangeStorageWriter
    {
        private static final int INSTANCE_SIZE = instanceSize(S3ExchangeStorageWriter.class);

        private final S3FileSystemExchangeStorageStats stats;
        private final S3AsyncClient s3AsyncClient;
        private final String bucketName;
        private final String key;
        private final int partSize;
        private final StorageClass storageClass;
        private final S3SseContext s3SseContext;

        private int currentPartNumber;
        private ListenableFuture<Void> directUploadFuture;
        private ListenableFuture<String> multiPartUploadIdFuture;
        private final List<ListenableFuture<CompletedPart>> multiPartUploadFutures = new ArrayList<>();
        private volatile boolean closed;

        public S3ExchangeStorageWriter(
                S3FileSystemExchangeStorageStats stats,
                S3AsyncClient s3AsyncClient,
                String bucketName,
                String key,
                int partSize,
                StorageClass storageClass,
                S3SseContext s3SseContext)
        {
            this.stats = requireNonNull(stats, "stats is null");
            this.s3AsyncClient = requireNonNull(s3AsyncClient, "s3AsyncClient is null");
            this.bucketName = requireNonNull(bucketName, "bucketName is null");
            this.key = requireNonNull(key, "key is null");
            this.partSize = partSize;
            this.storageClass = requireNonNull(storageClass, "storageClass is null");
            this.s3SseContext = requireNonNull(s3SseContext, "s3SseContext is null");
        }

        @Override
        public ListenableFuture<Void> write(Slice slice)
        {
            checkState(directUploadFuture == null, "Direct upload already started");
            if (closed) {
                // Ignore writes after writer is closed
                return immediateVoidFuture();
            }

            // Skip multipart upload if there would only be one part
            if (slice.length() < partSize && multiPartUploadIdFuture == null) {
                PutObjectRequest putObjectRequest = PutObjectRequest.builder()
                        .bucket(bucketName)
                        .key(key)
                        .storageClass(storageClass)
                        .applyMutation(builder -> setEncryptionSettings(builder, s3SseContext))
                        .build();
                directUploadFuture = translateFailures(toListenableFuture(s3AsyncClient.putObject(
                        putObjectRequest,
                        fromByteBufferUnsafe(slice.toByteBuffer()))));
                stats.getPutObject().record(directUploadFuture);
                stats.getPutObjectDataSizeInBytes().add(slice.length());
                return directUploadFuture;
            }

            if (multiPartUploadIdFuture == null) {
                multiPartUploadIdFuture = Futures.transform(createMultipartUpload(), CreateMultipartUploadResponse::uploadId, directExecutor());
            }

            int partNum = ++currentPartNumber;
            ListenableFuture<CompletedPart> uploadFuture = Futures.transformAsync(multiPartUploadIdFuture, uploadId -> uploadPart(uploadId, slice, partNum), directExecutor());
            multiPartUploadFutures.add(uploadFuture);

            return translateFailures(uploadFuture);
        }

        @Override
        public ListenableFuture<Void> finish()
        {
            if (closed) {
                return immediateVoidFuture();
            }

            if (multiPartUploadIdFuture == null) {
                return requireNonNullElseGet(directUploadFuture, Futures::immediateVoidFuture);
            }

            ListenableFuture<Void> finishFuture = translateFailures(Futures.transformAsync(
                    Futures.allAsList(multiPartUploadFutures),
                    completedParts -> completeMultipartUpload(getFutureValue(multiPartUploadIdFuture), completedParts),
                    directExecutor()));
            Futures.addCallback(finishFuture, new FutureCallback<>()
            {
                @Override
                public void onSuccess(Void result)
                {
                    closed = true;
                }

                @Override
                public void onFailure(Throwable ignored)
                {
                    // Rely on caller to abort in case of exceptions during finish
                }
            }, directExecutor());
            return finishFuture;
        }

        @Override
        public ListenableFuture<Void> abort()
        {
            if (closed) {
                return immediateVoidFuture();
            }
            closed = true;

            if (multiPartUploadIdFuture == null) {
                if (directUploadFuture != null) {
                    directUploadFuture.cancel(true);
                }
                return immediateVoidFuture();
            }

            verify(directUploadFuture == null);
            multiPartUploadFutures.forEach(future -> future.cancel(true));
            return translateFailures(Futures.transformAsync(multiPartUploadIdFuture, this::abortMultipartUpload, directExecutor()));
        }

        @Override
        public long getRetainedSize()
        {
            return INSTANCE_SIZE;
        }

        private ListenableFuture<CreateMultipartUploadResponse> createMultipartUpload()
        {
            CreateMultipartUploadRequest.Builder createMultipartUploadRequestBuilder = CreateMultipartUploadRequest.builder()
                    .bucket(bucketName)
                    .key(key)
                    .storageClass(storageClass)
                    .applyMutation(builder -> setEncryptionSettings(builder, s3SseContext));
            return stats.getCreateMultipartUpload().record(toListenableFuture(s3AsyncClient.createMultipartUpload(createMultipartUploadRequestBuilder.build())));
        }

        private ListenableFuture<CompletedPart> uploadPart(String uploadId, Slice slice, int partNumber)
        {
            UploadPartRequest.Builder uploadPartRequestBuilder = UploadPartRequest.builder()
                    .bucket(bucketName)
                    .key(key)
                    .uploadId(uploadId)
                    .partNumber(partNumber);
            UploadPartRequest uploadPartRequest = uploadPartRequestBuilder.build();
            stats.getUploadPartDataSizeInBytes().add(slice.length());
            return stats.getUploadPart().record(Futures.transform(
                    toListenableFuture(s3AsyncClient.uploadPart(uploadPartRequest, fromByteBufferUnsafe(slice.toByteBuffer()))),
                    uploadPartResponse -> CompletedPart.builder().eTag(uploadPartResponse.eTag()).partNumber(partNumber).build(),
                    directExecutor()));
        }

        private ListenableFuture<CompleteMultipartUploadResponse> completeMultipartUpload(String uploadId, List<CompletedPart> completedParts)
        {
            CompletedMultipartUpload completedMultipartUpload = CompletedMultipartUpload.builder()
                    .parts(completedParts)
                    .build();
            CompleteMultipartUploadRequest completeMultipartUploadRequest = CompleteMultipartUploadRequest.builder()
                    .bucket(bucketName)
                    .key(key)
                    .uploadId(uploadId)
                    .multipartUpload(completedMultipartUpload)
                    .build();
            stats.getCompleteMultipartUploadPartsCount().add(completedParts.size());
            return stats.getCompleteMultipartUpload().record(toListenableFuture(s3AsyncClient.completeMultipartUpload(completeMultipartUploadRequest)));
        }

        private ListenableFuture<AbortMultipartUploadResponse> abortMultipartUpload(String uploadId)
        {
            AbortMultipartUploadRequest abortMultipartUploadRequest = AbortMultipartUploadRequest.builder()
                    .bucket(bucketName)
                    .key(key)
                    .uploadId(uploadId)
                    .build();
            return stats.getAbortMultipartUpload().record(toListenableFuture(s3AsyncClient.abortMultipartUpload(abortMultipartUploadRequest)));
        }
    }
}
