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
package io.trino.plugin.exchange.filesystem.azure;

import com.azure.core.http.HttpClient;
import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.core.http.rest.PagedResponse;
import com.azure.core.util.BinaryData;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobServiceAsyncClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.batch.BlobBatchAsyncClient;
import com.azure.storage.blob.batch.BlobBatchClientBuilder;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobRange;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.models.DeleteSnapshotsOptionType;
import com.azure.storage.blob.models.ListBlobsOptions;
import com.azure.storage.blob.specialized.BlockBlobAsyncClient;
import com.azure.storage.blob.specialized.BlockBlobClient;
import com.azure.storage.common.policy.RequestRetryOptions;
import com.azure.storage.common.policy.RetryPolicyType;
import com.azure.storage.file.datalake.DataLakeDirectoryAsyncClient;
import com.azure.storage.file.datalake.DataLakeFileSystemAsyncClient;
import com.azure.storage.file.datalake.DataLakeServiceAsyncClient;
import com.azure.storage.file.datalake.DataLakeServiceClientBuilder;
import com.azure.storage.file.datalake.models.ListPathsOptions;
import com.azure.storage.file.datalake.models.PathItem;
import com.azure.storage.file.datalake.options.DataLakePathDeleteOptions;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Multimap;
import com.google.common.util.concurrent.FluentFuture;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.slice.SizeOf;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.Slices;
import io.trino.annotation.NotThreadSafe;
import io.trino.plugin.exchange.filesystem.ExchangeSourceFile;
import io.trino.plugin.exchange.filesystem.ExchangeStorageReader;
import io.trino.plugin.exchange.filesystem.ExchangeStorageWriter;
import io.trino.plugin.exchange.filesystem.FileStatus;
import io.trino.plugin.exchange.filesystem.FileSystemExchangeConfig;
import io.trino.plugin.exchange.filesystem.FileSystemExchangeStorage;
import io.trino.plugin.exchange.filesystem.MetricsBuilder;
import io.trino.plugin.exchange.filesystem.MetricsBuilder.CounterMetricBuilder;
import jakarta.annotation.Nullable;
import jakarta.annotation.PreDestroy;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.resources.ConnectionProvider;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Strings.nullToEmpty;
import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.asVoid;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.plugin.exchange.filesystem.FileSystemExchangeFutures.translateFailures;
import static io.trino.plugin.exchange.filesystem.FileSystemExchangeManager.PATH_SEPARATOR;
import static io.trino.plugin.exchange.filesystem.MetricsBuilder.SOURCE_FILES_PROCESSED;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.lang.System.arraycopy;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.time.Duration.ofMillis;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElseGet;

public class AzureBlobFileSystemExchangeStorage
        implements FileSystemExchangeStorage
{
    private final List<URI> baseDirectories;
    private final int blockSize;
    private final BlobServiceAsyncClient blobServiceAsyncClient;
    private final boolean isHierarchical;
    private final Optional<DataLakeServiceAsyncClient> dataLakeServiceAsyncClient;

    @Inject
    public AzureBlobFileSystemExchangeStorage(ExchangeAzureConfig config, FileSystemExchangeConfig fileSystemExchangeConfig)
    {
        this.baseDirectories = ImmutableList.copyOf(fileSystemExchangeConfig.getBaseDirectories());
        this.blockSize = toIntExact(config.getAzureStorageBlockSize().toBytes());

        RequestRetryOptions retryOptions = new RequestRetryOptions(RetryPolicyType.EXPONENTIAL, config.getMaxErrorRetries(), (Integer) null, null, null, null);
        Optional<String> connectionString = config.getAzureStorageConnectionString();
        Optional<String> endpoint = config.getAzureStorageEndpoint();

        if ((connectionString.isEmpty() && endpoint.isEmpty()) || (connectionString.isPresent() && endpoint.isPresent())) {
            throw new IllegalArgumentException("Exactly one of exchange.azure.endpoint or exchange.azure.connection-string must be provided");
        }

        BlobServiceClientBuilder blobServiceClientBuilder = new BlobServiceClientBuilder()
                .httpClient(buildHttpClient("exchange-azure-blob", config))
                .retryOptions(retryOptions);
        if (connectionString.isPresent()) {
            blobServiceClientBuilder.connectionString(connectionString.get());
        }
        else {
            blobServiceClientBuilder.endpoint(endpoint.get());
            blobServiceClientBuilder.credential(new DefaultAzureCredentialBuilder().build());
        }

        this.isHierarchical = isHierarchical(fileSystemExchangeConfig.getBaseDirectories(), blobServiceClientBuilder.buildClient());
        this.blobServiceAsyncClient = blobServiceClientBuilder.buildAsyncClient();

        if (this.isHierarchical) {
            DataLakeServiceClientBuilder dataLakeServiceClientBuilder = new DataLakeServiceClientBuilder()
                    .httpClient(buildHttpClient("exchange-azure-adls", config))
                    .retryOptions(retryOptions);
            if (connectionString.isPresent()) {
                dataLakeServiceClientBuilder.connectionString(connectionString.get());
            }
            else {
                dataLakeServiceClientBuilder.endpoint(endpoint.get());
                dataLakeServiceClientBuilder.credential(new DefaultAzureCredentialBuilder().build());
            }
            this.dataLakeServiceAsyncClient = Optional.of(dataLakeServiceClientBuilder.buildAsyncClient());
        }
        else {
            this.dataLakeServiceAsyncClient = Optional.empty();
        }
    }

    private static HttpClient buildHttpClient(String poolName, ExchangeAzureConfig config)
    {
        return new NettyAsyncHttpClientBuilder()
                .connectionProvider(ConnectionProvider.builder(poolName)
                        .maxConnections(config.getMaxConnections())
                        .pendingAcquireMaxCount(config.getPendingAcquireMaxCount())
                        .pendingAcquireTimeout(ofMillis(config.getConnectionAcquisitionTimeout().toMillis()))
                        .build())
                .build();
    }

    private boolean isHierarchical(List<URI> baseUris, BlobServiceClient blobServiceClient)
    {
        checkArgument(!baseUris.isEmpty(), "baseUris cannot be empty");

        List<URI> flatUris = new ArrayList<>();
        List<URI> hierarchicalUris = new ArrayList<>();

        for (URI baseUri : baseUris) {
            String containerName = getContainerName(baseUri);
            try {
                // Azure suggest checking if container uses HMS with:
                // createBlobContainerClient(location, Optional.empty())
                //    .getServiceClient()
                //    .getAccountInfo()
                //    .isHierarchicalNamespaceEnabled()

                // It requires extra permissions to access container metadata, which is not needed for normal container use.
                // Scheme used below just requires permissions for normal container access.
                BlockBlobClient blockBlobClient = blobServiceClient.getBlobContainerClient(containerName)
                        .getBlobClient("/")
                        .getBlockBlobClient();
                if (blockBlobClient.exists()) {
                    hierarchicalUris.add(baseUri);
                }
                else {
                    flatUris.add(baseUri);
                }
            }
            catch (RuntimeException e) {
                throw new RuntimeException("Checking whether hierarchical namespace is enabled for the location %s failed".formatted(baseUri), e);
            }
        }
        if (!flatUris.isEmpty() && !hierarchicalUris.isEmpty()) {
            throw new IllegalArgumentException("Mixed flat and hierarchical baseUris; flat=%s; hierarchical=%s".formatted(flatUris, hierarchicalUris));
        }
        return !hierarchicalUris.isEmpty();
    }

    @Override
    public void createDirectories(URI dir)
            throws IOException
    {
        verifyUri(dir);
        // Nothing to do for Azure
    }

    @Override
    public ExchangeStorageReader createExchangeStorageReader(List<ExchangeSourceFile> sourceFiles, int maxPageStorageSize, MetricsBuilder metricsBuilder)
    {
        sourceFiles.forEach(sourceFile -> verifyUri(sourceFile.getFileUri()));
        return new AzureExchangeStorageReader(blobServiceAsyncClient, sourceFiles, metricsBuilder, blockSize, maxPageStorageSize);
    }

    @Override
    public ExchangeStorageWriter createExchangeStorageWriter(URI file)
    {
        verifyUri(file);
        String containerName = getContainerName(file);
        String blobName = getPath(file);
        BlockBlobAsyncClient blockBlobAsyncClient = blobServiceAsyncClient
                .getBlobContainerAsyncClient(containerName)
                .getBlobAsyncClient(blobName)
                .getBlockBlobAsyncClient();
        return new AzureExchangeStorageWriter(blockBlobAsyncClient, blockSize);
    }

    @Override
    public ListenableFuture<Void> createEmptyFile(URI file)
    {
        verifyUri(file);
        String containerName = getContainerName(file);
        String blobName = getPath(file);
        return translateFailures(toListenableFuture(blobServiceAsyncClient
                .getBlobContainerAsyncClient(containerName)
                .getBlobAsyncClient(blobName)
                .upload(BinaryData.fromString(""))
                .toFuture()));
    }

    @Override
    public ListenableFuture<Void> deleteRecursively(List<URI> directories)
    {
        directories.forEach(this::verifyUri);
        if (isHierarchical) {
            return deleteGen2Recursively(directories);
        }
        return deleteBlobRecursively(directories);
    }

    private ListenableFuture<Void> deleteGen2Recursively(List<URI> directories)
    {
        DataLakePathDeleteOptions deleteRecursiveOptions = new DataLakePathDeleteOptions().setIsRecursive(true);
        ImmutableList.Builder<ListenableFuture<Void>> deleteFutures = ImmutableList.builder();
        for (URI dir : directories) {
            checkArgument(isDirectory(dir), "deleteGen2Recursively called on file uri %s", dir);
            String containerName = getContainerName(dir);
            String directoryPath = getPath(dir);

            DataLakeFileSystemAsyncClient fileSystemClient = dataLakeServiceAsyncClient.orElseThrow()
                    .getFileSystemAsyncClient(containerName);

            if (directoryPath.isEmpty()) {
                deleteFutures.add(toListenableFuture(fileSystemClient.listPaths()
                        .flatMap(pathItem -> {
                            if (pathItem.isDirectory()) {
                                return fileSystemClient.deleteDirectoryIfExistsWithResponse(pathItem.getName(), deleteRecursiveOptions).then();
                            }
                            return fileSystemClient.deleteFileIfExists(pathItem.getName()).then();
                        })
                        .then()
                        .toFuture()));
            }
            else {
                DataLakeDirectoryAsyncClient directoryClient = fileSystemClient.getDirectoryAsyncClient(directoryPath);
                deleteFutures.add(toListenableFuture(directoryClient.exists()
                        .flatMap(exists -> {
                            if (exists) {
                                return directoryClient.deleteIfExistsWithResponse(deleteRecursiveOptions).then();
                            }
                            return Mono.empty();
                        })
                        .toFuture()));
            }
        }
        return translateFailures(Futures.allAsList(deleteFutures.build()));
    }

    private ListenableFuture<Void> deleteBlobRecursively(List<URI> directories)
    {
        ImmutableMultimap.Builder<String, ListenableFuture<List<PagedResponse<BlobItem>>>> containerToListObjectsFuturesBuilder = ImmutableMultimap.builder();
        directories.forEach(dir -> containerToListObjectsFuturesBuilder.put(
                getContainerName(dir),
                listObjectsRecursively(dir)));
        Multimap<String, ListenableFuture<List<PagedResponse<BlobItem>>>> containerToListObjectsFutures = containerToListObjectsFuturesBuilder.build();

        ImmutableList.Builder<ListenableFuture<List<Void>>> deleteObjectsFutures = ImmutableList.builder();
        for (String containerName : containerToListObjectsFutures.keySet()) {
            BlobContainerAsyncClient blobContainerAsyncClient = blobServiceAsyncClient.getBlobContainerAsyncClient(containerName);
            deleteObjectsFutures.add(Futures.transformAsync(
                    Futures.allAsList(containerToListObjectsFutures.get(containerName)),
                    nestedPagedResponseList -> {
                        ImmutableList.Builder<String> blobUrls = ImmutableList.builder();
                        for (List<PagedResponse<BlobItem>> pagedResponseList : nestedPagedResponseList) {
                            for (PagedResponse<BlobItem> pagedResponse : pagedResponseList) {
                                pagedResponse.getValue().forEach(blobItem -> {
                                    blobUrls.add(blobContainerAsyncClient.getBlobAsyncClient(blobItem.getName()).getBlobUrl());
                                });
                            }
                        }
                        return deleteObjects(blobUrls.build());
                    },
                    directExecutor()));
        }

        return translateFailures(Futures.allAsList(deleteObjectsFutures.build()));
    }

    @Override
    public ListenableFuture<List<FileStatus>> listFilesRecursively(URI dir)
    {
        verifyUri(dir);
        if (isHierarchical) {
            return listGen2FilesRecursively(dir);
        }
        return listBlobFilesRecursively(dir);
    }

    private ListenableFuture<List<FileStatus>> listBlobFilesRecursively(URI dir)
    {
        return Futures.transform(listObjectsRecursively(dir), pagedResponseList -> {
            ImmutableList.Builder<FileStatus> fileStatuses = ImmutableList.builder();
            for (PagedResponse<BlobItem> pagedResponse : pagedResponseList) {
                for (BlobItem blobItem : pagedResponse.getValue()) {
                    if (!blobItem.isPrefix().equals(Boolean.TRUE)) {
                        URI uri;
                        try {
                            uri = new URI(dir.getScheme(), dir.getUserInfo(), dir.getHost(), -1, PATH_SEPARATOR + blobItem.getName(), null, dir.getFragment());
                        }
                        catch (URISyntaxException e) {
                            throw new IllegalArgumentException(e);
                        }
                        fileStatuses.add(new FileStatus(uri.toString(), blobItem.getProperties().getContentLength()));
                    }
                }
            }
            return fileStatuses.build();
        }, directExecutor());
    }

    private ListenableFuture<List<FileStatus>> listGen2FilesRecursively(URI dir)
    {
        checkArgument(isDirectory(dir), "listGen2FilesRecursively called on file uri %s", dir);

        String containerName = getContainerName(dir);
        String directoryPath = getPath(dir);

        DataLakeFileSystemAsyncClient fileSystemClient = dataLakeServiceAsyncClient.orElseThrow()
                .getFileSystemAsyncClient(containerName);

        if (directoryPath.isEmpty()) {
            return toListenableFuture(fileSystemClient.listPaths(new ListPathsOptions().setRecursive(true))
                    .filter(pathItem -> !pathItem.isDirectory())
                    .map(pathItem -> toFileStatus(dir, pathItem))
                    .collectList()
                    .toFuture());
        }

        DataLakeDirectoryAsyncClient directoryClient = fileSystemClient.getDirectoryAsyncClient(directoryPath);
        return toListenableFuture(directoryClient.exists()
                .<List<FileStatus>>flatMap(exists -> {
                    if (!exists) {
                        return Mono.just(List.of());
                    }
                    return directoryClient.listPaths(true, false, null)
                            .filter(pathItem -> !pathItem.isDirectory())
                            .map(pathItem -> toFileStatus(dir, pathItem))
                            .collectList()
                            .map(List::copyOf);
                })
                .toFuture());
    }

    private static FileStatus toFileStatus(URI dir, PathItem pathItem)
    {
        URI uri;
        try {
            uri = new URI(dir.getScheme(), dir.getUserInfo(), dir.getHost(), -1, PATH_SEPARATOR + pathItem.getName(), null, dir.getFragment());
        }
        catch (URISyntaxException e) {
            throw new IllegalArgumentException(e);
        }
        return new FileStatus(uri.toString(), pathItem.getContentLength());
    }

    @Override
    public int getWriteBufferSize()
    {
        return blockSize;
    }

    private void verifyUri(URI uri)
    {
        String uriString = uri.toString();
        checkArgument(
                baseDirectories.stream().anyMatch(baseDirectory -> uriString.startsWith(baseDirectory.toString())),
                "URI %s is not within any base directory %s",
                uri,
                baseDirectories);
    }

    @PreDestroy
    @Override
    public void close()
            throws IOException
    {}

    private ListenableFuture<List<PagedResponse<BlobItem>>> listObjectsRecursively(URI dir)
    {
        checkArgument(isDirectory(dir), "listObjectsRecursively called on file uri %s", dir);

        String containerName = getContainerName(dir);
        String directoryPath = getPath(dir);

        return toListenableFuture(blobServiceAsyncClient
                .getBlobContainerAsyncClient(containerName)
                .listBlobsByHierarchy(null, new ListBlobsOptions().setPrefix(directoryPath))
                .byPage()
                .collectList()
                .toFuture());
    }

    private ListenableFuture<List<Void>> deleteObjects(List<String> blobUrls)
    {
        BlobBatchAsyncClient blobBatchAsyncClient = new BlobBatchClientBuilder(blobServiceAsyncClient).buildAsyncClient();
        // deleteBlobs can delete at most 256 blobs at a time
        return Futures.allAsList(Lists.partition(blobUrls, 256).stream()
                .map(list -> toListenableFuture(blobBatchAsyncClient.deleteBlobs(list, DeleteSnapshotsOptionType.INCLUDE).then().toFuture()))
                .collect(toImmutableList()));
    }

    // URI format: abfs[s]://<container_name>@<account_name>.dfs.core.windows.net/<path>/<file_name>
    private static String getContainerName(URI uri)
    {
        return uri.getUserInfo();
    }

    private static String getPath(URI uri)
    {
        checkArgument(uri.isAbsolute(), "Uri is not absolute: %s", uri);
        String blobName = nullToEmpty(uri.getPath());
        if (blobName.startsWith(PATH_SEPARATOR)) {
            blobName = blobName.substring(PATH_SEPARATOR.length());
        }
        if (blobName.endsWith(PATH_SEPARATOR)) {
            blobName = blobName.substring(0, blobName.length() - PATH_SEPARATOR.length());
        }
        return blobName;
    }

    private static boolean isDirectory(URI uri)
    {
        return uri.toString().endsWith(PATH_SEPARATOR);
    }

    @ThreadSafe
    @VisibleForTesting
    static class AzureExchangeStorageReader
            implements ExchangeStorageReader
    {
        private static final int INSTANCE_SIZE = instanceSize(AzureExchangeStorageReader.class);

        private final BlobServiceAsyncClient blobServiceAsyncClient;
        @GuardedBy("this")
        private final Queue<ExchangeSourceFile> sourceFiles;
        private final int blockSize;
        private final int bufferSize;
        private final CounterMetricBuilder sourceFilesProcessedMetric;

        @GuardedBy("this")
        private ExchangeSourceFile currentFile;
        @GuardedBy("this")
        private long fileOffset;
        @GuardedBy("this")
        private long remainingBytes;
        @GuardedBy("this")
        private SliceInput activeSliceInput;
        @GuardedBy("this")
        private Prefetch nextPrefetch;
        @GuardedBy("this")
        private int sliceSize = -1;
        private volatile boolean closed;
        private volatile long bufferRetainedSize;
        private volatile ListenableFuture<Void> blocked = immediateVoidFuture();

        public AzureExchangeStorageReader(
                BlobServiceAsyncClient blobServiceAsyncClient,
                List<ExchangeSourceFile> sourceFiles,
                MetricsBuilder metricsBuilder,
                int blockSize,
                int maxPageStorageSize)
        {
            this.blobServiceAsyncClient = requireNonNull(blobServiceAsyncClient, "blobServiceAsyncClient is null");
            this.sourceFiles = new ArrayDeque<>(requireNonNull(sourceFiles, "sourceFiles is null"));
            requireNonNull(metricsBuilder, "metricsBuilder is null");
            sourceFilesProcessedMetric = metricsBuilder.getCounterMetric(SOURCE_FILES_PROCESSED);
            this.blockSize = blockSize;
            // Leave room for block alignment: even with an unused tail, a non-final buffer
            // holds at least one maximum-sized page, so no page needs more than two buffers.
            this.bufferSize = maxPageStorageSize + blockSize;

            remainingBytes = this.sourceFiles.stream().mapToLong(ExchangeSourceFile::getFileSize).sum();
            prefetch();
            releaseActiveBuffer();
        }

        @Override
        public synchronized Slice read()
                throws IOException
        {
            if (closed) {
                return null;
            }
            if (activeSliceInput == null) {
                if (!prefetchReady()) {
                    return null;
                }
                promotePrefetch();
            }

            if (sliceSize < 0) {
                if (activeSliceInput.available() >= Integer.BYTES) {
                    sliceSize = activeSliceInput.readInt();
                }
                else {
                    Slice header = readStraddlingSlice(Integer.BYTES);
                    if (header == null) {
                        return null;
                    }
                    sliceSize = header.getInt(0);
                }
                if (sliceSize < 0 || sliceSize > bufferSize - blockSize - Integer.BYTES) {
                    throw new IOException("Invalid exchange slice size: " + sliceSize);
                }
            }

            Slice data;
            if (activeSliceInput.available() >= sliceSize) {
                data = activeSliceInput.readSlice(sliceSize);
            }
            else {
                data = readStraddlingSlice(sliceSize);
                if (data == null) {
                    return null;
                }
            }
            sliceSize = -1;
            if (activeSliceInput.available() == 0) {
                releaseActiveBuffer();
            }
            return data;
        }

        @Override
        public ListenableFuture<Void> isBlocked()
        {
            // rely on FileSystemExchangeSource implementation to wrap with nonCancellationPropagating
            return blocked;
        }

        @Override
        public long getRetainedSize()
        {
            return INSTANCE_SIZE + bufferRetainedSize;
        }

        @Override
        public boolean isFinished()
        {
            return closed;
        }

        @Override
        public synchronized void close()
        {
            if (closed) {
                return;
            }
            closed = true;
            currentFile = null;
            sourceFiles.clear();
            activeSliceInput = null;
            bufferRetainedSize = 0;
            blocked = immediateVoidFuture();
            if (nextPrefetch != null) {
                Prefetch prefetch = nextPrefetch;
                nextPrefetch = null;
                // Cancel the individual requests even if the aggregate has already failed.
                prefetch.downloads().forEach(download -> download.cancel(true));
            }
        }

        @GuardedBy("this")
        private boolean prefetchReady()
                throws IOException
        {
            if (nextPrefetch == null) {
                throw new IOException("Unexpected end of exchange data");
            }
            ListenableFuture<Void> ready = nextPrefetch.ready();
            if (!ready.isDone()) {
                blocked = ready;
                return false;
            }
            try {
                getFutureValue(ready);
                return true;
            }
            catch (UncheckedIOException e) {
                throw e.getCause();
            }
            catch (RuntimeException e) {
                throw new IOException(e);
            }
        }

        @Nullable
        @GuardedBy("this")
        private Slice readStraddlingSlice(int length)
                throws IOException
        {
            if (!prefetchReady()) {
                return null;
            }
            int prefixLength = activeSliceInput.available();
            int suffixLength = length - prefixLength;
            if (nextPrefetch.input().available() < suffixLength) {
                throw new IOException("Unexpected end of exchange data");
            }

            Slice result;
            if (prefixLength == 0) {
                result = nextPrefetch.input().readSlice(length);
            }
            else {
                result = Slices.allocate(length);
                activeSliceInput.readBytes(result, 0, prefixLength);
                nextPrefetch.input().readBytes(result, prefixLength, suffixLength);
            }
            promotePrefetch();
            return result;
        }

        @GuardedBy("this")
        private void promotePrefetch()
        {
            // Release the old buffer before allocating the next one. Only the active buffer
            // and one prefetch are retained by the reader, even when a slice spans both.
            activeSliceInput = nextPrefetch.input();
            nextPrefetch = null;
            bufferRetainedSize = activeSliceInput.getRetainedSize();
            blocked = immediateVoidFuture();
            prefetch();
        }

        @GuardedBy("this")
        private void releaseActiveBuffer()
        {
            activeSliceInput = null;
            if (nextPrefetch == null) {
                close();
                return;
            }
            bufferRetainedSize = nextPrefetch.input().getRetainedSize();
            blocked = nextPrefetch.ready();
        }

        @GuardedBy("this")
        private void prefetch()
        {
            if (remainingBytes == 0) {
                return;
            }

            byte[] buffer = new byte[(int) min(bufferSize, remainingBytes)];
            int bufferFill = 0;
            List<ListenableFuture<Void>> downloads = new ArrayList<>();
            try {
                while (bufferFill < buffer.length) {
                    if (currentFile == null) {
                        currentFile = sourceFiles.remove();
                        fileOffset = 0;
                    }
                    long fileSize = currentFile.getFileSize();
                    if (fileOffset == fileSize) {
                        sourceFilesProcessedMetric.increment();
                        currentFile = null;
                        continue;
                    }

                    // Leave space unused rather than splitting a block into unaligned requests.
                    if (min(blockSize, fileSize - fileOffset) > buffer.length - bufferFill) {
                        break;
                    }
                    URI fileUri = currentFile.getFileUri();
                    BlockBlobAsyncClient client = blobServiceAsyncClient
                            .getBlobContainerAsyncClient(getContainerName(fileUri))
                            .getBlobAsyncClient(getPath(fileUri))
                            .getBlockBlobAsyncClient();
                    while (fileOffset < fileSize) {
                        int length = (int) min(blockSize, fileSize - fileOffset);
                        if (length > buffer.length - bufferFill) {
                            break;
                        }
                        downloads.add(download(client, fileUri, fileOffset, length, buffer, bufferFill));
                        bufferFill += length;
                        fileOffset += length;
                    }
                    if (fileOffset == fileSize) {
                        sourceFilesProcessedMetric.increment();
                        currentFile = null;
                    }
                }
            }
            catch (RuntimeException e) {
                downloads.forEach(download -> download.cancel(true));
                throw e;
            }
            remainingBytes -= bufferFill;
            SliceInput input = Slices.wrappedBuffer(buffer, 0, bufferFill).getInput();
            nextPrefetch = new Prefetch(input, asVoid(Futures.allAsList(downloads)), downloads);
            bufferRetainedSize += input.getRetainedSize();
        }

        private static ListenableFuture<Void> download(BlockBlobAsyncClient client, URI fileUri, long fileOffset, int length, byte[] buffer, int bufferOffset)
        {
            return FluentFuture.from(toListenableFuture(client.downloadStreamWithResponse(new BlobRange(fileOffset, (long) length), null, null, false).toFuture()))
                    .transformAsync(response -> toListenableFuture(response.getValue().collectList().toFuture()), directExecutor())
                    .<Void>transform(byteBuffers -> {
                        int offset = bufferOffset;
                        int end = bufferOffset + length;
                        for (ByteBuffer byteBuffer : byteBuffers) {
                            int readableBytes = byteBuffer.remaining();
                            checkState(readableBytes <= end - offset, "Too many bytes in Azure range response");
                            if (byteBuffer.hasArray()) {
                                arraycopy(byteBuffer.array(), byteBuffer.arrayOffset() + byteBuffer.position(), buffer, offset, readableBytes);
                            }
                            else {
                                byteBuffer.asReadOnlyBuffer().get(buffer, offset, readableBytes);
                            }
                            offset += readableBytes;
                        }
                        checkState(offset == end, "Incomplete Azure range response");
                        return null;
                    }, directExecutor())
                    .catching(RuntimeException.class, failure -> {
                        throw new UncheckedIOException(toReadFailure(failure, fileUri));
                    }, directExecutor());
        }

        private record Prefetch(SliceInput input, ListenableFuture<Void> ready, List<ListenableFuture<Void>> downloads) {}
    }

    @VisibleForTesting
    static IOException toReadFailure(RuntimeException failure, URI file)
    {
        for (Throwable throwable : getCausalChain(failure)) {
            if (throwable instanceof BlobStorageException blobStorageException && blobStorageException.getStatusCode() == HTTP_NOT_FOUND) {
                NoSuchFileException missingFile = new NoSuchFileException(file.toString());
                missingFile.initCause(failure);
                return missingFile;
            }
        }
        return new IOException(failure);
    }

    @NotThreadSafe
    private static class AzureExchangeStorageWriter
            implements ExchangeStorageWriter
    {
        private static final int INSTANCE_SIZE = instanceSize(AzureExchangeStorageWriter.class);

        private final BlockBlobAsyncClient blockBlobAsyncClient;
        private final int blockSize;

        private ListenableFuture<Void> directUploadFuture;
        private final List<ListenableFuture<Void>> multiPartUploadFutures = new ArrayList<>();
        private final List<String> blockIds = new ArrayList<>();
        private volatile boolean closed;

        public AzureExchangeStorageWriter(
                BlockBlobAsyncClient blockBlobAsyncClient,
                int blockSize)
        {
            this.blockBlobAsyncClient = requireNonNull(blockBlobAsyncClient, "blockBlobAsyncClient is null");
            this.blockSize = blockSize;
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
            if (slice.length() < blockSize && multiPartUploadFutures.isEmpty()) {
                directUploadFuture = translateFailures(toListenableFuture(blockBlobAsyncClient.upload(Flux.just(slice.toByteBuffer()), slice.length()).toFuture()));
                return directUploadFuture;
            }

            String blockId = Base64.getEncoder().encodeToString(UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
            ListenableFuture<Void> uploadFuture = toListenableFuture(blockBlobAsyncClient.stageBlock(blockId, Flux.just(slice.toByteBuffer()), slice.length()).toFuture());
            multiPartUploadFutures.add(uploadFuture);
            blockIds.add(blockId);
            return translateFailures(uploadFuture);
        }

        @Override
        public ListenableFuture<Void> finish()
        {
            if (closed) {
                return immediateVoidFuture();
            }

            if (multiPartUploadFutures.isEmpty()) {
                return requireNonNullElseGet(directUploadFuture, Futures::immediateVoidFuture);
            }

            ListenableFuture<Void> finishFuture = translateFailures(Futures.transformAsync(
                    Futures.allAsList(multiPartUploadFutures),
                    _ -> toListenableFuture(blockBlobAsyncClient.commitBlockList(blockIds).toFuture()),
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

            if (multiPartUploadFutures.isEmpty()) {
                if (directUploadFuture != null) {
                    directUploadFuture.cancel(true);
                }
                return immediateVoidFuture();
            }

            verify(directUploadFuture == null);
            multiPartUploadFutures.forEach(future -> future.cancel(true));

            // No explicit way to delete staged blocks; uncommitted blocks are automatically deleted after 7 days
            return immediateVoidFuture();
        }

        @Override
        public long getRetainedSize()
        {
            return INSTANCE_SIZE + estimatedSizeOf(blockIds, SizeOf::estimatedSizeOf);
        }
    }
}
