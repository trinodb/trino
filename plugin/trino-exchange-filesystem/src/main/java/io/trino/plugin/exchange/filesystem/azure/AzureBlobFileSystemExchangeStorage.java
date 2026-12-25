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
import com.google.inject.Inject;
import io.airlift.slice.SizeOf;
import io.airlift.slice.Slice;
import io.trino.annotation.NotThreadSafe;
import io.trino.plugin.exchange.filesystem.BufferSubscriber;
import io.trino.plugin.exchange.filesystem.BufferedExchangeStorageReader;
import io.trino.plugin.exchange.filesystem.ExchangeSourceFile;
import io.trino.plugin.exchange.filesystem.ExchangeStorageReader;
import io.trino.plugin.exchange.filesystem.ExchangeStorageWriter;
import io.trino.plugin.exchange.filesystem.FileStatus;
import io.trino.plugin.exchange.filesystem.FileSystemExchangeConfig;
import io.trino.plugin.exchange.filesystem.FileSystemExchangeStorage;
import io.trino.plugin.exchange.filesystem.MetricsBuilder;
import jakarta.annotation.PreDestroy;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.resources.ConnectionProvider;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Strings.nullToEmpty;
import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.plugin.exchange.filesystem.FileSystemExchangeFutures.translateFailures;
import static io.trino.plugin.exchange.filesystem.FileSystemExchangeManager.PATH_SEPARATOR;
import static java.lang.Math.toIntExact;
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
        return createBufferedReader(blobServiceAsyncClient, sourceFiles, metricsBuilder, blockSize, maxPageStorageSize);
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

    @Override
    public ListenableFuture<List<URI>> listDirectories(URI dir)
    {
        verifyUri(dir);
        if (isHierarchical) {
            return listGen2Directories(dir);
        }
        return listBlobDirectories(dir);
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

    private ListenableFuture<List<URI>> listBlobDirectories(URI dir)
    {
        checkArgument(isDirectory(dir), "listBlobDirectories called on file uri %s", dir);

        String containerName = getContainerName(dir);
        String directoryPath = getPath(dir);
        String prefix = directoryPath.isEmpty() ? null : directoryPath + PATH_SEPARATOR;

        return Futures.transform(
                toListenableFuture(blobServiceAsyncClient
                        .getBlobContainerAsyncClient(containerName)
                        .listBlobsByHierarchy(PATH_SEPARATOR, new ListBlobsOptions().setPrefix(prefix))
                        .byPage()
                        .collectList()
                        .toFuture()),
                pagedResponseList -> {
                    ImmutableList.Builder<URI> directories = ImmutableList.builder();
                    for (PagedResponse<BlobItem> pagedResponse : pagedResponseList) {
                        for (BlobItem blobItem : pagedResponse.getValue()) {
                            if (Boolean.TRUE.equals(blobItem.isPrefix())) {
                                directories.add(buildDirectoryUri(dir, blobItem.getName()));
                            }
                        }
                    }
                    return directories.build();
                },
                directExecutor());
    }

    private ListenableFuture<List<URI>> listGen2Directories(URI dir)
    {
        checkArgument(isDirectory(dir), "listGen2Directories called on file uri %s", dir);

        String containerName = getContainerName(dir);
        String directoryPath = getPath(dir);

        DataLakeFileSystemAsyncClient fileSystemClient = dataLakeServiceAsyncClient.orElseThrow()
                .getFileSystemAsyncClient(containerName);

        if (directoryPath.isEmpty()) {
            return toListenableFuture(fileSystemClient.listPaths(new ListPathsOptions().setRecursive(false))
                    .filter(PathItem::isDirectory)
                    .map(pathItem -> buildDirectoryUri(dir, pathItem.getName()))
                    .collectList()
                    .toFuture());
        }

        DataLakeDirectoryAsyncClient directoryClient = fileSystemClient.getDirectoryAsyncClient(directoryPath);
        return toListenableFuture(directoryClient.exists()
                .<List<URI>>flatMap(exists -> {
                    if (!exists) {
                        return Mono.just(List.of());
                    }
                    return directoryClient.listPaths(false, false, null)
                            .filter(PathItem::isDirectory)
                            .map(pathItem -> buildDirectoryUri(dir, pathItem.getName()))
                            .collectList()
                            .map(List::copyOf);
                })
                .toFuture());
    }

    private static URI buildDirectoryUri(URI dir, String name)
    {
        String normalizedName = name.endsWith(PATH_SEPARATOR) ? name : name + PATH_SEPARATOR;
        try {
            return new URI(dir.getScheme(), dir.getUserInfo(), dir.getHost(), -1, PATH_SEPARATOR + normalizedName, null, dir.getFragment());
        }
        catch (URISyntaxException e) {
            throw new IllegalArgumentException(e);
        }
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

    @VisibleForTesting
    static ExchangeStorageReader createBufferedReader(
            BlobServiceAsyncClient blobServiceAsyncClient,
            List<ExchangeSourceFile> sourceFiles,
            MetricsBuilder metricsBuilder,
            int blockSize,
            int maxPageStorageSize)
    {
        return new BufferedExchangeStorageReader(fileUri -> {
            BlockBlobAsyncClient client = blobServiceAsyncClient
                    .getBlobContainerAsyncClient(getContainerName(fileUri))
                    .getBlobAsyncClient(getPath(fileUri))
                    .getBlockBlobAsyncClient();
            return (fileOffset, length, buffer, bufferOffset) -> download(client, fileUri, fileOffset, length, buffer, bufferOffset);
        }, sourceFiles, metricsBuilder, blockSize, maxPageStorageSize);
    }

    private static ListenableFuture<Void> download(BlockBlobAsyncClient client, URI fileUri, long fileOffset, int length, byte[] buffer, int bufferOffset)
    {
        return FluentFuture.from(toListenableFuture(client.downloadStreamWithResponse(new BlobRange(fileOffset, (long) length), null, null, false).toFuture()))
                .transformAsync(response -> {
                    CompletableFuture<Void> written = new CompletableFuture<>();
                    response.getValue().subscribe(new BufferSubscriber(buffer, bufferOffset, length, written));
                    return toListenableFuture(written);
                }, directExecutor())
                .catching(RuntimeException.class, failure -> {
                    throw new UncheckedIOException(toReadFailure(failure, fileUri));
                }, directExecutor());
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
