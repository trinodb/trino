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
package io.trino.filesystem.azure;

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpPipelineCallContext;
import com.azure.core.http.HttpPipelineNextPolicy;
import com.azure.core.http.HttpPipelinePosition;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.core.http.policy.HttpPipelinePolicy;
import com.azure.core.http.rest.PagedIterable;
import com.azure.core.http.rest.Response;
import com.azure.core.util.ClientOptions;
import com.azure.core.util.TracingOptions;
import com.azure.core.util.UrlBuilder;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.models.ListBlobsOptions;
import com.azure.storage.blob.models.UserDelegationKey;
import com.azure.storage.blob.sas.BlobSasPermission;
import com.azure.storage.blob.sas.BlobServiceSasSignatureValues;
import com.azure.storage.common.sas.SasProtocol;
import com.azure.storage.file.datalake.DataLakeDirectoryClient;
import com.azure.storage.file.datalake.DataLakeFileClient;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.DataLakePathClient;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import com.azure.storage.file.datalake.DataLakeServiceClientBuilder;
import com.azure.storage.file.datalake.models.DataLakeRequestConditions;
import com.azure.storage.file.datalake.models.DataLakeStorageException;
import com.azure.storage.file.datalake.models.ListPathsOptions;
import com.azure.storage.file.datalake.models.PathInfo;
import com.azure.storage.file.datalake.models.PathItem;
import com.azure.storage.file.datalake.models.PathProperties;
import com.azure.storage.file.datalake.options.DataLakePathDeleteOptions;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.CharMatcher;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.concurrent.AsyncSemaphore;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.context.Context;
import io.trino.filesystem.EmulatedListFilesStartingFromIterator;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.UriLocation;
import io.trino.filesystem.encryption.EncryptionKey;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;

import static com.azure.core.http.HttpPipelinePosition.PER_CALL;
import static com.azure.storage.common.implementation.Constants.HeaderConstants.ETAG_WILDCARD;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.partition;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static io.trino.filesystem.TrinoFileSystem.checkStartingFrom;
import static io.trino.filesystem.azure.AzureUtils.blobCustomerProvidedKey;
import static io.trino.filesystem.azure.AzureUtils.encodedKey;
import static io.trino.filesystem.azure.AzureUtils.handleAzureException;
import static io.trino.filesystem.azure.AzureUtils.isPathNotFoundForProperties;
import static io.trino.filesystem.azure.AzureUtils.isRetryable;
import static io.trino.filesystem.azure.AzureUtils.keySha256Checksum;
import static io.trino.filesystem.azure.AzureUtils.lakeCustomerProvidedKey;
import static java.lang.Math.toIntExact;
import static java.time.temporal.ChronoUnit.MILLIS;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.UUID.randomUUID;
import static java.util.function.Predicate.not;

public class AzureFileSystem
        implements TrinoFileSystem
{
    @VisibleForTesting
    static final int DELETE_MAX_CONCURRENCY = 64;
    @VisibleForTesting
    static final int DELETE_BATCH_SIZE = 1_024;

    private final HttpClient httpClient;
    private final HttpPipelinePolicy concurrencyPolicy;
    private final ExecutorService uploadExecutor;
    private final TracingOptions tracingOptions;
    private final AzureAuth azureAuth;
    // endpoint validates user locations; serviceEndpoint optionally routes requests to a compatible backend.
    private final String endpoint;
    private final Optional<URI> serviceEndpoint;
    private final int readBlockSizeBytes;
    private final long writeBlockSizeBytes;
    private final int maxWriteConcurrency;
    private final long maxSingleUploadSizeBytes;
    private final boolean multipartWriteEnabled;
    private final AzureUserDelegationKeys userDelegationKeys;
    private final AzureHierarchicalNamespaceCache hierarchicalNamespaceCache;

    public AzureFileSystem(
            HttpClient httpClient,
            HttpPipelinePolicy concurrencyPolicy,
            ExecutorService uploadExecutor,
            TracingOptions tracingOptions,
            AzureAuth azureAuth,
            String endpoint,
            Optional<URI> serviceEndpoint,
            DataSize readBlockSize,
            DataSize writeBlockSize,
            int maxWriteConcurrency,
            DataSize maxSingleUploadSize,
            boolean multipartWriteEnabled,
            AzureUserDelegationKeys userDelegationKeys,
            AzureHierarchicalNamespaceCache hierarchicalNamespaceCache)
    {
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.concurrencyPolicy = requireNonNull(concurrencyPolicy, "concurrencyPolicy is null");
        this.uploadExecutor = requireNonNull(uploadExecutor, "uploadExecutor is null");
        this.tracingOptions = requireNonNull(tracingOptions, "tracingOptions is null");
        this.azureAuth = requireNonNull(azureAuth, "azureAuth is null");
        this.endpoint = requireNonNull(endpoint, "endpoint is null");
        this.serviceEndpoint = requireNonNull(serviceEndpoint, "serviceEndpoint is null");
        this.readBlockSizeBytes = toIntExact(readBlockSize.toBytes());
        this.writeBlockSizeBytes = writeBlockSize.toBytes();
        checkArgument(maxWriteConcurrency >= 0, "maxWriteConcurrency is negative");
        this.maxWriteConcurrency = maxWriteConcurrency;
        this.maxSingleUploadSizeBytes = maxSingleUploadSize.toBytes();
        this.multipartWriteEnabled = multipartWriteEnabled;
        this.userDelegationKeys = requireNonNull(userDelegationKeys, "userDelegationKeys is null");
        this.hierarchicalNamespaceCache = requireNonNull(hierarchicalNamespaceCache, "hierarchicalNamespaceCache is null");
    }

    @Override
    public TrinoInputFile newInputFile(Location location)
    {
        AzureLocation azureLocation = new AzureLocation(location);
        BlobClient client = createBlobClient(azureLocation, Optional.empty());
        return new AzureInputFile(azureLocation, OptionalLong.empty(), Optional.empty(), client, readBlockSizeBytes);
    }

    @Override
    public TrinoInputFile newEncryptedInputFile(Location location, EncryptionKey key)
    {
        AzureLocation azureLocation = new AzureLocation(location);
        BlobClient client = createBlobClient(azureLocation, Optional.of(key));
        return new AzureInputFile(azureLocation, OptionalLong.empty(), Optional.empty(), client, readBlockSizeBytes);
    }

    @Override
    public TrinoInputFile newInputFile(Location location, long length)
    {
        AzureLocation azureLocation = new AzureLocation(location);
        BlobClient client = createBlobClient(azureLocation, Optional.empty());
        return new AzureInputFile(azureLocation, OptionalLong.of(length), Optional.empty(), client, readBlockSizeBytes);
    }

    @Override
    public TrinoInputFile newEncryptedInputFile(Location location, long length, EncryptionKey key)
    {
        AzureLocation azureLocation = new AzureLocation(location);
        BlobClient client = createBlobClient(azureLocation, Optional.of(key));
        return new AzureInputFile(azureLocation, OptionalLong.of(length), Optional.empty(), client, readBlockSizeBytes);
    }

    @Override
    public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
    {
        AzureLocation azureLocation = new AzureLocation(location);
        BlobClient client = createBlobClient(azureLocation, Optional.empty());
        return new AzureInputFile(azureLocation, OptionalLong.of(length), Optional.of(lastModified), client, readBlockSizeBytes);
    }

    @Override
    public TrinoInputFile newEncryptedInputFile(Location location, long length, Instant lastModified, EncryptionKey key)
    {
        AzureLocation azureLocation = new AzureLocation(location);
        BlobClient client = createBlobClient(azureLocation, Optional.of(key));
        return new AzureInputFile(azureLocation, OptionalLong.of(length), Optional.of(lastModified), client, readBlockSizeBytes);
    }

    @Override
    public TrinoOutputFile newOutputFile(Location location)
    {
        AzureLocation azureLocation = new AzureLocation(location);
        BlobClient client = createBlobClient(azureLocation, Optional.empty());
        return new AzureOutputFile(azureLocation, client, uploadExecutor, writeBlockSizeBytes, maxWriteConcurrency, maxSingleUploadSizeBytes, multipartWriteEnabled);
    }

    @Override
    public TrinoOutputFile newEncryptedOutputFile(Location location, EncryptionKey key)
    {
        AzureLocation azureLocation = new AzureLocation(location);
        BlobClient client = createBlobClient(azureLocation, Optional.of(key));
        return new AzureOutputFile(azureLocation, client, uploadExecutor, writeBlockSizeBytes, maxWriteConcurrency, maxSingleUploadSizeBytes, multipartWriteEnabled);
    }

    @Override
    public void deleteFile(Location location)
            throws IOException
    {
        location.verifyValidFileLocation();
        AzureLocation azureLocation = new AzureLocation(location);
        BlobClient client = createBlobClient(azureLocation, Optional.empty());
        try {
            client.deleteIfExists();
        }
        catch (RuntimeException e) {
            throw handleAzureException(e, "deleting file", azureLocation);
        }
    }

    @Override
    public void deleteFiles(Collection<Location> locations)
            throws IOException
    {
        if (locations.isEmpty()) {
            return;
        }
        if (locations.size() == 1) {
            deleteFile(locations.iterator().next());
            return;
        }

        Map<ContainerKey, BlobContainerAsyncClient> containerClients = new HashMap<>();
        List<DeleteTarget> targets = new ArrayList<>(locations.size());
        for (Location location : locations) {
            location.verifyValidFileLocation();
            AzureLocation azureLocation = new AzureLocation(location);
            String endpointUrl = blobEndpoint(azureLocation);
            BlobContainerAsyncClient containerClient = containerClients.computeIfAbsent(
                    new ContainerKey(endpointUrl, azureLocation.container()),
                    _ -> createBlobContainerAsyncClient(azureLocation, Optional.empty()));
            targets.add(new DeleteTarget(azureLocation.toString(), azureLocation.path(), containerClient));
        }

        deleteTargets(targets);
    }

    private void deleteTargets(List<DeleteTarget> targets)
            throws IOException
    {
        Executor deleteExecutor = Context.current().wrap(uploadExecutor);
        ListenableFuture<List<Optional<DeleteFailure>>> deleteFuture = AsyncSemaphore.processAll(
                targets,
                target -> {
                    try {
                        return toListenableFuture(
                                target.containerClient().getBlobAsyncClient(target.blobName())
                                        .deleteIfExists()
                                        .thenReturn(Optional.<DeleteFailure>empty())
                                        .onErrorResume(Exception.class, error -> Mono.just(Optional.of(new DeleteFailure(target.location(), error))))
                                        .toFuture());
                    }
                    catch (RuntimeException e) {
                        return immediateFuture(Optional.of(new DeleteFailure(target.location(), e)));
                    }
                },
                DELETE_MAX_CONCURRENCY,
                deleteExecutor);

        Map<String, String> failures = new LinkedHashMap<>();
        boolean retryable = false;
        try {
            for (Optional<DeleteFailure> result : deleteFuture.get()) {
                if (result.isPresent()) {
                    DeleteFailure failure = result.orElseThrow();
                    failures.put(failure.location(), failure.message());
                    retryable |= failure.retryable();
                }
            }
        }
        catch (InterruptedException _) {
            deleteFuture.cancel(true);
            Thread.currentThread().interrupt();
            throw new InterruptedIOException();
        }
        catch (ExecutionException e) {
            throw new IOException("Failed to delete files", e.getCause());
        }

        if (!failures.isEmpty()) {
            String message = "Failed to delete one or more files: " + failures;
            if (retryable) {
                throw new IOException(message);
            }
            throw new TrinoFileSystemException(message);
        }
    }

    @Override
    public void deleteDirectory(Location location)
            throws IOException
    {
        AzureLocation azureLocation = new AzureLocation(location);
        boolean hierarchicalNamespaceEnabled = isHierarchicalNamespaceEnabled(azureLocation);
        try {
            if (hierarchicalNamespaceEnabled) {
                deleteGen2Directory(azureLocation);
            }
            else {
                deleteBlobDirectory(azureLocation);
            }
        }
        catch (RuntimeException e) {
            throw handleAzureException(e, "deleting directory", azureLocation);
        }
    }

    private void deleteGen2Directory(AzureLocation location)
            throws IOException
    {
        DataLakeFileSystemClient fileSystemClient = createFileSystemClient(location, Optional.empty());
        DataLakePathDeleteOptions deleteRecursiveOptions = new DataLakePathDeleteOptions().setIsRecursive(true);
        if (location.path().isEmpty()) {
            for (PathItem pathItem : fileSystemClient.listPaths()) {
                if (pathItem.isDirectory()) {
                    fileSystemClient.deleteDirectoryIfExistsWithResponse(pathItem.getName(), deleteRecursiveOptions, null, null);
                }
                else {
                    fileSystemClient.deleteFileIfExists(pathItem.getName());
                }
            }
        }
        else {
            DataLakeDirectoryClient directoryClient = createDirectoryClient(fileSystemClient, location.path());
            Optional<PathProperties> properties = pathPropertiesIfExists(directoryClient);
            if (properties.isPresent()) {
                if (!properties.orElseThrow().isDirectory()) {
                    throw new TrinoFileSystemException("Location is not a directory: " + location);
                }
                directoryClient.deleteIfExistsWithResponse(deleteRecursiveOptions, null, null);
            }
        }
    }

    private void deleteBlobDirectory(AzureLocation location)
            throws IOException
    {
        BlobContainerClient blobContainerClient = createBlobContainerClient(location, Optional.empty());
        BlobContainerAsyncClient blobContainerAsyncClient = null;
        String baseLocation = location.baseLocation().toString();
        PagedIterable<BlobItem> blobItems = blobContainerClient.listBlobs(new ListBlobsOptions().setPrefix(location.directoryPath()), null);
        for (List<BlobItem> batch : partition(blobItems, DELETE_BATCH_SIZE)) {
            if (blobContainerAsyncClient == null) {
                blobContainerAsyncClient = createBlobContainerAsyncClient(location, Optional.empty());
            }
            List<DeleteTarget> targets = new ArrayList<>(batch.size());
            for (BlobItem item : batch) {
                targets.add(new DeleteTarget(baseLocation + item.getName(), item.getName(), blobContainerAsyncClient));
            }
            deleteTargets(targets);
        }
    }

    @Override
    public void renameFile(Location source, Location target)
            throws IOException
    {
        source.verifyValidFileLocation();
        target.verifyValidFileLocation();

        AzureLocation sourceLocation = new AzureLocation(source);
        AzureLocation targetLocation = new AzureLocation(target);
        if (!sourceLocation.account().equals(targetLocation.account())) {
            throw new TrinoFileSystemException("Cannot rename across storage accounts");
        }
        if (!Objects.equals(sourceLocation.container(), targetLocation.container())) {
            throw new TrinoFileSystemException("Cannot rename across storage account containers");
        }

        // DFS rename file works with all storage types
        renameGen2File(sourceLocation, targetLocation);
    }

    private void renameGen2File(AzureLocation source, AzureLocation target)
            throws IOException
    {
        try {
            DataLakeFileSystemClient fileSystemClient = createFileSystemClient(source, Optional.empty());
            DataLakeFileClient dataLakeFileClient = createFileClient(fileSystemClient, source.path());
            if (dataLakeFileClient.getProperties().isDirectory()) {
                throw new TrinoFileSystemException("Rename file from %s to %s, source is a directory".formatted(source, target));
            }

            createDirectoryIfNotExists(fileSystemClient, target.location().parentDirectory().path());
            dataLakeFileClient.renameWithResponse(
                    null,
                    target.path(),
                    null,
                    new DataLakeRequestConditions().setIfNoneMatch(ETAG_WILDCARD),
                    null,
                    null);
        }
        catch (RuntimeException e) {
            throw new IOException("Rename file from %s to %s failed".formatted(source, target), e);
        }
    }

    @Override
    public FileIterator listFiles(Location location)
            throws IOException
    {
        AzureLocation azureLocation = new AzureLocation(location);
        // blob API returns directories as blobs, so it cannot be used when Gen2 is enabled
        boolean hierarchicalNamespaceEnabled = isHierarchicalNamespaceEnabled(azureLocation);
        try {
            return hierarchicalNamespaceEnabled
                    ? listGen2Files(azureLocation, Optional.empty())
                    : listBlobFiles(azureLocation, Optional.empty());
        }
        catch (RuntimeException e) {
            throw handleAzureException(e, "listing files", azureLocation);
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>On ADLS Gen2 (hierarchical namespace) the native recursive listing returns results in a
     * depth-first order that does not match the lexicographic ordering required by this API, so
     * the server-side {@code startFrom} cursor cannot be used directly. This implementation
     * instead sends a conservative lower bound (truncating {@code startingFrom} at the first
     * character {@code <= '/'}) and applies a client-side filter over the results. This preserves
     * correctness while typically still allowing the server to skip a large portion of the
     * directory. On flat-namespace (blob) storage the native cursor is used directly.
     */
    @Override
    public FileIterator listFilesStartingFrom(Location location, String startingFrom)
            throws IOException
    {
        checkStartingFrom(startingFrom);
        if (startingFrom.isEmpty()) {
            return listFiles(location);
        }

        AzureLocation azureLocation = new AzureLocation(location);
        boolean hierarchicalNamespaceEnabled = isHierarchicalNamespaceEnabled(azureLocation);
        try {
            return hierarchicalNamespaceEnabled
                    ? listGen2Files(azureLocation, Optional.of(startingFrom))
                    : listBlobFiles(azureLocation, Optional.of(startingFrom));
        }
        catch (RuntimeException e) {
            throw handleAzureException(e, "listing files", azureLocation);
        }
    }

    private FileIterator listGen2Files(AzureLocation location, Optional<String> startingFrom)
            throws IOException
    {
        DataLakeFileSystemClient fileSystemClient = createFileSystemClient(location, Optional.empty());
        ListPathsOptions options = new ListPathsOptions().setRecursive(true);

        // In ADLS Gen2 recursive listing, startFrom does not implement the same lexicographic ordering as required by
        // listFilesStartingFrom. Use a conservative server-side lower bound (truncating startingFrom), then filter client-side
        startingFrom.map(AzureFileSystem::startingFromLowerBound)
                .filter(not(String::isEmpty))
                .ifPresent(options::setStartFrom);

        PagedIterable<PathItem> pathItems;
        if (location.path().isEmpty()) {
            pathItems = fileSystemClient.listPaths(options, null);
        }
        else {
            DataLakeDirectoryClient directoryClient = createDirectoryClient(fileSystemClient, location.path());
            Optional<PathProperties> properties = pathPropertiesIfExists(directoryClient);
            if (properties.isEmpty()) {
                return FileIterator.empty();
            }
            if (!properties.orElseThrow().isDirectory()) {
                throw new TrinoFileSystemException("Location is not a directory: " + location);
            }

            pathItems = directoryClient.listPaths(options, null, null);
        }
        FileIterator iterator = new AzureDataLakeFileIterator(
                location,
                pathItems.stream()
                        .filter(not(PathItem::isDirectory))
                        .iterator());
        if (startingFrom.isPresent()) {
            return new EmulatedListFilesStartingFromIterator(iterator, location.location(), startingFrom.orElseThrow());
        }
        return iterator;
    }

    private FileIterator listBlobFiles(AzureLocation location, Optional<String> startingFrom)
    {
        String directoryPath = location.directoryPath();
        ListBlobsOptions options = new ListBlobsOptions().setPrefix(directoryPath);
        startingFrom.ifPresent(startFrom -> options.setStartFrom(directoryPath.concat(startFrom)));

        PagedIterable<BlobItem> blobItems = createBlobContainerClient(location, Optional.empty()).listBlobs(options, null);
        return new AzureBlobFileIterator(location, blobItems.iterator());
    }

    @Override
    public Optional<Boolean> directoryExists(Location location)
            throws IOException
    {
        AzureLocation azureLocation = new AzureLocation(location);
        if (location.path().isEmpty()) {
            return Optional.of(true);
        }
        if (!isHierarchicalNamespaceEnabled(azureLocation)) {
            if (listFiles(location).hasNext()) {
                return Optional.of(true);
            }
            return Optional.empty();
        }

        try {
            DataLakeFileSystemClient fileSystemClient = createFileSystemClient(azureLocation, Optional.empty());
            DataLakeFileClient fileClient = createFileClient(fileSystemClient, azureLocation.path());
            return Optional.of(pathPropertiesIfExists(fileClient)
                    .map(PathProperties::isDirectory)
                    .orElse(false));
        }
        catch (RuntimeException e) {
            throw handleAzureException(e, "checking directory existence", azureLocation);
        }
    }

    @Override
    public void createDirectory(Location location)
            throws IOException
    {
        AzureLocation azureLocation = new AzureLocation(location);
        if (!isHierarchicalNamespaceEnabled(azureLocation)) {
            return;
        }
        try {
            DataLakeFileSystemClient fileSystemClient = createFileSystemClient(azureLocation, Optional.empty());
            DataLakeDirectoryClient directoryClient = createDirectoryClient(fileSystemClient, azureLocation.path());
            Response<PathInfo> response = directoryClient.createIfNotExistsWithResponse(null, null, null);
            if (response.getStatusCode() == 409 && !directoryClient.getProperties().isDirectory()) {
                throw new TrinoFileSystemException("Location is not a directory: " + azureLocation);
            }
        }
        catch (RuntimeException e) {
            throw handleAzureException(e, "creating directory", azureLocation);
        }
    }

    @Override
    public void renameDirectory(Location source, Location target)
            throws IOException
    {
        AzureLocation sourceLocation = new AzureLocation(source);
        AzureLocation targetLocation = new AzureLocation(target);
        if (!sourceLocation.account().equals(targetLocation.account())) {
            throw new TrinoFileSystemException("Cannot rename across storage accounts");
        }
        if (!Objects.equals(sourceLocation.container(), targetLocation.container())) {
            throw new TrinoFileSystemException("Cannot rename across storage account containers");
        }
        if (!isHierarchicalNamespaceEnabled(sourceLocation)) {
            throw new TrinoFileSystemException("Azure non-hierarchical does not support directory renames");
        }
        if (sourceLocation.path().isEmpty() || targetLocation.path().isEmpty()) {
            throw new TrinoFileSystemException("Cannot rename %s to %s".formatted(source, target));
        }

        try {
            DataLakeFileSystemClient fileSystemClient = createFileSystemClient(sourceLocation, Optional.empty());
            DataLakeDirectoryClient directoryClient = createDirectoryClient(fileSystemClient, sourceLocation.path());
            Optional<PathProperties> properties = pathPropertiesIfExists(directoryClient);
            if (properties.isEmpty()) {
                throw new TrinoFileSystemException("Source directory does not exist: " + source);
            }
            if (!properties.orElseThrow().isDirectory()) {
                throw new TrinoFileSystemException("Source is not a directory: " + source);
            }
            directoryClient.rename(null, targetLocation.path());
        }
        catch (RuntimeException e) {
            throw new IOException("Rename directory from %s to %s failed".formatted(source, target), e);
        }
    }

    @Override
    public Set<Location> listDirectories(Location location)
            throws IOException
    {
        AzureLocation azureLocation = new AzureLocation(location);
        // blob API returns directories as blobs, so it cannot be used when Gen2 is enabled
        boolean hierarchicalNamespaceEnabled = isHierarchicalNamespaceEnabled(azureLocation);
        try {
            return hierarchicalNamespaceEnabled
                    ? listGen2Directories(azureLocation)
                    : listBlobDirectories(azureLocation);
        }
        catch (RuntimeException e) {
            throw handleAzureException(e, "listing files", azureLocation);
        }
    }

    @Override
    public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
            throws IOException
    {
        AzureLocation azureLocation = new AzureLocation(targetPath);
        if (!isHierarchicalNamespaceEnabled(azureLocation)) {
            return Optional.empty();
        }

        // allow for absolute or relative temporary prefix
        Location temporary;
        if (temporaryPrefix.startsWith("/")) {
            String prefix = temporaryPrefix;
            while (prefix.startsWith("/")) {
                prefix = prefix.substring(1);
            }
            temporary = azureLocation.baseLocation().appendPath(prefix);
        }
        else {
            temporary = targetPath.appendPath(temporaryPrefix);
        }

        temporary = temporary.appendPath(randomUUID().toString());

        createDirectory(temporary);
        return Optional.of(temporary);
    }

    @Override
    public Optional<UriLocation> preSignedUri(Location location, Duration ttl)
            throws IOException
    {
        return switch (azureAuth) {
            case AzureAuthOauth _, AzureAuthDefault _ -> oauth2PresignedUri(location, ttl, Optional.empty());
            case AzureAuthAccessKey _ -> accessKeyPresignedUri(location, ttl, Optional.empty());
            default -> throw new UnsupportedOperationException("Unsupported azure auth: " + azureAuth);
        };
    }

    @Override
    public Optional<UriLocation> encryptedPreSignedUri(Location location, Duration ttl, EncryptionKey key)
            throws IOException
    {
        return switch (azureAuth) {
            case AzureAuthOauth _, AzureAuthDefault _ -> oauth2PresignedUri(location, ttl, Optional.of(key));
            case AzureAuthAccessKey _ -> accessKeyPresignedUri(location, ttl, Optional.of(key));
            default -> throw new UnsupportedOperationException("Unsupported azure auth: " + azureAuth);
        };
    }

    private Optional<UriLocation> oauth2PresignedUri(Location location, Duration ttl, Optional<EncryptionKey> key)
            throws IOException
    {
        AzureLocation azureLocation = new AzureLocation(location);
        String blobEndpoint = blobEndpoint(azureLocation);

        OffsetDateTime startTime = userDelegationKeys.now();
        OffsetDateTime expiryTime = startTime.plus(ttl.toMillis(), MILLIS);
        UserDelegationKey userDelegationKey;
        try {
            userDelegationKey = userDelegationKeys.userDelegationKey(
                    blobEndpoint,
                    startTime,
                    expiryTime,
                    (keyStart, keyExpiry) -> createBlobContainerClient(azureLocation, Optional.empty())
                            .getServiceClient()
                            .getUserDelegationKey(keyStart, keyExpiry));
        }
        catch (RuntimeException e) {
            throw handleAzureException(e, "generating pre-signed URI for", azureLocation);
        }

        BlobSasPermission blobSasPermission = new BlobSasPermission()
                .setReadPermission(true);

        BlobServiceSasSignatureValues sasValues = new BlobServiceSasSignatureValues(expiryTime, blobSasPermission)
                .setStartTime(startTime)
                .setProtocol(SasProtocol.HTTPS_ONLY);

        BlobClient blobClient = createBlobClient(azureLocation, key);
        String sasToken = blobClient.generateUserDelegationSas(sasValues, userDelegationKey);
        try {
            return Optional.of(new UriLocation(URI.create(blobClient.getBlobUrl() + "?" + sasToken), preSignedHeaders(key)));
        }
        catch (Exception e) {
            throw new IOException("Failed to generate pre-signed URI", e);
        }
    }

    private Optional<UriLocation> accessKeyPresignedUri(Location location, Duration ttl, Optional<EncryptionKey> key)
            throws IOException
    {
        AzureLocation azureLocation = new AzureLocation(location);
        BlobClient client = createBlobClient(azureLocation, key);
        BlobSasPermission blobSasPermission = new BlobSasPermission()
                .setReadPermission(true);

        OffsetDateTime startTime = userDelegationKeys.now();
        OffsetDateTime expiryTime = startTime.plus(ttl.toMillis(), MILLIS);

        BlobServiceSasSignatureValues values = new BlobServiceSasSignatureValues(expiryTime, blobSasPermission)
                .setStartTime(startTime)
                .setExpiryTime(expiryTime)
                .setPermissions(blobSasPermission);

        try {
            return Optional.of(new UriLocation(URI.create(client.getBlobUrl() + "?" + client.generateSas(values)), preSignedHeaders(key)));
        }
        catch (Exception e) {
            throw new IOException("Failed to generate pre-signed URI", e);
        }
    }

    private static Map<String, List<String>> preSignedHeaders(Optional<EncryptionKey> key)
    {
        if (key.isEmpty()) {
            return ImmutableMap.of();
        }

        EncryptionKey encryption = key.get();
        ImmutableMap.Builder<String, List<String>> headers = ImmutableMap.builderWithExpectedSize(3);
        headers.put("x-ms-encryption-algorithm", List.of(encryption.algorithm()));
        headers.put("x-ms-encryption-key", List.of(encodedKey(encryption)));
        headers.put("x-ms-encryption-key-sha256", List.of(keySha256Checksum(encryption)));
        return headers.buildOrThrow();
    }

    private Set<Location> listGen2Directories(AzureLocation location)
            throws IOException
    {
        DataLakeFileSystemClient fileSystemClient = createFileSystemClient(location, Optional.empty());
        PagedIterable<PathItem> pathItems;
        if (location.path().isEmpty()) {
            pathItems = fileSystemClient.listPaths();
        }
        else {
            DataLakeDirectoryClient directoryClient = createDirectoryClient(fileSystemClient, location.path());
            Optional<PathProperties> properties = pathPropertiesIfExists(directoryClient);
            if (properties.isEmpty()) {
                return ImmutableSet.of();
            }
            if (!properties.orElseThrow().isDirectory()) {
                throw new TrinoFileSystemException("Location is not a directory: " + location);
            }
            pathItems = directoryClient.listPaths(false, false, null, null);
        }
        Location baseLocation = location.baseLocation();
        return pathItems.stream()
                .filter(PathItem::isDirectory)
                .map(item -> baseLocation.appendPath(item.getName() + "/"))
                .collect(toImmutableSet());
    }

    private Set<Location> listBlobDirectories(AzureLocation location)
    {
        return createBlobContainerClient(location, Optional.empty())
                .listBlobsByHierarchy(location.directoryPath()).stream()
                .filter(BlobItem::isPrefix)
                .map(item -> location.blobLocation(item.getName()))
                .collect(toImmutableSet());
    }

    private boolean isHierarchicalNamespaceEnabled(AzureLocation location)
            throws IOException
    {
        validatedEndpoint(location);
        if (location.container().isEmpty()) {
            throw new IOException("Location has no container: " + location);
        }
        return hierarchicalNamespaceCache.isHierarchicalNamespaceEnabled(
                location.account(),
                () -> probeHierarchicalNamespaceEnabled(location));
    }

    private boolean probeHierarchicalNamespaceEnabled(AzureLocation location)
            throws IOException
    {
        try {
            // Normalize consecutive slashes: the Azure DataLake getAccessControl API returns HTTP 400
            // for paths containing "//", while other APIs like listPaths silently canonicalize them
            String canonicalPath = CharMatcher.is('/').collapseFrom(
                    CharMatcher.is('/').trimFrom(location.path()), '/');
            DataLakeFileSystemClient fileSystemClient = createFileSystemClient(location, Optional.empty());
            fileSystemClient.getDirectoryClient(canonicalPath).getAccessControl();
            return true;
        }
        catch (DataLakeStorageException e) {
            // getAccessControl() is only supported on HNS-enabled accounts; flat namespace returns HierarchicalNamespaceNotEnabled
            if ("HierarchicalNamespaceNotEnabled".equals(e.getErrorCode())) {
                return false;
            }
            // Path does not exist yet (e.g. creating a new nested directory), but the account supports HNS.
            // Missing containers/filesystems or ambiguous 404 responses must fail instead of assuming HNS.
            if (e.getStatusCode() == 404 && "PathNotFound".equals(e.getErrorCode())) {
                return true;
            }
            throw handleAzureException(e, "checking hierarchical namespace for", location);
        }
        catch (RuntimeException e) {
            throw handleAzureException(e, "checking hierarchical namespace for", location);
        }
    }

    private String validatedEndpoint(AzureLocation location)
    {
        if (!location.endpoint().equals(endpoint)) {
            throw new IllegalArgumentException("Location does not match configured Azure endpoint: " + location);
        }
        return location.endpoint();
    }

    private BlobClient createBlobClient(AzureLocation location, Optional<EncryptionKey> key)
    {
        return createBlobContainerClient(location, key).getBlobClient(location.path());
    }

    @VisibleForTesting
    BlobContainerClient createBlobContainerClient(AzureLocation location, Optional<EncryptionKey> key)
    {
        return createBlobContainerClientBuilder(location, key).buildClient();
    }

    private BlobContainerAsyncClient createBlobContainerAsyncClient(AzureLocation location, Optional<EncryptionKey> key)
    {
        return createBlobContainerClientBuilder(location, key).buildAsyncClient();
    }

    private BlobContainerClientBuilder createBlobContainerClientBuilder(AzureLocation location, Optional<EncryptionKey> key)
    {
        requireNonNull(location, "location is null");

        BlobContainerClientBuilder builder = new BlobContainerClientBuilder()
                .httpClient(httpClient)
                .addPolicy(concurrencyPolicy)
                .clientOptions(new ClientOptions().setTracingOptions(tracingOptions))
                .endpoint(blobEndpoint(location));

        key.ifPresent(encryption -> builder.customerProvidedKey(blobCustomerProvidedKey(encryption)));

        azureAuth.setAuth(location.account(), builder);
        location.container().ifPresent(builder::containerName);
        return builder;
    }

    @VisibleForTesting
    DataLakeFileSystemClient createFileSystemClient(AzureLocation location, Optional<EncryptionKey> key)
    {
        requireNonNull(location, "location is null");

        String host = "%s.dfs.%s".formatted(location.account(), validatedEndpoint(location));
        DataLakeServiceClientBuilder builder = new DataLakeServiceClientBuilder()
                .httpClient(httpClient)
                .addPolicy(concurrencyPolicy)
                .clientOptions(new ClientOptions().setTracingOptions(tracingOptions))
                .endpoint("https://" + host);
        serviceEndpoint.ifPresent(uri -> {
            builder.endpoint(uri.toString());
            builder.addPolicy(createServiceEndpointPolicy(uri, host));
        });
        key.ifPresent(encryption -> builder.customerProvidedKey(lakeCustomerProvidedKey(encryption)));
        azureAuth.setAuth(location.account(), builder);
        DataLakeServiceClient client = builder.buildClient();
        return client.getFileSystemClient(location.container().orElseThrow());
    }

    private static HttpPipelinePolicy createServiceEndpointPolicy(URI serviceEndpoint, String host)
    {
        return new HttpPipelinePolicy()
        {
            @Override
            public Mono<HttpResponse> process(HttpPipelineCallContext context, HttpPipelineNextPolicy next)
            {
                HttpRequest request = context.getHttpRequest();
                // The SDK rewrites Blob/DFS hosts; retain the configured backend and logical service host.
                request.setUrl(UrlBuilder.parse(request.getUrl())
                        .setScheme(serviceEndpoint.getScheme())
                        .setHost(serviceEndpoint.getHost())
                        .setPort(serviceEndpoint.getPort() == -1 ? 443 : serviceEndpoint.getPort())
                        .toString());
                request.setHeader(HttpHeaderName.HOST, host);
                return next.process();
            }

            @Override
            public HttpPipelinePosition getPipelinePosition()
            {
                return PER_CALL;
            }
        };
    }

    private static String startingFromLowerBound(String startingFrom)
    {
        // Truncate startingFrom to immediately before the first character that is either equal to or lexicographically
        // smaller than '/'. This is a workaround to disambiguate the startFrom cursor given that Azure Data Lake Storage
        // Gen2 orders directories before files in listing results
        for (int index = 0; index < startingFrom.length(); index++) {
            if (startingFrom.charAt(index) <= '/') {
                return startingFrom.substring(0, index);
            }
        }
        return startingFrom;
    }

    private static DataLakeDirectoryClient createDirectoryClient(DataLakeFileSystemClient fileSystemClient, String directoryName)
    {
        return fileSystemClient.getDirectoryClient(directoryName);
    }

    private static DataLakeFileClient createFileClient(DataLakeFileSystemClient fileSystemClient, String fileName)
    {
        return fileSystemClient.getFileClient(fileName);
    }

    private static Optional<PathProperties> pathPropertiesIfExists(DataLakePathClient pathClient)
    {
        try {
            return Optional.of(pathClient.getProperties());
        }
        catch (DataLakeStorageException e) {
            if (isPathNotFoundForProperties(e)) {
                return Optional.empty();
            }
            throw e;
        }
    }

    private static DataLakeDirectoryClient createDirectoryIfNotExists(DataLakeFileSystemClient fileSystemClient, String name)
    {
        return fileSystemClient.createDirectoryIfNotExists(name);
    }

    private String blobEndpoint(AzureLocation location)
    {
        String validatedEndpoint = validatedEndpoint(location);
        return serviceEndpoint
                .map(uri -> {
                    // An explicit port makes the SDK preserve path-style account addressing.
                    int port = uri.getPort() == -1 ? 443 : uri.getPort();
                    return "https://%s:%s/%s".formatted(uri.getHost(), port, location.account());
                })
                .orElseGet(() -> "https://%s.blob.%s".formatted(location.account(), validatedEndpoint));
    }

    private static String deleteFailureMessage(Throwable error)
    {
        if (error instanceof BlobStorageException blobStorageException) {
            if (blobStorageException.getErrorCode() != null) {
                return "%s (%s)".formatted(blobStorageException.getErrorCode(), blobStorageException.getStatusCode());
            }
            return "HTTP " + blobStorageException.getStatusCode();
        }
        return requireNonNullElse(error.getMessage(), error.getClass().getSimpleName());
    }

    private record ContainerKey(String blobEndpoint, Optional<String> container) {}

    private record DeleteTarget(String location, String blobName, BlobContainerAsyncClient containerClient) {}

    private record DeleteFailure(String location, String message, boolean retryable)
    {
        private DeleteFailure(String location, Exception error)
        {
            this(location, deleteFailureMessage(error), isRetryable(error));
        }
    }
}
