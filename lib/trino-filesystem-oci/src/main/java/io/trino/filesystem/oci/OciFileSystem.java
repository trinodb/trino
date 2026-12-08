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
package io.trino.filesystem.oci;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.SetMultimap;
import com.google.common.collect.Streams;
import com.oracle.bmc.model.BmcException;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.model.BatchDeleteObjectIdentifier;
import com.oracle.bmc.objectstorage.model.BatchDeleteObjectsDetails;
import com.oracle.bmc.objectstorage.model.BatchDeleteObjectsResult;
import com.oracle.bmc.objectstorage.model.FailedObjectResult;
import com.oracle.bmc.objectstorage.model.ObjectSummary;
import com.oracle.bmc.objectstorage.model.RenameObjectDetails;
import com.oracle.bmc.objectstorage.requests.BatchDeleteObjectsRequest;
import com.oracle.bmc.objectstorage.requests.DeleteObjectRequest;
import com.oracle.bmc.objectstorage.requests.ListObjectsRequest;
import com.oracle.bmc.objectstorage.requests.RenameObjectRequest;
import com.oracle.bmc.objectstorage.responses.ListObjectsResponse;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.partition;
import static com.google.common.collect.Multimaps.toMultimap;
import static com.oracle.bmc.retrier.RetryConfiguration.NO_RETRY_CONFIGURATION;
import static io.trino.filesystem.TrinoFileSystem.checkStartingFrom;
import static io.trino.filesystem.oci.OciExceptions.handleOciException;
import static io.trino.filesystem.oci.OciExceptions.isNotFound;
import static io.trino.filesystem.oci.OciExceptions.isObjectNotFound;
import static io.trino.filesystem.oci.OciExceptions.isPreconditionFailed;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;

final class OciFileSystem
        implements TrinoFileSystem
{
    static final int DELETE_BATCH_SIZE = 1000;
    private static final int LIST_PAGE_SIZE = 1000;

    private final ObjectStorage client;
    private final Executor uploadExecutor;
    private final Optional<String> namespace;
    private final int partSize;

    public OciFileSystem(ObjectStorage client, Executor uploadExecutor, Optional<String> namespace, int partSize)
    {
        this.client = requireNonNull(client, "client is null");
        this.uploadExecutor = requireNonNull(uploadExecutor, "uploadExecutor is null");
        this.namespace = requireNonNull(namespace, "namespace is null");
        this.partSize = partSize;
    }

    @Override
    public TrinoInputFile newInputFile(Location location)
    {
        return createInputFile(location, null, null);
    }

    @Override
    public TrinoInputFile newInputFile(Location location, long length)
    {
        return createInputFile(location, length, null);
    }

    @Override
    public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
    {
        return createInputFile(location, length, lastModified);
    }

    private TrinoInputFile createInputFile(Location location, Long length, Instant lastModified)
    {
        OciLocation ociLocation = new OciLocation(location);
        return new OciInputFile(client, ociLocation, resolveNamespace(ociLocation), length, lastModified);
    }

    @Override
    public TrinoOutputFile newOutputFile(Location location)
    {
        OciLocation ociLocation = new OciLocation(location);
        return new OciOutputFile(uploadExecutor, client, ociLocation, resolveNamespace(ociLocation), partSize);
    }

    @Override
    public void deleteFile(Location location)
            throws IOException
    {
        location.verifyValidFileLocation();
        OciLocation ociLocation = new OciLocation(location);
        deleteObject(resolveNamespace(ociLocation), ociLocation.bucket(), ociLocation.key(), location);
    }

    @Override
    public void deleteDirectory(Location location)
            throws IOException
    {
        FileIterator iterator = listObjects(location, true, "");
        while (iterator.hasNext()) {
            List<Location> files = new ArrayList<>();
            while ((files.size() < DELETE_BATCH_SIZE) && iterator.hasNext()) {
                files.add(iterator.next().location());
            }
            deleteObjects(files);
        }
    }

    @Override
    public void deleteFiles(Collection<Location> locations)
            throws IOException
    {
        locations.forEach(Location::verifyValidFileLocation);
        deleteObjects(locations);
    }

    private void deleteObjects(Collection<Location> locations)
            throws IOException
    {
        SetMultimap<Bucket, String> bucketToKeys = locations.stream()
                .map(OciLocation::new)
                .collect(toMultimap(location -> new Bucket(resolveNamespace(location), location.bucket()), OciLocation::key, HashMultimap::create));

        Map<String, String> failures = new HashMap<>();

        for (Entry<Bucket, Collection<String>> entry : bucketToKeys.asMap().entrySet()) {
            Bucket bucket = entry.getKey();
            Collection<String> allKeys = entry.getValue();

            for (List<String> keys : partition(allKeys, DELETE_BATCH_SIZE)) {
                List<BatchDeleteObjectIdentifier> objects = keys.stream()
                        .map(key -> BatchDeleteObjectIdentifier.builder().objectName(key).build())
                        .toList();

                BatchDeleteObjectsRequest request = BatchDeleteObjectsRequest.builder()
                        .namespaceName(bucket.namespace())
                        .bucketName(bucket.name())
                        .batchDeleteObjectsDetails(BatchDeleteObjectsDetails.builder()
                                .objects(objects)
                                .isSkipDeletedResult(true)
                                .build())
                        .build();

                List<FailedObjectResult> failedObjects;
                try {
                    BatchDeleteObjectsResult result = client.batchDeleteObjects(request).getBatchDeleteObjectsResult();
                    failedObjects = requireNonNullElse(result.getFailed(), ImmutableList.of());
                }
                catch (BmcException e) {
                    throw handleOciException(e, "Error while batch deleting files");
                }

                for (FailedObjectResult failed : failedObjects) {
                    Location location = bucket.objectLocation(failed.getObjectName());
                    // the result has no service code, so a missing object cannot be told apart from a missing permission
                    if (Objects.equals(failed.getStatusCode(), HTTP_NOT_FOUND)) {
                        try {
                            deleteObject(bucket.namespace(), bucket.name(), failed.getObjectName(), location);
                        }
                        catch (IOException e) {
                            failures.put(location.toString(), e.getMessage());
                        }
                    }
                    else if (failed.getErrorMessage() == null) {
                        failures.put(location.toString(), String.valueOf(failed.getStatusCode()));
                    }
                    else {
                        failures.put(location.toString(), "%s (%s)".formatted(failed.getErrorMessage(), failed.getStatusCode()));
                    }
                }
            }
        }

        if (!failures.isEmpty()) {
            throw new IOException("Failed to delete one or more files: " + failures);
        }
    }

    private void deleteObject(String namespace, String bucket, String key, Location location)
            throws IOException
    {
        DeleteObjectRequest request = DeleteObjectRequest.builder()
                .namespaceName(namespace)
                .bucketName(bucket)
                .objectName(key)
                .build();

        try {
            client.deleteObject(request);
        }
        catch (BmcException e) {
            // OCI also returns 404 when the caller is not allowed to delete the object
            if (isObjectNotFound(e)) {
                return;
            }
            throw handleOciException(e, "Failed to delete file: " + location);
        }
    }

    @Override
    public void renameFile(Location source, Location target)
            throws IOException
    {
        source.verifyValidFileLocation();
        target.verifyValidFileLocation();

        OciLocation sourceLocation = new OciLocation(source);
        OciLocation targetLocation = new OciLocation(target);
        String namespace = resolveNamespace(sourceLocation);
        if (!namespace.equals(resolveNamespace(targetLocation))) {
            throw new TrinoFileSystemException("Cannot rename across namespaces: %s to %s".formatted(source, target));
        }
        if (!sourceLocation.bucket().equals(targetLocation.bucket())) {
            throw new TrinoFileSystemException("Cannot rename across buckets: %s to %s".formatted(source, target));
        }

        RenameObjectRequest request = RenameObjectRequest.builder()
                .namespaceName(namespace)
                .bucketName(sourceLocation.bucket())
                .renameObjectDetails(RenameObjectDetails.builder()
                        .sourceName(sourceLocation.key())
                        .newName(targetLocation.key())
                        .newObjIfNoneMatchETag("*")
                        .build())
                // a retried request whose first attempt succeeded would fail, and the response does not tell the two apart
                .retryConfiguration(NO_RETRY_CONFIGURATION)
                .build();

        try {
            client.renameObject(request);
        }
        catch (BmcException e) {
            if (isNotFound(e)) {
                FileNotFoundException exception = new FileNotFoundException("File rename from %s to %s failed: Source does not exist".formatted(source, target));
                exception.initCause(e);
                throw exception;
            }
            if (isPreconditionFailed(e)) {
                FileAlreadyExistsException exception = new FileAlreadyExistsException(source.toString(), target.toString(), "Target already exists");
                exception.initCause(e);
                throw exception;
            }
            throw handleOciException(e, "Failed to rename file from %s to %s".formatted(source, target));
        }
    }

    @Override
    public FileIterator listFiles(Location location)
            throws IOException
    {
        return listObjects(location, false, "");
    }

    @Override
    public FileIterator listFilesStartingFrom(Location location, String startingFrom)
            throws IOException
    {
        checkStartingFrom(startingFrom);
        return listObjects(location, false, startingFrom);
    }

    @Override
    public Optional<Boolean> directoryExists(Location location)
            throws IOException
    {
        validateOciLocation(location);
        if (location.path().isEmpty() || listFiles(location).hasNext()) {
            return Optional.of(true);
        }
        return Optional.empty();
    }

    @Override
    public void createDirectory(Location location)
    {
        validateOciLocation(location);
        // OCI does not have directories
    }

    @Override
    public void renameDirectory(Location source, Location target)
            throws IOException
    {
        throw new IOException("OCI does not support directory renames");
    }

    @Override
    public Set<Location> listDirectories(Location location)
            throws IOException
    {
        OciLocation ociLocation = new OciLocation(location);

        ListObjectsRequest request = listObjectsRequest(ociLocation, directoryKey(ociLocation.key()))
                .delimiter("/")
                .build();

        try {
            return Streams.stream(client.getPaginators().listObjectsResponseIterator(request))
                    .map(ListObjectsResponse::getListObjects)
                    .flatMap(listObjects -> requireNonNullElse(listObjects.getPrefixes(), ImmutableList.<String>of()).stream())
                    .map(ociLocation::objectLocation)
                    .collect(toImmutableSet());
        }
        catch (BmcException e) {
            throw handleOciException(e, "Failed to list location: " + location);
        }
    }

    @Override
    public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
    {
        validateOciLocation(targetPath);
        // OCI does not have directories
        return Optional.empty();
    }

    private FileIterator listObjects(Location location, boolean includeDirectoryObjects, String startingFrom)
            throws IOException
    {
        OciLocation ociLocation = new OciLocation(location);
        String keyPrefix = directoryKey(ociLocation.key());
        ListObjectsRequest.Builder request = listObjectsRequest(ociLocation, keyPrefix)
                .fields("name,size,timeModified");
        if (!startingFrom.isEmpty()) {
            request.start(keyPrefix + startingFrom);
        }

        try {
            Stream<ObjectSummary> objects = Streams.stream(client.getPaginators().listObjectsRecordIterator(request.build()));
            if (!includeDirectoryObjects) {
                objects = objects.filter(object -> !object.getName().endsWith("/"));
            }
            return new OciFileIterator(ociLocation, objects.iterator());
        }
        catch (BmcException e) {
            throw handleOciException(e, "Failed to list location: " + location);
        }
    }

    private ListObjectsRequest.Builder listObjectsRequest(OciLocation location, String keyPrefix)
    {
        return ListObjectsRequest.builder()
                .namespaceName(resolveNamespace(location))
                .bucketName(location.bucket())
                .prefix(keyPrefix)
                .limit(LIST_PAGE_SIZE);
    }

    private String resolveNamespace(OciLocation location)
    {
        return location.namespace()
                .or(() -> namespace)
                .orElseThrow(() -> new IllegalArgumentException("No namespace in OCI location and oci.namespace is not set: " + location));
    }

    private static String directoryKey(String key)
    {
        if (!key.isEmpty() && !key.endsWith("/")) {
            return key + "/";
        }
        return key;
    }

    @SuppressWarnings("ResultOfObjectAllocationIgnored")
    private static void validateOciLocation(Location location)
    {
        new OciLocation(location);
    }

    private record Bucket(String namespace, String name)
    {
        Location objectLocation(String key)
        {
            return Location.of("oci://%s@%s/%s".formatted(name, namespace, key));
        }
    }
}
