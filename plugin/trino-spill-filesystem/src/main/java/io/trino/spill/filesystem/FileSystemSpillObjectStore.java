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
package io.trino.spill.filesystem;

import com.google.inject.Inject;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.log.Logger;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Tracer;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.tracing.TracingFileSystemFactory;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.spill.SpillObjectInput;
import io.trino.spi.spill.SpillObjectOutput;
import io.trino.spi.spill.SpillObjectStore;
import jakarta.annotation.PreDestroy;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static com.google.common.base.Ascii.truncate;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.Future.State.FAILED;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

public class FileSystemSpillObjectStore
        implements SpillObjectStore
{
    private static final Logger log = Logger.get(FileSystemSpillObjectStore.class);
    private static final int MAX_CONCURRENT_DELETES = 16;
    private static final Duration SHUTDOWN_TIMEOUT = new Duration(20, SECONDS);

    private final Location location;
    private final TrinoFileSystem fileSystem;
    private final long outputBufferBytes;
    private final int inputBufferFactor;
    private final LifeCycleManager lifeCycleManager;
    // Open until the engine gets the store, because only the engine calls shutdown()
    private volatile CountDownLatch shutdown = new CountDownLatch(0);

    @Inject
    public FileSystemSpillObjectStore(
            FileSystemSpillConfig config,
            Map<String, TrinoFileSystemFactory> factories,
            Map<String, DataSize> outputBufferSizes,
            Map<String, Integer> inputBufferFactors,
            Tracer tracer,
            LifeCycleManager lifeCycleManager)
    {
        this.location = Location.of(config.getLocation());
        String scheme = location.scheme().orElse("");
        checkArgument(factories.containsKey(scheme), "fs.location has the scheme '%s', but only these are enabled: %s", scheme, factories.keySet());
        this.fileSystem = new TracingFileSystemFactory(tracer, factories.get(scheme)).create(ConnectorIdentity.ofUser("ignored"));
        checkArgument(!scheme.startsWith("abfs") || location.userInfo().isPresent(), "No container in fs.location: %s", location);
        // The file system checks the location, without any IO
        fileSystem.newInputFile(location.appendPath("check"));
        this.outputBufferBytes = outputBufferSizes.get(scheme).toBytes();
        this.inputBufferFactor = inputBufferFactors.get(scheme);
        this.lifeCycleManager = requireNonNull(lifeCycleManager, "lifeCycleManager is null");
    }

    @Override
    public SpillObjectOutput createObject(String key)
            throws IOException
    {
        Location objectLocation = location.appendPath(key);
        try {
            return new FileSystemSpillObjectOutput(fileSystem.newOutputFile(objectLocation).create());
        }
        catch (RuntimeException e) {
            throw new IOException("Failed to create spill object: " + objectLocation, e);
        }
    }

    @Override
    public SpillObjectInput openObject(String key, long length)
            throws IOException
    {
        Location objectLocation = location.appendPath(key);
        try {
            return new FileSystemSpillObjectInput(fileSystem.newInputFile(objectLocation, length).newInput());
        }
        catch (RuntimeException e) {
            throw new IOException("Failed to open spill object: " + objectLocation, e);
        }
    }

    @Override
    public void deleteObjects(Collection<String> keys)
            throws IOException
    {
        List<Location> locations = keys.stream()
                .map(location::appendPath)
                .collect(toImmutableList());
        try {
            fileSystem.deleteFiles(locations);
        }
        catch (IOException | RuntimeException e) {
            // One key can fail the whole request, and some file systems stop at the first file they cannot delete.
            // The message can list every file of the batch.
            log.warn("Failed to delete %s spill objects in a batch, deleting them one by one: %s", locations.size(), truncate(e.toString(), 300, "..."));
            deleteOneByOne(locations);
        }
    }

    private void deleteOneByOne(List<Location> locations)
            throws IOException
    {
        List<Callable<Void>> deletes = locations.stream()
                .map(objectLocation -> (Callable<Void>) () -> {
                    fileSystem.deleteFile(objectLocation);
                    return null;
                })
                .collect(toImmutableList());
        List<Throwable> failures;
        try (ExecutorService executor = newFixedThreadPool(MAX_CONCURRENT_DELETES, virtualThreadsNamed("spill-delete#v%s"))) {
            failures = executor.invokeAll(deletes).stream()
                    .filter(delete -> delete.state() == FAILED)
                    .map(Future::exceptionNow)
                    .collect(toImmutableList());
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while deleting spill objects");
        }
        if (!failures.isEmpty()) {
            throw new IOException("Failed to delete %s of %s spill objects".formatted(failures.size(), locations.size()), failures.getFirst());
        }
    }

    @Override
    public long outputBufferBytes()
    {
        return outputBufferBytes;
    }

    @Override
    public int inputBufferFactor()
    {
        return inputBufferFactor;
    }

    @Override
    public void shutdown()
    {
        shutdown.countDown();
        lifeCycleManager.stop();
    }

    /**
     * Makes the end of the lifecycle wait for {@link #shutdown()}.
     */
    void enableShutdownWait()
    {
        shutdown = new CountDownLatch(1);
    }

    /**
     * When the JVM stops, the hook that ends the lifecycle runs beside the hook of the engine,
     * which still deletes objects. This store depends on the file system factories, so it stops
     * before them, and can hold back the end of their clients.
     */
    @PreDestroy
    public void awaitShutdown()
    {
        try {
            if (!shutdown.await(SHUTDOWN_TIMEOUT.toMillis(), MILLISECONDS)) {
                log.warn("Closing the spill object store, although the engine did not shut it down within %s", SHUTDOWN_TIMEOUT);
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
