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
package io.trino.operator;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.http.client.HttpClient;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.stats.TDigest;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.execution.SqlTaskManager;
import io.trino.execution.TaskFailureListener;
import io.trino.execution.TaskId;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.PageBufferClient.ClientCallback;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.UncheckedCloseable;
import jakarta.annotation.Nullable;

import java.net.URI;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.math.LongMath.saturatedMultiply;
import static java.util.Objects.requireNonNull;

@ThreadSafe
public class DirectExchangeClient
        implements UncheckedCloseable
{
    public interface FetchGate
    {
        /// Lock-free check; called under the exchange client's monitor.
        boolean isOpen();

        /// Completes when fetches may resume. Never fails.
        ListenableFuture<Void> whenOpen();
    }

    private static final Logger log = Logger.get(DirectExchangeClient.class);

    private final String selfAddress;
    private final DataIntegrityVerification dataIntegrityVerification;
    private final DataSize maxResponseSize;
    private final DataSize maxResponseContentLength;
    private final int concurrentRequestMultiplier;
    private final Duration maxErrorDuration;
    private final boolean acknowledgePages;
    private final HttpClient httpClient;
    private final ScheduledExecutorService scheduledExecutor;
    private final String localNodeInstanceId;
    private final Optional<SqlTaskManager> localTaskManager;

    @GuardedBy("this")
    private boolean noMoreLocations;

    private final Map<URI, PageBufferClient> allClients = new ConcurrentHashMap<>();

    @GuardedBy("this")
    private final Set<PageBufferClient> queuedClients = new LinkedHashSet<>();
    @GuardedBy("this")
    private final Set<PageBufferClient> runningClients = new LinkedHashSet<>();

    private final Set<PageBufferClient> completedClients = ConcurrentHashMap.newKeySet();
    private final DirectExchangeBuffer buffer;

    @GuardedBy("this")
    private long successfulRequests;
    @GuardedBy("this")
    private long averageBytesPerRequest;
    @GuardedBy("this")
    private boolean closed;
    @GuardedBy("this")
    @Nullable
    private FetchGate fetchGate;
    @GuardedBy("this")
    private boolean gateListenerRegistered;
    @GuardedBy("this")
    private final TDigest requestDuration = new TDigest();

    @GuardedBy("memoryContextLock")
    @Nullable
    private LocalMemoryContext memoryContext;
    private final Lock memoryContextLock = new ReentrantLock();
    private final Executor pageBufferClientCallbackExecutor;
    private final TaskFailureListener taskFailureListener;

    // DirectExchangeClientStatus.mergeWith assumes all clients have the same bufferCapacity.
    // Please change that method accordingly when this assumption becomes not true.
    @VisibleForTesting
    public DirectExchangeClient(
            String selfAddress,
            DataIntegrityVerification dataIntegrityVerification,
            DirectExchangeBuffer buffer,
            DataSize maxResponseSize,
            DataSize maxResponseContentLength,
            int concurrentRequestMultiplier,
            Duration maxErrorDuration,
            boolean acknowledgePages,
            HttpClient httpClient,
            ScheduledExecutorService scheduledExecutor,
            LocalMemoryContext memoryContext,
            Executor pageBufferClientCallbackExecutor,
            TaskFailureListener taskFailureListener)
    {
        this(selfAddress,
                dataIntegrityVerification,
                buffer,
                maxResponseSize,
                maxResponseContentLength,
                concurrentRequestMultiplier,
                maxErrorDuration,
                acknowledgePages,
                httpClient,
                scheduledExecutor,
                memoryContext,
                pageBufferClientCallbackExecutor,
                taskFailureListener,
                "",
                Optional.empty());
    }

    DirectExchangeClient(
            String selfAddress,
            DataIntegrityVerification dataIntegrityVerification,
            DirectExchangeBuffer buffer,
            DataSize maxResponseSize,
            DataSize maxResponseContentLength,
            int concurrentRequestMultiplier,
            Duration maxErrorDuration,
            boolean acknowledgePages,
            HttpClient httpClient,
            ScheduledExecutorService scheduledExecutor,
            LocalMemoryContext memoryContext,
            Executor pageBufferClientCallbackExecutor,
            TaskFailureListener taskFailureListener,
            String localNodeInstanceId,
            Optional<SqlTaskManager> localTaskManager)
    {
        this.selfAddress = requireNonNull(selfAddress, "selfAddress is null");
        this.dataIntegrityVerification = requireNonNull(dataIntegrityVerification, "dataIntegrityVerification is null");
        this.buffer = requireNonNull(buffer, "buffer is null");
        this.maxResponseSize = maxResponseSize;
        this.maxResponseContentLength = requireNonNull(maxResponseContentLength, "maxResponseContentLength is null");
        checkArgument(concurrentRequestMultiplier > 0, "concurrentRequestMultiplier must be at least 1: %s", concurrentRequestMultiplier);
        this.concurrentRequestMultiplier = concurrentRequestMultiplier;
        this.maxErrorDuration = maxErrorDuration;
        this.acknowledgePages = acknowledgePages;
        this.httpClient = httpClient;
        this.scheduledExecutor = scheduledExecutor;
        this.memoryContext = memoryContext;
        this.pageBufferClientCallbackExecutor = requireNonNull(pageBufferClientCallbackExecutor, "pageBufferClientCallbackExecutor is null");
        this.taskFailureListener = requireNonNull(taskFailureListener, "taskFailureListener is null");
        this.localNodeInstanceId = requireNonNull(localNodeInstanceId, "localNodeInstanceId is null");
        this.localTaskManager = requireNonNull(localTaskManager, "localTaskManager is null");
    }

    public synchronized DirectExchangeClientStatus getStatus()
    {
        return new DirectExchangeClientStatus(
                buffer.getRetainedSizeInBytes(),
                buffer.getMaxRetainedSizeInBytes(),
                averageBytesPerRequest,
                successfulRequests,
                buffer.getBufferedPageCount(),
                buffer.getSpilledPageCount(),
                buffer.getSpilledBytes(),
                noMoreLocations,
                new TDigestHistogram(TDigest.copyOf(requestDuration)));
    }

    @VisibleForTesting
    List<PageBufferClientStatus> getPageBufferClientStatuses()
    {
        // The stats created by this method is only for diagnostics.
        // It does not guarantee a consistent view between different exchange clients.
        // Guaranteeing a consistent view introduces significant lock contention.
        ImmutableList.Builder<PageBufferClientStatus> pageBufferClientStatusBuilder = ImmutableList.builder();
        for (PageBufferClient client : allClients.values()) {
            pageBufferClientStatusBuilder.add(client.getStatus());
        }
        return pageBufferClientStatusBuilder.build();
    }

    public void addLocation(TaskId taskId, URI location, String nodeInstanceId)
    {
        // a task of a new attempt makes the buffer drop the pages of earlier attempts
        if (addTaskLocation(taskId, location, nodeInstanceId)) {
            // updating retained memory might be expensive, therefore it needs to be updated outside of the client lock
            updateRetainedMemory();
        }
    }

    private synchronized boolean addTaskLocation(TaskId taskId, URI location, String nodeInstanceId)
    {
        requireNonNull(location, "location is null");
        requireNonNull(nodeInstanceId, "nodeInstanceId is null");

        // Ignore new locations after close
        // NOTE: this MUST happen before checking no more locations is checked
        if (closed) {
            return false;
        }

        checkArgument(!allClients.containsKey(location), "location already exist: %s", location);

        checkState(!noMoreLocations, "No more locations already set");
        boolean pagesDropped = buffer.addTask(taskId);
        PageBufferClient client;
        if (localTaskManager.isPresent() && localNodeInstanceId.equals(nodeInstanceId)) {
            client = new LocalPageBufferClient(
                    localTaskManager.get(),
                    taskId,
                    location,
                    maxResponseSize,
                    maxResponseContentLength,
                    acknowledgePages,
                    new ExchangeClientCallback(),
                    scheduledExecutor,
                    pageBufferClientCallbackExecutor);
        }
        else {
            client = new HttpPageBufferClient(
                    selfAddress,
                    httpClient,
                    dataIntegrityVerification,
                    maxResponseSize,
                    maxResponseContentLength,
                    maxErrorDuration,
                    acknowledgePages,
                    taskId,
                    location,
                    nodeInstanceId,
                    new ExchangeClientCallback(),
                    scheduledExecutor,
                    pageBufferClientCallbackExecutor);
        }
        allClients.put(location, client);
        queuedClients.add(client);

        scheduleRequestIfNecessary();
        return pagesDropped;
    }

    public synchronized void noMoreLocations()
    {
        noMoreLocations = true;
        buffer.noMoreTasks();
        scheduleRequestIfNecessary();
    }

    public WorkProcessor<Slice> pages()
    {
        return WorkProcessor.create(() -> {
            Slice page = pollPage();
            if (page == null) {
                if (isFinished()) {
                    return ProcessState.finished();
                }

                ListenableFuture<Void> blocked = isBlocked();
                if (!blocked.isDone()) {
                    return ProcessState.blocked(blocked);
                }

                return ProcessState.yielded();
            }

            return ProcessState.ofResult(page);
        });
    }

    @SuppressWarnings("checkstyle:IllegalToken")
    private void assertNotHoldsLock()
    {
        assert !Thread.holdsLock(this) : "Cannot get next page while holding a lock on this";
    }

    @Nullable
    public Slice pollPage()
    {
        assertNotHoldsLock();

        Slice page = buffer.pollPage();

        if (page == null) {
            return null;
        }

        // updating retained memory might be expensive, therefore it needs to be updated outside of the client lock
        updateRetainedMemory();
        scheduleRequestIfNecessary();

        // Return the page even if the client is closed.
        // A concurrent thread may have responded to the `isFinished` change
        // triggered by polling this page and may have closed the client.
        return page;
    }

    public boolean isFinished()
    {
        return buffer.isFinished() && completedClients.size() == allClients.size();
    }

    public void throwIfFailed()
    {
        buffer.throwIfFailed();
    }

    @Override
    public synchronized void close()
    {
        if (closed) {
            return;
        }
        closed = true;

        for (PageBufferClient client : allClients.values()) {
            closeQuietly(client);
            if (client instanceof LocalPageBufferClient) {
                // Local close destroys the producer buffer synchronously; record completion here without
                // reporting taskFinished into a buffer that is about to close (which would trigger
                // DeduplicatingDirectExchangeBuffer's finish path during teardown).
                completedClients.add(client);
                runningClients.remove(client);
                queuedClients.remove(client);
            }
        }
        try {
            buffer.close();
        }
        catch (RuntimeException e) {
            log.warn(e, "error closing buffer");
        }
        finally {
            releaseMemoryContext();
        }
    }

    public void setFetchGate(@Nullable FetchGate fetchGate)
    {
        synchronized (this) {
            this.fetchGate = fetchGate;
            gateListenerRegistered = false;
        }
        scheduleRequestIfNecessary();
    }

    @VisibleForTesting
    synchronized int scheduleRequestIfNecessary()
    {
        if (closed || queuedClients.isEmpty()) {
            return 0;
        }

        if ((buffer.isFinished() || buffer.isFailed()) && completedClients.size() == allClients.size()) {
            return 0;
        }

        if (fetchGate != null && !fetchGate.isOpen()) {
            if (closed) {
                return 0;
            }
            return scheduleCompletedClientsAndArmGateLocked();
        }

        long neededBytes = buffer.getRemainingCapacityInBytes();
        if (neededBytes <= 0) {
            return 0;
        }

        long reservedBytesForScheduledClients = runningClients.stream()
                .mapToLong(PageBufferClient::getAverageRequestSizeInBytes)
                .sum();
        long maxBytesToRequest = saturatedMultiply(neededBytes, concurrentRequestMultiplier) - reservedBytesForScheduledClients;
        long projectedBytesToBeRequested = 0;
        int clientCount = 0;

        Iterator<PageBufferClient> clientIterator = queuedClients.iterator();
        while (clientIterator.hasNext()) {
            PageBufferClient client = clientIterator.next();
            if (projectedBytesToBeRequested >= maxBytesToRequest) {
                break;
            }
            projectedBytesToBeRequested += client.getAverageRequestSizeInBytes();

            // Move the client to running before scheduling so callbacks see it as running
            clientIterator.remove();
            runningClients.add(client);

            client.scheduleRequest();
            clientCount++;
        }

        return clientCount;
    }

    @GuardedBy("this")
    private int scheduleCompletedClientsAndArmGateLocked()
    {
        int clientCount = 0;
        boolean hasGatedClients = false;
        Iterator<PageBufferClient> clientIterator = queuedClients.iterator();
        while (clientIterator.hasNext()) {
            PageBufferClient client = clientIterator.next();
            // Completed clients only send DELETE to release upstream buffers and fetch no data.
            if (client.isCompleted()) {
                // Move the client to running before scheduling so callbacks see it as running
                clientIterator.remove();
                runningClients.add(client);
                client.scheduleRequest();
                clientCount++;
            }
            else {
                hasGatedClients = true;
            }
        }
        if (hasGatedClients && !gateListenerRegistered) {
            gateListenerRegistered = true;
            FetchGate gate = fetchGate;
            gate.whenOpen().addListener(() -> onFetchGateOpen(gate), pageBufferClientCallbackExecutor);
        }
        return clientCount;
    }

    private synchronized void onFetchGateOpen(FetchGate gate)
    {
        if (fetchGate != gate) {
            return;
        }
        gateListenerRegistered = false;
        if (closed) {
            return;
        }
        scheduleRequestIfNecessary();
    }

    /**
     * An added page may complete only one of the pending futures, so a caller must keep its future
     * until it is done, instead of asking for another one.
     */
    public ListenableFuture<Void> isBlocked()
    {
        return buffer.isBlocked();
    }

    @VisibleForTesting
    Set<PageBufferClient> getQueuedClients()
    {
        return queuedClients;
    }

    @VisibleForTesting
    Set<PageBufferClient> getRunningClients()
    {
        return runningClients;
    }

    @VisibleForTesting
    Map<URI, PageBufferClient> getAllClients()
    {
        return allClients;
    }

    private boolean addPages(PageBufferClient client, List<Slice> pages)
    {
        // If client is already completed, addPages is a no-op
        if (completedClients.contains(client)) {
            return false;
        }

        // Compute stats before acquiring the lock
        long responseSize = 0;
        if (!pages.isEmpty()) {
            for (Slice page : pages) {
                responseSize += page.length();
            }
            // Buffer may already be closed at this point. In such situation the buffer is expected to simply ignore this call.
            buffer.addPages(client.getRemoteTaskId(), pages);
            // updating retained memory might be expensive, therefore it needs to be updated outside of the client lock
            updateRetainedMemory();
        }

        synchronized (this) {
            if (closed || buffer.isFinished() || buffer.isFailed()) {
                return false;
            }

            if (client instanceof HttpPageBufferClient) {
                successfulRequests++;
                // AVG_n = AVG_(n-1) * (n-1)/n + VALUE_n / n
                averageBytesPerRequest = (long) (1.0 * averageBytesPerRequest * (successfulRequests - 1) / successfulRequests + (double) responseSize / successfulRequests);
            }
        }

        return true;
    }

    private void updateRetainedMemory()
    {
        // The size is read and charged under one lock, so a thread delayed between the two cannot overwrite a newer charge
        memoryContextLock.lock();
        try {
            if (memoryContext != null) {
                memoryContext.setBytes(buffer.getRetainedSizeInBytes());
            }
        }
        finally {
            memoryContextLock.unlock();
        }
    }

    private void releaseMemoryContext()
    {
        memoryContextLock.lock();
        try {
            if (memoryContext != null) {
                memoryContext.setBytes(0);
                // prevent further memory allocations
                memoryContext = null;
            }
        }
        finally {
            memoryContextLock.unlock();
        }
    }

    private synchronized void requestComplete(PageBufferClient client)
    {
        if (client instanceof HttpPageBufferClient httpClient) {
            requestDuration.add(httpClient.getLastRequestDurationMillis());
        }
        if (!completedClients.contains(client) && !queuedClients.contains(client)) {
            queuedClients.add(client);
            runningClients.remove(client);
        }
        scheduleRequestIfNecessary();
    }

    private synchronized void clientFinished(PageBufferClient client)
    {
        requireNonNull(client, "client is null");
        if (completedClients.add(client)) {
            runningClients.remove(client);
            buffer.taskFinished(client.getRemoteTaskId());
        }
        scheduleRequestIfNecessary();
    }

    private synchronized void clientFailed(PageBufferClient client, Throwable cause)
    {
        requireNonNull(client, "client is null");
        if (completedClients.add(client)) {
            runningClients.remove(client);
            queuedClients.remove(client);
            buffer.taskFailed(client.getRemoteTaskId(), cause);
            scheduledExecutor.execute(() -> taskFailureListener.onTaskFailed(client.getRemoteTaskId(), cause));
            closeQuietly(client);
        }
        scheduleRequestIfNecessary();
    }

    private class ExchangeClientCallback
            implements ClientCallback
    {
        @Override
        public boolean addPages(PageBufferClient client, List<Slice> pages)
        {
            requireNonNull(client, "client is null");
            requireNonNull(pages, "pages is null");
            return DirectExchangeClient.this.addPages(client, pages);
        }

        @Override
        public void requestComplete(PageBufferClient client)
        {
            requireNonNull(client, "client is null");
            DirectExchangeClient.this.requestComplete(client);
        }

        @Override
        public void clientFinished(PageBufferClient client)
        {
            DirectExchangeClient.this.clientFinished(client);
        }

        @Override
        public void clientFailed(PageBufferClient client, Throwable cause)
        {
            requireNonNull(client, "client is null");
            requireNonNull(cause, "cause is null");
            DirectExchangeClient.this.clientFailed(client, cause);
        }
    }

    private static void closeQuietly(PageBufferClient client)
    {
        try {
            client.close();
        }
        catch (RuntimeException e) {
            // ignored
        }
    }
}
