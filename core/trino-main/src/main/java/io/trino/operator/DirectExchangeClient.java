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
import io.trino.execution.TaskFailureListener;
import io.trino.execution.TaskId;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.HttpPageBufferClient.ClientCallback;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.plugin.base.metrics.TDigestHistogram;
import jakarta.annotation.Nullable;

import java.io.Closeable;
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
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.math.LongMath.saturatedMultiply;
import static java.util.Objects.requireNonNull;

@ThreadSafe
public class DirectExchangeClient
        implements Closeable
{
    private static final Logger log = Logger.get(DirectExchangeClient.class);

    private final String selfAddress;
    private final DataIntegrityVerification dataIntegrityVerification;
    private final DataSize maxResponseSize;
    private final DataSize maxResponseContentLength;
    private final int concurrentRequestMultiplier;
    private final Duration maxErrorDuration;
    private final boolean acknowledgePages;
    private final HttpClient httpClient;
    private final Optional<ExchangeTransportClient> transportClient;
    // shared by the streams of all locations, when pages are streamed, or by the clients of all sources of a merge
    @Nullable
    private final ExchangeCreditController creditController;
    // a client of a merge reads one source, and reports to the shared controller when the merge takes a head page from it
    private final boolean mergeSource;
    @Nullable
    private volatile StreamingPageBufferClient mergeSourceClient;
    // a deduplicating buffer bounds its memory by spilling, so credit is released when it takes the pages
    private final boolean releaseCreditOnAdd;
    private final ScheduledExecutorService scheduledExecutor;

    @GuardedBy("this")
    private boolean noMoreLocations;

    private final Map<URI, PageBufferClient> allClients = new ConcurrentHashMap<>();

    @GuardedBy("this")
    private final Set<HttpPageBufferClient> queuedClients = new LinkedHashSet<>();
    @GuardedBy("this")
    private final Set<HttpPageBufferClient> runningClients = new LinkedHashSet<>();

    private final Set<PageBufferClient> completedClients = ConcurrentHashMap.newKeySet();
    private final DirectExchangeBuffer buffer;

    @GuardedBy("this")
    private long successfulRequests;
    @GuardedBy("this")
    private long averageBytesPerRequest;
    @GuardedBy("this")
    private boolean closed;
    @GuardedBy("this")
    private final TDigest requestDuration = new TDigest();

    @GuardedBy("memoryContextLock")
    @Nullable
    private LocalMemoryContext memoryContext;
    private final ReadWriteLock memoryContextLock = new ReentrantReadWriteLock();
    private final Lock memoryContextReadLock = memoryContextLock.readLock();
    private final Lock memoryContextWriteLock = memoryContextLock.writeLock();
    // the size of the buffer as of the last update that read it, which the charge of streamed pages adds to their credit
    @GuardedBy("memoryContextLock")
    private long bufferRetainedBytes;
    // serializes the updates of the charge of streamed pages that read the size of the buffer, which waits for a buffer that spills
    private final Lock bufferRetainedBytesLock = new ReentrantLock();
    private final Executor pageBufferClientCallbackExecutor;
    private final TaskFailureListener taskFailureListener;

    // DirectExchangeClientStatus.mergeWith assumes all clients have the same bufferCapacity.
    // Please change that method accordingly when this assumption becomes not true.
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
                Optional.empty(),
                DataSize.ofBytes(0),
                Optional.empty(),
                scheduledExecutor,
                memoryContext,
                pageBufferClientCallbackExecutor,
                taskFailureListener);
    }

    /**
     * @param transportClient streams the pages of each location, instead of pulling them with requests
     * @param maxStreamedBytes the memory budget of the streams, when pages are streamed
     * @param mergeCreditController the credit controller shared by the clients of all sources of a merge, when pages
     *         are streamed; the client then reads one source, and uses this budget instead of its own
     */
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
            Optional<ExchangeTransportClient> transportClient,
            DataSize maxStreamedBytes,
            Optional<ExchangeCreditController> mergeCreditController,
            ScheduledExecutorService scheduledExecutor,
            LocalMemoryContext memoryContext,
            Executor pageBufferClientCallbackExecutor,
            TaskFailureListener taskFailureListener)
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
        this.transportClient = requireNonNull(transportClient, "transportClient is null");
        requireNonNull(maxStreamedBytes, "maxStreamedBytes is null");
        requireNonNull(mergeCreditController, "mergeCreditController is null");
        checkArgument(mergeCreditController.isEmpty() || transportClient.isPresent(), "only streamed pages take credit from a merge");
        mergeSource = mergeCreditController.isPresent();
        if (mergeSource) {
            creditController = mergeCreditController.get();
            releaseCreditOnAdd = false;
        }
        else if (transportClient.isPresent()) {
            creditController = ExchangeCreditController.createUnordered(maxStreamedBytes.toBytes());
            releaseCreditOnAdd = buffer instanceof DeduplicatingDirectExchangeBuffer;
        }
        else {
            creditController = null;
            releaseCreditOnAdd = false;
        }
        this.scheduledExecutor = scheduledExecutor;
        this.memoryContext = memoryContext;
        this.pageBufferClientCallbackExecutor = requireNonNull(pageBufferClientCallbackExecutor, "pageBufferClientCallbackExecutor is null");
        this.taskFailureListener = requireNonNull(taskFailureListener, "taskFailureListener is null");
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

    public synchronized void addLocation(TaskId taskId, URI location, String nodeInstanceId)
    {
        requireNonNull(location, "location is null");
        requireNonNull(nodeInstanceId, "nodeInstanceId is null");

        // Ignore new locations after close
        // NOTE: this MUST happen before checking no more locations is checked
        if (closed) {
            return;
        }

        checkArgument(!allClients.containsKey(location), "location already exist: %s", location);

        checkState(!noMoreLocations, "No more locations already set");
        checkState(!mergeSource || allClients.isEmpty(), "a client of a merge reads one source");
        buffer.addTask(taskId);
        if (transportClient.isPresent()) {
            StreamingPageBufferClient client = new StreamingPageBufferClient(
                    selfAddress,
                    transportClient.get(),
                    dataIntegrityVerification,
                    maxErrorDuration,
                    taskId,
                    location,
                    nodeInstanceId,
                    creditController,
                    this::updateReservedMemory,
                    new ExchangeClientCallback(),
                    scheduledExecutor,
                    pageBufferClientCallbackExecutor);
            allClients.put(location, client);
            if (mergeSource) {
                mergeSourceClient = client;
            }
            client.start();
            return;
        }

        HttpPageBufferClient client = new HttpPageBufferClient(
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
        allClients.put(location, client);
        queuedClients.add(client);

        scheduleRequestIfNecessary();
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

        StreamingPageBufferClient mergeSourceClient = this.mergeSourceClient;
        if (page == null) {
            if (mergeSourceClient != null) {
                // the merge polls a source only while it holds no head page from it, so an empty poll means the source needs one
                mergeSourceClient.headNeeded();
            }
            return null;
        }

        // updating retained memory might be expensive, therefore it needs to be updated outside of exclusive lock
        // it is updated before the credit is released, so the clients of a merge never charge the page and the credit it frees at once
        updateRetainedMemory();
        if (mergeSourceClient != null) {
            mergeSourceClient.pagesConsumed(page.length());
        }
        else if (creditController != null && !releaseCreditOnAdd) {
            creditController.pagesConsumed(page.length());
        }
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

    @Override
    public synchronized void close()
    {
        if (closed) {
            return;
        }
        closed = true;

        if (creditController != null && !mergeSource) {
            // the credit the clients release as they close goes to no other client
            creditController.setMemoryBudget(0);
        }
        for (PageBufferClient client : allClients.values()) {
            closeQuietly(client);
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

    @VisibleForTesting
    synchronized int scheduleRequestIfNecessary()
    {
        // streams need no requests
        if (transportClient.isPresent()) {
            return 0;
        }

        if (queuedClients.isEmpty()) {
            return 0;
        }

        if ((buffer.isFinished() || buffer.isFailed()) && completedClients.size() == allClients.size()) {
            return 0;
        }

        long neededBytes = buffer.getRemainingCapacityInBytes();
        if (neededBytes <= 0) {
            return 0;
        }

        long reservedBytesForScheduledClients = runningClients.stream()
                .mapToLong(HttpPageBufferClient::getAverageRequestSizeInBytes)
                .sum();
        long maxBytesToRequest = saturatedMultiply(neededBytes, concurrentRequestMultiplier) - reservedBytesForScheduledClients;
        long projectedBytesToBeRequested = 0;
        int clientCount = 0;

        Iterator<HttpPageBufferClient> clientIterator = queuedClients.iterator();
        while (clientIterator.hasNext()) {
            HttpPageBufferClient client = clientIterator.next();
            if (projectedBytesToBeRequested >= maxBytesToRequest) {
                break;
            }
            projectedBytesToBeRequested += client.getAverageRequestSizeInBytes();

            client.scheduleRequest();

            // Remove the client from the queuedClient's set.
            clientIterator.remove();
            runningClients.add(client);

            clientCount++;
        }

        return clientCount;
    }

    public ListenableFuture<Void> isBlocked()
    {
        return buffer.isBlocked();
    }

    @VisibleForTesting
    Set<HttpPageBufferClient> getQueuedClients()
    {
        return queuedClients;
    }

    @VisibleForTesting
    Set<HttpPageBufferClient> getRunningClients()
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
            // streamed pages were charged to the credit controller when they arrived
            if (releaseCredit(pages)) {
                updateRetainedMemory();
            }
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
            // updating retained memory might be expensive, therefore it needs to be updated outside of exclusive lock
            updateRetainedMemory();
            // the credit this release grants to other clients is charged against the buffer as it is after the add
            if (releaseCreditOnAdd) {
                creditController.pagesConsumed(responseSize);
            }
        }

        synchronized (this) {
            if (closed || buffer.isFinished() || buffer.isFailed()) {
                return false;
            }

            successfulRequests++;
            // AVG_n = AVG_(n-1) * (n-1)/n + VALUE_n / n
            averageBytesPerRequest = (long) (1.0 * averageBytesPerRequest * (successfulRequests - 1) / successfulRequests + (double) responseSize / successfulRequests);
        }

        return true;
    }

    private void updateRetainedMemory()
    {
        if (creditController == null) {
            memoryContextReadLock.lock();
            try {
                if (memoryContext != null) {
                    memoryContext.setBytes(buffer.getRetainedSizeInBytes());
                }
            }
            finally {
                memoryContextReadLock.unlock();
            }
            return;
        }

        // the charge of streamed pages adds two values read apart, so updates take turns, and a total
        // computed before a page moved between them never overwrites one computed after
        bufferRetainedBytesLock.lock();
        try {
            // a received page leaves the reservation before it enters the buffer, so reading the buffer first never counts it twice
            long retainedBytes = buffer.getRetainedSizeInBytes();
            memoryContextWriteLock.lock();
            try {
                bufferRetainedBytes = retainedBytes;
                if (memoryContext != null) {
                    // streamed pages are reserved before they are sent, so the reservation is charged too
                    memoryContext.setBytes(retainedBytes + reservedBytes());
                }
            }
            finally {
                memoryContextWriteLock.unlock();
            }
        }
        finally {
            bufferRetainedBytesLock.unlock();
        }
    }

    /**
     * Charges the credit reserved for streamed pages as it is now, with the size of the buffer as
     * of the last update that read it, so it never waits for a buffer that spills. Credit granted
     * to a client is charged before the client sends the grant, on a thread that must not block.
     */
    private void updateReservedMemory()
    {
        memoryContextWriteLock.lock();
        try {
            if (memoryContext != null) {
                memoryContext.setBytes(bufferRetainedBytes + reservedBytes());
            }
        }
        finally {
            memoryContextWriteLock.unlock();
        }
    }

    private long reservedBytes()
    {
        if (mergeSource) {
            // the controller is shared by the clients of all sources of the merge, so each charges the credit of its own stream
            StreamingPageBufferClient mergeSourceClient = this.mergeSourceClient;
            return mergeSourceClient == null ? 0 : mergeSourceClient.getReservedBytes();
        }
        if (creditController == null) {
            return 0;
        }
        return creditController.getReservedBytes();
    }

    /**
     * Returns whether the pages released credit.
     */
    private boolean releaseCredit(List<Slice> pages)
    {
        if (creditController == null) {
            return false;
        }
        long bytes = 0;
        for (Slice page : pages) {
            bytes += page.length();
        }
        if (bytes == 0) {
            return false;
        }
        StreamingPageBufferClient mergeSourceClient = this.mergeSourceClient;
        if (mergeSourceClient != null) {
            mergeSourceClient.pagesConsumed(bytes);
        }
        else {
            creditController.pagesConsumed(bytes);
        }
        return true;
    }

    private void releaseMemoryContext()
    {
        memoryContextWriteLock.lock();
        try {
            if (memoryContext != null) {
                memoryContext.setBytes(0);
                // prevent further memory allocations
                memoryContext = null;
            }
        }
        finally {
            memoryContextWriteLock.unlock();
        }
    }

    private synchronized void requestComplete(HttpPageBufferClient client)
    {
        requestDuration.add(client.getLastRequestDurationMillis());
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
        public void requestComplete(HttpPageBufferClient client)
        {
            requireNonNull(client, "client is null");
            DirectExchangeClient.this.requestComplete(client);
        }

        @Override
        public void clientFinished(PageBufferClient client)
        {
            DirectExchangeClient.this.clientFinished(client);
            releasedCredit();
        }

        @Override
        public void clientFailed(PageBufferClient client, Throwable cause)
        {
            requireNonNull(client, "client is null");
            requireNonNull(cause, "cause is null");
            DirectExchangeClient.this.clientFailed(client, cause);
            releasedCredit();
        }

        private void releasedCredit()
        {
            // a stream that ends releases the credit it did not use
            if (creditController != null) {
                updateRetainedMemory();
            }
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
