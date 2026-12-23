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
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.SequencedSet;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Grants upstream streams byte credit, so that an exchange never authorizes more
 * data than its memory budget can hold: {@code usedBytes + reservedBytes <= budget},
 * where used bytes are received and not yet consumed, and reserved bytes are granted
 * and not yet received.
 * <p>
 * Each stream carries one credit total that only grows. The producer sends a page
 * when it fits in its unused credit, and otherwise announces the page size and waits.
 * The transport reports a stream's events in the order the producer sent them, so the
 * first page received after an announcement is the announced page.
 * An unordered exchange grants credit in one of two modes, chosen on every pass from
 * the budget and the number of active streams:
 * <ul>
 * <li>Eager credit, when half of each stream's share of the budget is at least
 * 512 KB: that half share, capped at 4 MB, is the stream's window, and a stream that
 * has used half its window is topped back up to the full window, so pages flow
 * without waiting for an announcement. The windows fill at most half the budget
 * in total, even when streams are added one at a time, and each is offered a
 * window sized for the streams present then.</li>
 * <li>Size notify, otherwise: a stream is granted exactly the size of the page it
 * announced, so idle streams hold no credit.</li>
 * </ul>
 * A merge grants eager credit only to the stream it consumed from most recently, topped
 * up to the same window within the same half of the budget, because windows for every
 * stream would spread the budget over streams the merge is not reading from. Its other
 * streams use size notify, so a stream that is not winning the merge still gets one page
 * per round trip.
 * An unordered exchange serves announced pages first, in arrival order, and grants no
 * eager credit while one waits. Two exceptions to the budget keep the exchange live:
 * <ul>
 * <li>Unordered: when nothing is buffered and no announced page is on its way, the
 * first waiting page is granted even if it does not fit, so a page larger than the
 * budget, or one blocked by credit an idle stream holds, still arrives. The budget
 * is then exceeded by at most that one page.</li>
 * <li>Ordered (merge): a stream that needs a head page, because the merge holds no page
 * from it and nothing is buffered to take one from, is always granted its next page,
 * since the merge cannot emit anything until every stream has one. A page the merge
 * took is no longer charged, and the stream needs no other head until the merge is
 * done with it, so the budget is exceeded by at most one page per stream. Head pages
 * are served before any prefetch, and prefetch goes to the stream the merge consumed
 * from most recently, so a stream that wins the merge is not held behind announcements
 * from streams the merge rarely reads. A page larger than the budget arrives only as a
 * head page, and holds up no prefetch.</li>
 * </ul>
 * A budget of zero pauses the exchange: nothing more is granted, and credit already
 * granted drains. Credit cannot be revoked, so lowering the budget below what is
 * already granted stops eager credit and prefetch until usage falls back under it,
 * while the two exceptions above still apply to any positive budget.
 */
@ThreadSafe
public final class ExchangeCreditController
{
    private static final long MIN_EAGER_WINDOW = 512 * 1024;
    private static final long MAX_EAGER_WINDOW = 4 * 1024 * 1024;

    /**
     * Sends credit to the producer of one stream.
     */
    @FunctionalInterface
    public interface CreditListener
    {
        /**
         * Allows the producer to send pages until it has sent {@code grantedBytes} in total.
         * Called without holding the controller lock, so calls for one stream may arrive out
         * of order, and may arrive after the stream finished; a total lower than one already
         * delivered must be ignored. Must not block or throw, and may call back into the
         * controller only from another thread, since a transport answering a grant on the
         * same thread could recurse through the controller without bound. If a listener
         * throws a {@link RuntimeException} anyway, the other grants of the pass are still
         * sent before the first exception is rethrown; an {@link Error} propagates at once.
         */
        void grant(long grantedBytes);
    }

    private final boolean ordered;

    @GuardedBy("this")
    private long memoryBudget;
    @GuardedBy("this")
    private long usedBytes;
    @GuardedBy("this")
    private long reservedBytes;
    @GuardedBy("this")
    private long peakBytes;
    // streams granted credit for an announced page that has not arrived yet
    @GuardedBy("this")
    private int announcedPagesInFlight;
    // started streams that have not finished, in eager credit order, or for a merge, most recently consumed first
    @GuardedBy("this")
    private final SequencedSet<Stream> streams = new LinkedHashSet<>();
    // started streams with an announced page that is not covered by credit, in arrival order
    @GuardedBy("this")
    private final Set<Stream> waitingStreams = new LinkedHashSet<>();
    // identifies a scheduling pass, so a stream granted twice in one pass gets one grant
    @GuardedBy("this")
    private long schedulePass;
    // for a merge, the unfinished stream the merge consumed from most recently
    @GuardedBy("this")
    @Nullable
    private Stream lastConsumedStream;

    /**
     * Creates a controller for an exchange whose consumer takes pages from all streams in any order.
     */
    public static ExchangeCreditController createUnordered(long memoryBudget)
    {
        return new ExchangeCreditController(memoryBudget, false);
    }

    /**
     * Creates a controller for a merge, which needs a page from every stream to make progress.
     */
    public static ExchangeCreditController createOrdered(long memoryBudget)
    {
        return new ExchangeCreditController(memoryBudget, true);
    }

    private ExchangeCreditController(long memoryBudget, boolean ordered)
    {
        checkArgument(memoryBudget >= 0, "memoryBudget is negative: %s", memoryBudget);
        this.memoryBudget = memoryBudget;
        this.ordered = ordered;
    }

    /**
     * Creates a stream. It receives no credit until {@link Stream#start()}, so the
     * caller can store the returned handle before the listener is first called.
     */
    public Stream createStream(CreditListener listener)
    {
        return new Stream(listener);
    }

    /**
     * Releases pages the consumer took from the shared buffer of an unordered exchange.
     */
    public void pagesConsumed(long bytes)
    {
        checkArgument(bytes > 0, "bytes must be positive: %s", bytes);
        List<Grant> grants;
        synchronized (this) {
            checkState(!ordered, "an ordered exchange consumes pages per stream");
            release(bytes);
            grants = schedule();
        }
        send(grants);
    }

    public void setMemoryBudget(long bytes)
    {
        checkArgument(bytes >= 0, "bytes is negative: %s", bytes);
        List<Grant> grants;
        synchronized (this) {
            memoryBudget = bytes;
            grants = schedule();
        }
        send(grants);
    }

    @VisibleForTesting
    synchronized long getUsedBytes()
    {
        return usedBytes;
    }

    public synchronized long getReservedBytes()
    {
        return reservedBytes;
    }

    /**
     * Highest {@code usedBytes + reservedBytes} the controller has allowed.
     */
    @VisibleForTesting
    synchronized long getPeakBytes()
    {
        return peakBytes;
    }

    @GuardedBy("this")
    @Nullable
    private List<Grant> schedule()
    {
        if (memoryBudget == 0) {
            return null;
        }
        schedulePass++;
        if (ordered) {
            return scheduleMerge();
        }

        List<Grant> grants = null;
        Iterator<Stream> iterator = waitingStreams.iterator();
        while (iterator.hasNext()) {
            Stream stream = iterator.next();
            // when nothing is buffered and no announced page is on its way, the first waiting page is admitted even if it does not fit
            if (!fits(stream) && (usedBytes > 0 || announcedPagesInFlight > 0)) {
                // later streams wait behind this one, so a large page is not starved by small ones
                break;
            }
            grants = admit(grants, stream);
            iterator.remove();
        }

        long window = eagerWindow();
        if (window > 0 && waitingStreams.isEmpty()) {
            // offer free memory round robin: inspected streams move to the back, and a stream that does not fit stays first
            for (int remaining = streams.size(); remaining > 0; remaining--) {
                Stream stream = streams.getFirst();
                long grantBytes = topUpBytes(stream, window);
                if (grantBytes > 0) {
                    if (!eagerGrantFits(grantBytes)) {
                        break;
                    }
                    grants = grant(grants, stream, grantBytes);
                }
                streams.addLast(streams.removeFirst());
            }
        }
        return grants;
    }

    @GuardedBy("this")
    @Nullable
    private List<Grant> scheduleMerge()
    {
        List<Grant> grants = null;
        // head pages first and regardless of the budget, because the merge cannot emit anything until every stream has one
        Iterator<Stream> iterator = waitingStreams.iterator();
        while (iterator.hasNext()) {
            Stream stream = iterator.next();
            if (stream.needsHead && stream.bufferedBytes == 0) {
                grants = admit(grants, stream);
                iterator.remove();
            }
        }

        // the stream that wins the merge is topped up like an eager window, so its pages flow without an announcement each
        long window = eagerWindow();
        if (window > 0 && lastConsumedStream != null) {
            long grantBytes = topUpBytes(lastConsumedStream, window);
            if (grantBytes > 0 && eagerGrantFits(grantBytes)) {
                grants = grant(grants, lastConsumedStream, grantBytes);
            }
        }
        if (waitingStreams.isEmpty()) {
            return grants;
        }

        // then prefetch within the budget, from the stream the merge consumed from most recently first
        for (Stream stream : streams) {
            if (waitingStreams.contains(stream)) {
                if (!fits(stream)) {
                    if (exceedsBudget(stream)) {
                        // the page never fits, and arrives once the merge needs it as a head page
                        continue;
                    }
                    // later streams wait behind this one, so a large page is not starved by small ones
                    break;
                }
                waitingStreams.remove(stream);
                grants = admit(grants, stream);
            }
        }
        return grants;
    }

    @GuardedBy("this")
    private boolean exceedsBudget(Stream stream)
    {
        return stream.nextPageBytes - stream.outstandingBytes() > memoryBudget;
    }

    @GuardedBy("this")
    private boolean fits(Stream stream)
    {
        long neededBytes = stream.nextPageBytes - stream.outstandingBytes();
        return neededBytes <= 0 || neededBytes <= freeBytes();
    }

    /**
     * Grants the stream the credit its announced page still needs. The caller removes it from the waiting streams.
     */
    @GuardedBy("this")
    @Nullable
    private List<Grant> admit(@Nullable List<Grant> grants, Stream stream)
    {
        long neededBytes = stream.nextPageBytes - stream.outstandingBytes();
        if (neededBytes > 0) {
            grants = grant(grants, stream, neededBytes);
        }
        stream.setAnnouncedPageInFlight();
        return grants;
    }

    /**
     * Returns the credit that tops the stream up to the window, or zero while the stream has
     * used less than half of it, which sends one grant per several pages instead of one per page.
     */
    @GuardedBy("this")
    private long topUpBytes(Stream stream, long window)
    {
        long outstandingBytes = stream.outstandingBytes();
        if (outstandingBytes > window / 2) {
            return 0;
        }
        return window - outstandingBytes;
    }

    @GuardedBy("this")
    private long eagerWindow()
    {
        // windows fill at most half the budget, leaving the rest for received pages and for streams added later
        long window = min(memoryBudget / max(streams.size(), 1) / 2, MAX_EAGER_WINDOW);
        if (window < MIN_EAGER_WINDOW) {
            return 0;
        }
        return window;
    }

    /**
     * Whether eager credit of this many bytes fits in the free memory, and keeps the credit granted
     * and not yet used within half the budget. A window is sized for the streams present when it is
     * granted, so without the second bound, streams added one at a time would fill nearly the whole
     * budget with the windows of the first ones.
     */
    @GuardedBy("this")
    private boolean eagerGrantFits(long grantBytes)
    {
        return grantBytes <= freeBytes() && reservedBytes + grantBytes <= memoryBudget / 2;
    }

    @GuardedBy("this")
    private long freeBytes()
    {
        return memoryBudget - usedBytes - reservedBytes;
    }

    /**
     * Adds credit to the stream, and returns the grants to send for this pass, holding one per stream.
     */
    @GuardedBy("this")
    private List<Grant> grant(@Nullable List<Grant> grants, Stream stream, long bytes)
    {
        long grantedBytes = addExact(stream.grantedBytes, bytes);
        long newReservedBytes = addExact(reservedBytes, bytes);
        long newPeakBytes = max(peakBytes, addExact(usedBytes, newReservedBytes));
        stream.grantedBytes = grantedBytes;
        reservedBytes = newReservedBytes;
        peakBytes = newPeakBytes;

        if (grants == null) {
            grants = new ArrayList<>();
        }
        Grant grant = new Grant(stream.listener, grantedBytes);
        if (stream.grantPass == schedulePass) {
            grants.set(stream.grantIndex, grant);
        }
        else {
            stream.grantPass = schedulePass;
            stream.grantIndex = grants.size();
            grants.add(grant);
        }
        return grants;
    }

    @GuardedBy("this")
    private void release(long bytes)
    {
        checkState(bytes <= usedBytes, "consumed %s bytes but only %s are buffered", bytes, usedBytes);
        usedBytes -= bytes;
    }

    private static void send(@Nullable List<Grant> grants)
    {
        if (grants == null) {
            return;
        }
        // credit is already reserved, so every stream must hear about it even if another listener fails;
        // an Error is not caught and stops the dispatch at once
        RuntimeException failure = null;
        for (Grant grant : grants) {
            try {
                grant.listener().grant(grant.grantedBytes());
            }
            catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                }
                else if (failure != e) {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private record Grant(CreditListener listener, long grantedBytes) {}

    /**
     * Credit state of one upstream stream. The transport reports what the producer
     * announced and sent; a merge also reports what it consumed from the stream.
     * Once the stream finished, announcements are ignored and received pages are
     * rejected, so a transport racing a close drops what arrives late.
     */
    @ThreadSafe
    public final class Stream
    {
        private final CreditListener listener;

        @GuardedBy("ExchangeCreditController.this")
        private boolean started;
        @GuardedBy("ExchangeCreditController.this")
        private boolean finished;
        @GuardedBy("ExchangeCreditController.this")
        private long grantedBytes;
        @GuardedBy("ExchangeCreditController.this")
        private long receivedBytes;
        // received and not yet consumed; tracked only for a merge
        @GuardedBy("ExchangeCreditController.this")
        private long bufferedBytes;
        // the merge holds no page from this stream; tracked only for a merge
        @GuardedBy("ExchangeCreditController.this")
        private boolean needsHead = true;
        @GuardedBy("ExchangeCreditController.this")
        private long nextPageBytes;
        @GuardedBy("ExchangeCreditController.this")
        private boolean announcedPageInFlight;
        @GuardedBy("ExchangeCreditController.this")
        private long grantPass;
        // position of this stream's grant in the list of the pass that last granted it
        @GuardedBy("ExchangeCreditController.this")
        private int grantIndex;

        private Stream(CreditListener listener)
        {
            this.listener = requireNonNull(listener, "listener is null");
        }

        /**
         * Makes the stream eligible for credit, including for a page it announced
         * before starting. The listener may be called from now on.
         */
        public void start()
        {
            List<Grant> grants;
            synchronized (ExchangeCreditController.this) {
                checkState(!started, "stream already started");
                started = true;
                if (finished) {
                    return;
                }
                streams.addLast(this);
                if (nextPageBytes > 0) {
                    waitingStreams.add(this);
                }
                grants = schedule();
            }
            send(grants);
        }

        /**
         * The producer has a page of this size ready and not enough credit to send it.
         * A page holds at most {@link Integer#MAX_VALUE} bytes, which keeps every credit
         * total a scheduling pass computes far from overflow. Ignored once the stream finished.
         */
        public void pageReady(long pageBytes)
        {
            checkArgument(pageBytes > 0 && pageBytes <= Integer.MAX_VALUE, "pageBytes must be between 1 and %s: %s", Integer.MAX_VALUE, pageBytes);
            List<Grant> grants;
            synchronized (ExchangeCreditController.this) {
                if (finished) {
                    return;
                }
                // the credit that covers the page must not overflow
                addExact(receivedBytes, pageBytes);
                nextPageBytes = pageBytes;
                if (!started) {
                    return;
                }
                waitingStreams.add(this);
                grants = schedule();
            }
            send(grants);
        }

        /**
         * The producer's pages arrived. Returns false, charging nothing, once the
         * stream finished; the caller must then drop the pages.
         */
        public boolean pagesReceived(long bytes)
        {
            checkArgument(bytes > 0, "bytes must be positive: %s", bytes);
            List<Grant> grants;
            synchronized (ExchangeCreditController.this) {
                if (finished) {
                    return false;
                }
                checkState(bytes <= outstandingBytes(), "producer sent %s bytes but has only %s bytes of credit", bytes, outstandingBytes());
                checkState(bytes >= nextPageBytes, "producer sent %s bytes before its announced page of %s bytes", bytes, nextPageBytes);
                long newUsedBytes = addExact(usedBytes, bytes);
                receivedBytes += bytes;
                reservedBytes -= bytes;
                usedBytes = newUsedBytes;
                if (ordered) {
                    bufferedBytes += bytes;
                }
                // the announced page, if any, was the first page sent
                nextPageBytes = 0;
                waitingStreams.remove(this);
                clearAnnouncedPageInFlight();
                grants = schedule();
            }
            send(grants);
            return true;
        }

        /**
         * Releases pages the merge took from this stream. The page the merge took becomes
         * its head page for the stream, so the stream no longer needs one, and it moves
         * ahead of the other streams for prefetch, and is the one that gets eager credit.
         * Only for an ordered exchange.
         */
        public void pagesConsumed(long bytes)
        {
            checkArgument(bytes > 0, "bytes must be positive: %s", bytes);
            List<Grant> grants;
            synchronized (ExchangeCreditController.this) {
                checkState(ordered, "an unordered exchange consumes pages from the shared buffer");
                checkState(bytes <= bufferedBytes, "consumed %s bytes but only %s are buffered from the stream", bytes, bufferedBytes);
                release(bytes);
                bufferedBytes -= bytes;
                needsHead = false;
                // a finished stream is no longer scheduled
                if (streams.contains(this)) {
                    streams.addFirst(this);
                    lastConsumedStream = this;
                }
                grants = schedule();
            }
            send(grants);
        }

        /**
         * The merge is done with its head page for this stream and found nothing buffered
         * to take the next one from, so the stream's next page is granted even if it does
         * not fit in the budget. A stream starts out needing a head page, and
         * {@link #pagesConsumed} supplies one. Only for an ordered exchange.
         */
        public void headNeeded()
        {
            List<Grant> grants;
            synchronized (ExchangeCreditController.this) {
                checkState(ordered, "an unordered exchange has no head pages");
                if (finished || needsHead) {
                    return;
                }
                needsHead = true;
                grants = schedule();
            }
            send(grants);
        }

        /**
         * Credit granted to this stream and not yet used by received pages, which is zero once
         * the stream finished. The reserved bytes of the controller are the sum over its streams.
         */
        public long getReservedBytes()
        {
            synchronized (ExchangeCreditController.this) {
                if (finished) {
                    return 0;
                }
                return outstandingBytes();
            }
        }

        /**
         * The stream delivered its last page, failed, or was closed. Unused credit is released.
         * Pages already received stay charged until they are consumed.
         */
        public void finished()
        {
            List<Grant> grants;
            synchronized (ExchangeCreditController.this) {
                if (finished) {
                    return;
                }
                finished = true;
                reservedBytes -= outstandingBytes();
                streams.remove(this);
                if (lastConsumedStream == this) {
                    lastConsumedStream = null;
                }
                waitingStreams.remove(this);
                clearAnnouncedPageInFlight();
                grants = schedule();
            }
            send(grants);
        }

        /**
         * A new producer serves the stream before any page was received, such as the task on a
         * restarted node. A page announced by the previous producer is not coming, and the new
         * producer announces its own. The new producer counts credit from its own start, so the
         * credit granted to the previous one is released, and returned for the caller to leave
         * out of what it grants the new producer; the stream's credit total keeps growing.
         */
        public long producerReplaced()
        {
            List<Grant> grants;
            long releasedBytes;
            synchronized (ExchangeCreditController.this) {
                if (finished) {
                    return 0;
                }
                releasedBytes = outstandingBytes();
                reservedBytes -= releasedBytes;
                receivedBytes = grantedBytes;
                nextPageBytes = 0;
                waitingStreams.remove(this);
                clearAnnouncedPageInFlight();
                grants = schedule();
            }
            send(grants);
            return releasedBytes;
        }

        @GuardedBy("ExchangeCreditController.this")
        private long outstandingBytes()
        {
            return grantedBytes - receivedBytes;
        }

        @GuardedBy("ExchangeCreditController.this")
        private void setAnnouncedPageInFlight()
        {
            if (!announcedPageInFlight) {
                announcedPageInFlight = true;
                announcedPagesInFlight++;
            }
        }

        @GuardedBy("ExchangeCreditController.this")
        private void clearAnnouncedPageInFlight()
        {
            if (announcedPageInFlight) {
                announcedPageInFlight = false;
                announcedPagesInFlight--;
            }
        }
    }
}
