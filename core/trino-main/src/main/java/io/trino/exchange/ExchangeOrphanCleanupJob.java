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
package io.trino.exchange;

import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Inject;
import io.airlift.concurrent.Threads;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.dispatcher.DispatchManager;
import io.trino.server.BasicQueryInfo;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.exchange.ExchangeOrphanCleanup;
import jakarta.annotation.PreDestroy;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

public class ExchangeOrphanCleanupJob
{
    private static final Logger log = Logger.get(ExchangeOrphanCleanupJob.class);
    private static final String TIMESTAMP_FORMAT = "yyyyMMdd_HHmmss";
    private static final DateTimeFormatter QUERY_ID_TIMESTAMP_FORMATTER = DateTimeFormatter.ofPattern(TIMESTAMP_FORMAT).withZone(ZoneOffset.UTC);
    private static final long INITIAL_DELAY = 2 * 60 * 1000;
    private final DispatchManager dispatchManager;
    private final ExchangeManagerRegistry exchangeManagerRegistry;
    private final boolean enabled;
    private final Duration interval;
    private final Duration retention;
    private final ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, Threads.daemonThreadsNamed("exchange-orphan-cleanup"));
    private final AtomicBoolean started = new AtomicBoolean();

    @Inject
    public ExchangeOrphanCleanupJob(
            DispatchManager dispatchManager,
            ExchangeManagerRegistry exchangeManagerRegistry,
            ExchangeManagerConfig config)
    {
        this.dispatchManager = requireNonNull(dispatchManager, "dispatchManager is null");
        this.exchangeManagerRegistry = requireNonNull(exchangeManagerRegistry, "exchangeManagerRegistry is null");
        requireNonNull(config, "config is null");
        this.enabled = config.isRemoveOrphanFilesEnabled();
        this.interval = config.getRemoveOrphanFilesInterval();
        this.retention = config.getRemoveOrphanFilesMinRetention();
    }

    public void start()
    {
        if (!enabled || started.getAndSet(true)) {
            return;
        }

        try {
            if (!(exchangeManagerRegistry.getExchangeManager() instanceof ExchangeOrphanCleanup orphanCleanup)) {
                log.warn("Exchange orphan cleanup job skipped. Exchange manager does not support orphan cleanup.");
                return;
            }
            executor.scheduleWithFixedDelay(() -> {
                try {
                    cleanup(orphanCleanup);
                }
                catch (Throwable e) {
                    log.warn(e, "Error cleaning orphan exchange files");
                }
            }, INITIAL_DELAY, interval.toMillis(), MILLISECONDS);
        }
        catch (TrinoException e) {
            log.warn(e, "Exchange orphan cleanup job skipped. Exchange manager is not configured.");
        }
    }

    @PreDestroy
    public void stop()
    {
        executor.shutdownNow();
    }

    void cleanup(ExchangeOrphanCleanup orphanCleanup)
    {
        cleanup(dispatchManager.getQueries(), orphanCleanup);
    }

    void cleanup(List<BasicQueryInfo> queries, ExchangeOrphanCleanup orphanCleanup)
    {
        log.info("Exchange orphan cleanup job started.");
        Set<QueryId> activeQueryIds = queries.stream()
                .filter(queryInfo -> !queryInfo.getState().isDone())
                .map(BasicQueryInfo::getQueryId)
                .collect(toImmutableSet());
        Instant retentionThreshold = Instant.now().minusMillis(retention.toMillis());
        Predicate<QueryId> isOrphaned = queryId -> !activeQueryIds.contains(queryId) &&
                extractQueryInstant(queryId)
                        .filter(queryInstant -> queryInstant.isBefore(retentionThreshold))
                        .isPresent();

        CompletableFuture<Void> future = orphanCleanup.deleteOrphanedData(isOrphaned);
        try {
            future.get(interval.toMillis(), MILLISECONDS);
        }
        catch (InterruptedException _) {
            future.cancel(true);
            Thread.currentThread().interrupt();
        }
        catch (TimeoutException _) {
            future.cancel(true);
            log.warn("Deletion of orphaned exchange data did not finish within %s and was cancelled", interval);
        }
        catch (ExecutionException e) {
            log.warn(e.getCause(), "Unable to delete orphaned exchange data");
        }
    }

    @VisibleForTesting
    static Optional<Instant> extractQueryInstant(QueryId queryId)
    {
        String id = queryId.id();
        if (id.length() < TIMESTAMP_FORMAT.length()) {
            return Optional.empty();
        }
        try {
            return Optional.of(Instant.from(QUERY_ID_TIMESTAMP_FORMATTER.parse(id.substring(0, TIMESTAMP_FORMAT.length()))));
        }
        catch (DateTimeParseException _) {
            return Optional.empty();
        }
    }
}
