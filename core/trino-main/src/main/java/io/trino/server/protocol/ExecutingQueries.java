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
package io.trino.server.protocol;

import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.execution.QueryManager;
import io.trino.execution.QueryManagerConfig;
import io.trino.spi.QueryId;
import jakarta.annotation.PreDestroy;
import jakarta.ws.rs.NotFoundException;
import org.weakref.jmx.Managed;

import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.concurrent.Threads.threadsNamed;
import static io.trino.server.protocol.Slug.Context.EXECUTING_QUERY;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// The dispatched queries whose results a client has started to fetch.
public class ExecutingQueries
{
    private static final Logger log = Logger.get(ExecutingQueries.class);

    private final QueryManager queryManager;
    private final ProtocolQueryFactory queryFactory;
    private final ConcurrentMap<QueryId, Query> queries = new ConcurrentHashMap<>();
    private final ScheduledExecutorService queryPurger = newSingleThreadScheduledExecutor(threadsNamed("execution-query-purger"));

    @Inject
    public ExecutingQueries(QueryManager queryManager, ProtocolQueryFactory queryFactory, QueryManagerConfig config)
    {
        this.queryManager = requireNonNull(queryManager, "queryManager is null");
        this.queryFactory = requireNonNull(queryFactory, "queryFactory is null");
        long clientTimeoutNanos = config.getClientTimeout().roundTo(NANOSECONDS);

        queryPurger.scheduleWithFixedDelay(
                () -> {
                    try {
                        for (QueryId queryId : queries.keySet()) {
                            // forget about this query if the query manager is no longer tracking it
                            if (!queryManager.hasQuery(queryId)) {
                                Query query = queries.remove(queryId);
                                if (query != null) {
                                    query.dispose();
                                }
                            }
                        }
                    }
                    catch (Throwable e) {
                        log.warn(e, "Error removing old queries");
                    }

                    try {
                        for (Query query : queries.values()) {
                            query.markResultsConsumedIfReady();
                        }
                    }
                    catch (Throwable e) {
                        log.warn(e, "Error marking results consumed");
                    }

                    try {
                        for (Query query : queries.values()) {
                            query.getStartedMessages().ifPresent(messages -> messages.releaseExpired(clientTimeoutNanos));
                        }
                    }
                    catch (Throwable e) {
                        log.warn(e, "Error releasing result stream messages");
                    }
                },
                200,
                200,
                MILLISECONDS);
    }

    @PreDestroy
    public void stop()
    {
        queryPurger.shutdownNow();
    }

    /// The size of all messages that result streams keep until their clients have them.
    @Managed
    public long getRetainedResultStreamBytes()
    {
        return queries.values().stream()
                .flatMap(query -> query.getStartedMessages().stream())
                .mapToLong(ResultStreamMessages::getRetainedBytes)
                .sum();
    }

    Optional<Query> getStartedQuery(QueryId queryId)
    {
        return Optional.ofNullable(queries.get(queryId));
    }

    Query getQuery(QueryId queryId, String slug, long token)
    {
        Query query = queries.get(queryId);
        if (query != null) {
            if (!query.isSlugValid(slug, token)) {
                throw new NotFoundException("Query not found");
            }
            return query;
        }

        // this is the first time the query has been accessed on this coordinator
        Session session;
        Slug querySlug;
        try {
            session = queryManager.getQuerySession(queryId);
            querySlug = queryManager.getQuerySlug(queryId);
            if (!querySlug.isValid(EXECUTING_QUERY, slug, token)) {
                throw new NotFoundException("Query not found");
            }
        }
        catch (NoSuchElementException e) {
            throw new NotFoundException("Query not found");
        }

        return queries.computeIfAbsent(queryId, _ -> queryFactory.createQuery(session, querySlug));
    }
}
