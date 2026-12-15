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
package io.trino.cli;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import io.trino.cli.MetadataCompleter.Metadata;
import io.trino.cli.MetadataCompleter.TableName;
import io.trino.client.ClientSession;
import io.trino.client.ClientTypeSignature;
import io.trino.client.Column;
import io.trino.client.QueryError;
import io.trino.client.QueryResults;
import io.trino.client.StatementStats;
import io.trino.client.TypedQueryData;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.junit5.StartStop;
import org.jline.reader.Candidate;
import org.jline.reader.ParsedLine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.net.URI;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static io.trino.cli.MetadataCompleter.complete;
import static io.trino.cli.MetadataCompleter.queryMetadata;
import static io.trino.cli.TestQueryRunner.createClientSession;
import static io.trino.cli.TestQueryRunner.createQueryRunner;
import static io.trino.cli.TestQueryRunner.createTrinoUri;
import static io.trino.client.ClientStandardTypes.VARCHAR;
import static io.trino.client.TrinoJsonCodec.jsonCodec;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.jline.reader.Parser.ParseContext.COMPLETE;

@TestInstance(TestInstance.Lifecycle.PER_METHOD)
public class TestMetadataCompleter
{
    private static final Map<String, List<String>> METADATA_QUERIES = ImmutableMap.<String, List<String>>builder()
            .put("SHOW CATALOGS", ImmutableList.of("hive", "tpch"))
            .put("SHOW SCHEMAS FROM \"tpch\"", ImmutableList.of("tiny", "sf1"))
            .put("SHOW TABLES FROM \"tpch\".\"tiny\"", ImmutableList.of("nation", "region"))
            .put("SHOW COLUMNS FROM \"tpch\".\"tiny\".\"nation\"", ImmutableList.of("nationkey", "name", "regionkey"))
            .buildOrThrow();

    @StartStop
    private final MockWebServer server = new MockWebServer();

    private final TestingMetadata metadata = new TestingMetadata();

    @Test
    public void testCatalogsWithoutSession()
    {
        assertThat(values(Optional.empty(), Optional.empty(), "SELECT * FROM |")).containsExactly("hive", "tpch", "abs", "nullif");
        assertThat(values(Optional.empty(), Optional.empty(), "SELECT * FROM t|")).containsExactly("tpch");
    }

    @Test
    public void testSchemasAndTables()
    {
        assertThat(values(Optional.empty(), Optional.empty(), "SELECT * FROM tpch.|")).containsExactly("tpch.tiny", "tpch.sf1");
        assertThat(values(Optional.empty(), Optional.empty(), "SELECT * FROM tpch.tiny.n|")).containsExactly("tpch.tiny.nation");
        assertThat(values(Optional.of("tpch"), Optional.empty(), "SELECT * FROM tiny.r|")).containsExactly("tiny.region");
        assertThat(values(Optional.of("tpch"), Optional.of("tiny"), "SELECT * FROM n|")).containsExactly("nation", "nullif");
    }

    @Test
    public void testCatalogAndSchemaAreNotTerminated()
    {
        assertThat(candidates(Optional.empty(), Optional.empty(), "SELECT * FROM tp|"))
                .extracting(Candidate::complete)
                .containsExactly(false);
    }

    @Test
    public void testUseStatement()
    {
        assertThat(values(Optional.of("hive"), Optional.of("config"), "USE |")).containsExactly("hive", "tpch", "config", "web");
        assertThat(values(Optional.empty(), Optional.empty(), "use tpch.t|")).containsExactly("tpch.tiny");
        assertThat(candidates(Optional.empty(), Optional.empty(), "USE tpch.t|"))
                .extracting(Candidate::complete)
                .containsExactly(true);
    }

    @Test
    public void testColumnsOfReferencedTables()
    {
        assertThat(values(Optional.of("tpch"), Optional.of("tiny"), "SELECT * FROM nation WHERE re|")).containsExactly("region", "regionkey");
        assertThat(values(Optional.empty(), Optional.empty(), "SELECT na| FROM tpch.tiny.nation")).containsExactly("nationkey", "name");
        assertThat(values(Optional.of("hive"), Optional.of("config"), "SELECT k| FROM settings JOIN tpch.tiny.nation ON true")).containsExactly("key");
        assertThat(values(Optional.of("hive"), Optional.of("web"), "SELECT count(k| FROM config.settings")).containsExactly("key");
    }

    @Test
    public void testQualifiedColumns()
    {
        assertThat(values(Optional.of("tpch"), Optional.of("tiny"), "SELECT n.n| FROM nation n")).containsExactly("n.nationkey", "n.name");
        assertThat(values(Optional.of("tpch"), Optional.of("tiny"), "SELECT r.c| FROM nation JOIN region AS r ON true")).containsExactly("r.comment");
        assertThat(values(Optional.of("tpch"), Optional.of("tiny"), "SELECT nation.r| FROM nation WHERE true")).containsExactly("nation.regionkey");
        assertThat(values(Optional.of("tpch"), Optional.empty(), "SELECT tiny.region.c|")).containsExactly("tiny.region.comment");
        assertThat(values(Optional.empty(), Optional.empty(), "SELECT hive.config.settings.v|")).containsExactly("hive.config.settings.value");
    }

    @Test
    public void testCompletionKeepsTextAfterCursor()
    {
        assertThat(completeLine(Optional.of("tpch"), Optional.of("tiny"), "SELECT n.reg|, n.name FROM nation n"))
                .isEqualTo("SELECT n.regionkey, n.name FROM nation n");
        assertThat(completeLine(Optional.of("hive"), Optional.of("config"), "SELECT count(k|) FROM settings"))
                .isEqualTo("SELECT count(key) FROM settings");
        assertThat(completeLine(Optional.of("hive"), Optional.of("config"), "SELECT * FROM settings WHERE key=v|"))
                .isEqualTo("SELECT * FROM settings WHERE key=value");
    }

    @Test
    public void testCursorAtStartOfBuffer()
    {
        assertThat(values(Optional.empty(), Optional.empty(), "|;SELECT 1")).containsExactly("hive", "tpch", "abs", "nullif");
    }

    @Test
    public void testRowFieldDoesNotListTables()
    {
        assertThat(values(Optional.of("tpch"), Optional.of("tiny"), "SELECT n.address.c| FROM nation n")).isEmpty();
        assertThat(metadata.tableLookups()).isEmpty();
    }

    @Test
    public void testQuotedIdentifiers()
    {
        assertThat(values(Optional.of("hive"), Optional.empty(), "SELECT * FROM web.|")).containsExactly("web.\"sales-orders\"");
        assertThat(values(Optional.empty(), Optional.empty(), "SELECT * FROM \"tpch\".ti|")).isEmpty();
        assertThat(values(Optional.empty(), Optional.empty(), "SELECT * FROM \"tp|")).isEmpty();
        assertThat(values(Optional.of("tpch"), Optional.of("tiny"), "SELECT * FROM nation WHERE name = 'n|")).isEmpty();
    }

    @Test
    public void testCaseInsensitivePrefix()
    {
        assertThat(values(Optional.of("tpch"), Optional.of("tiny"), "SELECT * FROM NAT|")).containsExactly("nation");
    }

    @Test
    public void testDeadlineAppliesToWholeCompletion()
    {
        try (MetadataCompleter completer = new MetadataCompleter(
                () -> session("tpch", "tiny"),
                query -> {
                    sleep(500);
                    return METADATA_QUERIES.getOrDefault(query, ImmutableList.of());
                },
                Ticker.systemTicker(),
                new Duration(1, SECONDS))) {
            // the names this completion needs come from at least four sequential queries
            long start = System.nanoTime();
            List<Candidate> candidates = completeWith(completer, "SELECT * FROM nation WHERE re|");
            long elapsedMillis = MILLISECONDS.convert(System.nanoTime() - start, TimeUnit.NANOSECONDS);
            assertThat(elapsedMillis).isLessThan(1_500);

            // the loads that missed the deadline keep running and fill the cache
            for (int attempt = 0; attempt < 20 && !candidateValues(candidates).contains("regionkey"); attempt++) {
                candidates = completeWith(completer, "SELECT * FROM nation WHERE re|");
            }
            assertThat(candidateValues(candidates)).contains("regionkey");
        }
    }

    @Test
    public void testFailedLoadIsNotCached()
    {
        AtomicBoolean failing = new AtomicBoolean(true);
        try (MetadataCompleter completer = new MetadataCompleter(
                () -> session("tpch", "tiny"),
                query -> {
                    if (failing.get()) {
                        throw new RuntimeException("Metadata query failed");
                    }
                    return METADATA_QUERIES.getOrDefault(query, ImmutableList.of());
                },
                Ticker.systemTicker(),
                new Duration(5, SECONDS))) {
            assertThat(candidateValues(completeWith(completer, "SELECT * FROM n|"))).isEmpty();

            failing.set(false);
            assertThat(candidateValues(completeWith(completer, "SELECT * FROM n|"))).containsExactly("nation");
        }
    }

    @Test
    public void testFailedRefreshKeepsPreviousNames()
    {
        TestingTicker ticker = new TestingTicker();
        AtomicBoolean failing = new AtomicBoolean();
        AtomicInteger failures = new AtomicInteger();
        // the cache logs failed refreshes, which would print them in the middle of the prompt
        Logger cacheLogger = Logger.getLogger("com.google.common.cache.LocalCache");
        List<LogRecord> cacheLogRecords = new CopyOnWriteArrayList<>();
        Handler handler = new Handler()
        {
            @Override
            public void publish(LogRecord logRecord)
            {
                cacheLogRecords.add(logRecord);
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        cacheLogger.addHandler(handler);
        try (MetadataCompleter completer = new MetadataCompleter(
                () -> session("tpch", "tiny"),
                query -> {
                    if (failing.get()) {
                        failures.incrementAndGet();
                        throw new RuntimeException("Metadata query failed");
                    }
                    return METADATA_QUERIES.getOrDefault(query, ImmutableList.of());
                },
                ticker,
                new Duration(5, SECONDS))) {
            assertThat(candidateValues(completeWith(completer, "SELECT * FROM n|"))).containsExactly("nation");

            failing.set(true);
            ticker.advance(3, MINUTES);
            // reading the stale names starts the refreshes in the background
            assertThat(candidateValues(completeWith(completer, "SELECT * FROM n|"))).containsExactly("nation");
            for (int attempt = 0; attempt < 100 && failures.get() == 0; attempt++) {
                sleep(50);
            }
            assertThat(failures.get()).isPositive();

            assertThat(candidateValues(completeWith(completer, "SELECT * FROM n|"))).containsExactly("nation");
            assertThat(cacheLogRecords).isEmpty();
        }
        finally {
            cacheLogger.removeHandler(handler);
        }
    }

    @Test
    public void testQueryMetadata()
    {
        enqueueResults(new QueryResults(
                "20160128_214710_00012_rk68b",
                server.url("/query.html?20160128_214710_00012_rk68b").uri(),
                null,
                null,
                ImmutableList.of(new Column("Catalog", VARCHAR, new ClientTypeSignature(VARCHAR))),
                TypedQueryData.of(ImmutableList.of(ImmutableList.of("hive"), ImmutableList.of("tpch"))),
                stats("FINISHED"),
                null,
                ImmutableList.of(),
                null,
                OptionalLong.empty()));

        QueryRunner queryRunner = createQueryRunner(createTrinoUri(server, false), createClientSession(server));
        assertThat(queryMetadata(queryRunner, "SHOW CATALOGS")).containsExactly("hive", "tpch");
    }

    @Test
    public void testQueryMetadataFailure()
    {
        enqueueResults(new QueryResults(
                "20160128_214710_00012_rk68b",
                server.url("/query.html?20160128_214710_00012_rk68b").uri(),
                null,
                null,
                null,
                null,
                stats("FAILED"),
                new QueryError("Schema 'missing' does not exist", null, 1003, "SCHEMA_NOT_FOUND", "USER_ERROR", null, null),
                ImmutableList.of(),
                null,
                OptionalLong.empty()));

        QueryRunner queryRunner = createQueryRunner(createTrinoUri(server, false), createClientSession(server));
        assertThatThrownBy(() -> queryMetadata(queryRunner, "SHOW TABLES FROM \"tpch\".\"missing\""))
                .hasMessageContaining("Schema 'missing' does not exist");
    }

    private List<String> values(Optional<String> catalog, Optional<String> schema, String lineWithCursor)
    {
        return candidateValues(candidates(catalog, schema, lineWithCursor));
    }

    private List<Candidate> candidates(Optional<String> catalog, Optional<String> schema, String lineWithCursor)
    {
        return complete(metadata, catalog, schema, parse(lineWithCursor));
    }

    /**
     * Applies the only candidate the way JLine does, by replacing the word at the cursor.
     */
    private String completeLine(Optional<String> catalog, Optional<String> schema, String lineWithCursor)
    {
        ParsedLine line = parse(lineWithCursor);
        List<Candidate> candidates = complete(metadata, catalog, schema, line);
        assertThat(candidates).hasSize(1);
        int wordStart = line.cursor() - line.wordCursor();
        return line.line().substring(0, wordStart) + candidates.get(0).value() + line.line().substring(wordStart + line.word().length());
    }

    private static List<Candidate> completeWith(MetadataCompleter completer, String lineWithCursor)
    {
        List<Candidate> candidates = new ArrayList<>();
        completer.complete(null, parse(lineWithCursor), candidates);
        return candidates;
    }

    private static ParsedLine parse(String lineWithCursor)
    {
        int cursor = lineWithCursor.indexOf('|');
        return new InputParser().parse(lineWithCursor.substring(0, cursor) + lineWithCursor.substring(cursor + 1), cursor, COMPLETE);
    }

    private static List<String> candidateValues(List<Candidate> candidates)
    {
        return candidates.stream()
                .map(Candidate::value)
                .collect(toImmutableList());
    }

    private static ClientSession session(String catalog, String schema)
    {
        return ClientSession.builder()
                .server(URI.create("http://localhost:8080"))
                .source("test")
                .timeZone(ZoneId.of("UTC"))
                .locale(Locale.ENGLISH)
                .catalog(catalog)
                .schema(schema)
                .build();
    }

    private void enqueueResults(QueryResults results)
    {
        server.enqueue(new MockResponse.Builder()
                .addHeader(CONTENT_TYPE, "application/json")
                .body(jsonCodec(QueryResults.class).toJson(results))
                .build());
    }

    private static StatementStats stats(String state)
    {
        return StatementStats.builder()
                .setState(state)
                .setProgressPercentage(OptionalDouble.empty())
                .setRunningPercentage(OptionalDouble.empty())
                .build();
    }

    private static void sleep(long millis)
    {
        try {
            Thread.sleep(millis);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private static class TestingMetadata
            implements Metadata
    {
        private final Map<String, List<String>> schemas = ImmutableMap.of(
                "tpch", ImmutableList.of("tiny", "sf1"),
                "hive", ImmutableList.of("config", "web"));
        private final Map<String, List<String>> tables = ImmutableMap.of(
                "tpch.tiny", ImmutableList.of("nation", "region"),
                "hive.config", ImmutableList.of("settings"),
                "hive.web", ImmutableList.of("sales-orders"));
        private final Map<String, List<String>> columns = ImmutableMap.of(
                "tpch.tiny.nation", ImmutableList.of("nationkey", "name", "regionkey"),
                "tpch.tiny.region", ImmutableList.of("regionkey", "name", "comment"),
                "hive.config.settings", ImmutableList.of("key", "value"));
        private final List<String> tableLookups = new ArrayList<>();

        @Override
        public List<String> catalogs()
        {
            return ImmutableList.of("hive", "tpch");
        }

        @Override
        public List<String> schemas(String catalog)
        {
            return schemas.getOrDefault(catalog, ImmutableList.of());
        }

        @Override
        public List<String> tables(String catalog, String schema)
        {
            tableLookups.add(catalog + "." + schema);
            return tables.getOrDefault(catalog + "." + schema, ImmutableList.of());
        }

        @Override
        public List<String> columns(TableName table)
        {
            return columns.getOrDefault(table.catalog() + "." + table.schema() + "." + table.table(), ImmutableList.of());
        }

        @Override
        public List<String> functions()
        {
            return ImmutableList.of("abs", "nullif");
        }

        public List<String> tableLookups()
        {
            return ImmutableList.copyOf(tableLookups);
        }
    }

    private static class TestingTicker
            extends Ticker
    {
        private final AtomicLong nanos = new AtomicLong();

        @Override
        public long read()
        {
            return nanos.get();
        }

        public void advance(long value, TimeUnit unit)
        {
            nanos.addAndGet(unit.toNanos(value));
        }
    }
}
