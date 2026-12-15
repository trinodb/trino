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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.CharMatcher;
import com.google.common.base.Splitter;
import com.google.common.base.Ticker;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.airlift.units.Duration;
import io.trino.client.ClientSession;
import io.trino.client.QueryError;
import io.trino.client.StatementClient;
import org.gaul.modernizer_maven_annotations.SuppressModernizer;
import org.jline.reader.Candidate;
import org.jline.reader.Completer;
import org.jline.reader.LineReader;
import org.jline.reader.ParsedLine;

import java.io.Closeable;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static java.lang.String.format;
import static java.time.Duration.ofMinutes;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Completes catalog, schema, table, column and function names, using the
 * current session catalog and schema and the tables referenced in the statement.
 */
public class MetadataCompleter
        implements Completer, Closeable
{
    private static final long RELOAD_TIME_MINUTES = 2;
    private static final Duration COMPLETION_TIMEOUT = new Duration(2, SECONDS);
    private static final long MAX_CACHED_TABLES = 1_000;
    private static final String GLOBAL_KEY = "";

    private static final Pattern USE_STATEMENT = Pattern.compile("(?is)^\\s*use\\s.*");
    private static final Pattern PLAIN_IDENTIFIER = Pattern.compile("[a-z_][a-z0-9_]*");
    // the alias is matched in a lookahead so that a keyword following the table, such as JOIN, can start the next match
    private static final Pattern TABLE_REFERENCE = Pattern.compile(
            "(?i)\\b(?:from|join|update|into|table|describe)\\s+([\\w.]+)(?=(?:\\s+(?:as\\s+)?(\\w+))?)");
    private static final Set<String> NON_ALIAS_KEYWORDS = ImmutableSet.of(
            "as",
            "cross",
            "except",
            "fetch",
            "for",
            "full",
            "group",
            "having",
            "inner",
            "intersect",
            "join",
            "lateral",
            "left",
            "limit",
            "natural",
            "offset",
            "on",
            "order",
            "right",
            "select",
            "set",
            "tablesample",
            "union",
            "using",
            "values",
            "where",
            "window",
            "with");

    private final ExecutorService executor = newCachedThreadPool(
            new ThreadFactoryBuilder().setNameFormat("completer-%s").setDaemon(true).build());

    private final Supplier<ClientSession> session;
    private final Function<String, List<String>> metadataQuery;
    private final Ticker ticker;
    private final Duration completionTimeout;
    private final LoadingCache<String, List<String>> catalogCache;
    private final LoadingCache<String, List<String>> functionCache;
    private final LoadingCache<String, List<String>> schemaCache;
    private final LoadingCache<SchemaName, List<String>> tableCache;
    private final LoadingCache<TableName, List<String>> columnCache;

    public MetadataCompleter(QueryRunner queryRunner)
    {
        this(queryRunner::getSession, query -> queryMetadata(queryRunner, query), Ticker.systemTicker(), COMPLETION_TIMEOUT);
    }

    @VisibleForTesting
    MetadataCompleter(Supplier<ClientSession> session, Function<String, List<String>> metadataQuery, Ticker ticker, Duration completionTimeout)
    {
        this.session = requireNonNull(session, "session is null");
        this.metadataQuery = requireNonNull(metadataQuery, "metadataQuery is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.completionTimeout = requireNonNull(completionTimeout, "completionTimeout is null");

        catalogCache = buildCache(Long.MAX_VALUE, key -> "SHOW CATALOGS");
        functionCache = buildCache(Long.MAX_VALUE, key -> "SHOW FUNCTIONS");
        schemaCache = buildCache(Long.MAX_VALUE, catalog -> "SHOW SCHEMAS FROM " + quote(catalog));
        tableCache = buildCache(MAX_CACHED_TABLES, schema -> "SHOW TABLES FROM " + quote(schema.catalog()) + "." + quote(schema.schema()));
        columnCache = buildCache(MAX_CACHED_TABLES, table -> "SHOW COLUMNS FROM " + quote(table.catalog()) + "." + quote(table.schema()) + "." + quote(table.table()));
    }

    private <K> LoadingCache<K, List<String>> buildCache(long maximumSize, Function<K, String> query)
    {
        CacheBuilder<Object, Object> builder = CacheBuilder.newBuilder()
                .ticker(ticker)
                .refreshAfterWrite(ofMinutes(RELOAD_TIME_MINUTES));
        if (maximumSize != Long.MAX_VALUE) {
            builder.maximumSize(maximumSize);
        }
        return buildUnsafeCache(builder, new CacheLoader<>()
        {
            @Override
            public List<String> load(K key)
            {
                return metadataQuery.apply(query.apply(key));
            }

            @Override
            public ListenableFuture<List<String>> reload(K key, List<String> oldValue)
            {
                // a failed refresh keeps the previous names, and is not logged by the cache to the terminal
                return Futures.submit(() -> {
                    try {
                        return load(key);
                    }
                    catch (RuntimeException e) {
                        return oldValue;
                    }
                }, executor);
            }
        });
    }

    // TODO extract safe caches implementations to a new module and use SafeCaches.buildNonEvictableCache hereAsyncCache
    @SuppressModernizer
    private static <K, V> LoadingCache<K, V> buildUnsafeCache(CacheBuilder<? super K, ? super V> cacheBuilder, CacheLoader<? super K, V> cacheLoader)
    {
        return cacheBuilder.build(cacheLoader);
    }

    @VisibleForTesting
    static List<String> queryMetadata(QueryRunner queryRunner, String query)
    {
        ImmutableList.Builder<String> names = ImmutableList.builder();
        try (StatementClient client = queryRunner.startInternalQuery(query)) {
            while (client.isRunning()) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new RuntimeException("Interrupted while running metadata query: " + query);
                }
                for (List<Object> row : client.currentRows()) {
                    names.add((String) row.get(0));
                }
                client.advance();
            }
            // a failed query must not be cached as an empty list
            QueryError error = client.finalStatusInfo().getError();
            if (error != null) {
                throw new RuntimeException(format("Metadata query failed: %s: %s", query, error.getMessage()));
            }
        }
        return names.build();
    }

    public void populateCache()
    {
        ClientSession currentSession = session.get();
        executor.execute(() -> {
            preload(catalogCache, GLOBAL_KEY);
            preload(functionCache, GLOBAL_KEY);
            currentSession.getCatalog().ifPresent(catalog -> {
                preload(schemaCache, catalog);
                currentSession.getSchema().ifPresent(schema -> preload(tableCache, new SchemaName(catalog, schema)));
            });
        });
    }

    private static <K> void preload(LoadingCache<K, List<String>> cache, K key)
    {
        if (cache.getIfPresent(key) != null) {
            cache.refresh(key);
            return;
        }
        try {
            cache.getUnchecked(key);
        }
        catch (RuntimeException e) {
            // completion loads the names again when it needs them
        }
    }

    @Override
    public void complete(LineReader reader, ParsedLine line, List<Candidate> candidates)
    {
        ClientSession currentSession = session.get();
        long deadline = System.nanoTime() + completionTimeout.roundTo(NANOSECONDS);
        candidates.addAll(complete(new CachedMetadata(deadline), currentSession.getCatalog(), currentSession.getSchema(), line));
    }

    @VisibleForTesting
    static List<Candidate> complete(Metadata metadata, Optional<String> catalog, Optional<String> schema, ParsedLine line)
    {
        String word = line.word().substring(0, line.wordCursor());
        int statementStart = statementStart(line.line(), line.cursor());
        String statementBeforeCursor = line.line().substring(statementStart, line.cursor());
        if (word.indexOf('"') >= 0 || isInsideQuotes(statementBeforeCursor)) {
            // quoted identifiers and string literals are not supported
            return ImmutableList.of();
        }
        String statement = line.line().substring(statementStart, statementEnd(line.line(), line.cursor()));

        int identifierStart = word.length();
        while (identifierStart > 0 && isIdentifierPart(word.charAt(identifierStart - 1))) {
            identifierStart--;
        }
        String identifier = word.substring(identifierStart);
        int lastDot = identifier.lastIndexOf('.');
        String replacementPrefix = word.substring(0, identifierStart + lastDot + 1);
        String prefix = identifier.substring(lastDot + 1).toLowerCase(ENGLISH);
        List<String> qualifier = ImmutableList.of();
        if (lastDot >= 0) {
            qualifier = Splitter.on('.').splitToList(identifier.substring(0, lastDot).toLowerCase(ENGLISH));
        }

        boolean useStatement = USE_STATEMENT.matcher(statement).matches();
        Candidates result = new Candidates(replacementPrefix, prefix);

        switch (qualifier.size()) {
            case 0:
                result.addNames(metadata.catalogs(), "catalog", false);
                catalog.ifPresent(name -> result.addNames(metadata.schemas(name), "schema", useStatement));
                if (!useStatement) {
                    if (catalog.isPresent() && schema.isPresent()) {
                        result.addNames(metadata.tables(catalog.get(), schema.get()), "table", true);
                    }
                    for (TableName table : referencedTables(metadata, catalog, schema, statement).values()) {
                        result.addNames(metadata.columns(table), "column", true);
                    }
                    result.addFunctions(metadata.functions());
                }
                break;
            case 1:
                String name = qualifier.get(0);
                if (metadata.catalogs().contains(name)) {
                    result.addNames(metadata.schemas(name), "schema", useStatement);
                }
                if (!useStatement) {
                    if (catalog.isPresent() && metadata.schemas(catalog.get()).contains(name)) {
                        result.addNames(metadata.tables(catalog.get(), name), "table", true);
                    }
                    TableName table = referencedTables(metadata, catalog, schema, statement).get(name);
                    if (table != null) {
                        result.addNames(metadata.columns(table), "column", true);
                    }
                }
                break;
            case 2:
                if (!useStatement) {
                    String first = qualifier.get(0);
                    String second = qualifier.get(1);
                    if (isSchema(metadata, first, second)) {
                        result.addNames(metadata.tables(first, second), "table", true);
                    }
                    if (catalog.isPresent() && isTable(metadata, new TableName(catalog.get(), first, second))) {
                        result.addNames(metadata.columns(new TableName(catalog.get(), first, second)), "column", true);
                    }
                }
                break;
            case 3:
                TableName table = new TableName(qualifier.get(0), qualifier.get(1), qualifier.get(2));
                if (!useStatement && isTable(metadata, table)) {
                    result.addNames(metadata.columns(table), "column", true);
                }
                break;
            default:
                break;
        }
        return result.build();
    }

    /**
     * Returns tables referenced in the statement, keyed by alias and by unqualified table name.
     */
    private static Map<String, TableName> referencedTables(Metadata metadata, Optional<String> catalog, Optional<String> schema, String statement)
    {
        Map<String, TableName> tables = new LinkedHashMap<>();
        Matcher matcher = TABLE_REFERENCE.matcher(statement);
        while (matcher.find()) {
            List<String> parts = Splitter.on('.').splitToList(matcher.group(1).toLowerCase(ENGLISH));
            Optional<TableName> table = resolveTable(parts, catalog, schema);
            if (table.isEmpty() || table.get().table().isEmpty() || !isTable(metadata, table.get())) {
                continue;
            }
            tables.putIfAbsent(table.get().table(), table.get());
            String alias = matcher.group(2);
            if (alias != null && !NON_ALIAS_KEYWORDS.contains(alias.toLowerCase(ENGLISH))) {
                tables.put(alias.toLowerCase(ENGLISH), table.get());
            }
        }
        return tables;
    }

    private static Optional<TableName> resolveTable(List<String> parts, Optional<String> catalog, Optional<String> schema)
    {
        if (parts.size() == 1) {
            return catalog.flatMap(catalogName -> schema.map(schemaName -> new TableName(catalogName, schemaName, parts.get(0))));
        }
        if (parts.size() == 2) {
            return catalog.map(catalogName -> new TableName(catalogName, parts.get(0), parts.get(1)));
        }
        if (parts.size() == 3) {
            return Optional.of(new TableName(parts.get(0), parts.get(1), parts.get(2)));
        }
        return Optional.empty();
    }

    // checking the enclosing names first avoids sending metadata queries for names that are not schemas, such as row fields
    private static boolean isSchema(Metadata metadata, String catalog, String schema)
    {
        return metadata.catalogs().contains(catalog) && metadata.schemas(catalog).contains(schema);
    }

    private static boolean isTable(Metadata metadata, TableName table)
    {
        return isSchema(metadata, table.catalog(), table.schema()) && metadata.tables(table.catalog(), table.schema()).contains(table.table());
    }

    private static int statementStart(String buffer, int cursor)
    {
        if (cursor == 0) {
            return 0;
        }
        return buffer.lastIndexOf(';', cursor - 1) + 1;
    }

    private static int statementEnd(String buffer, int cursor)
    {
        int end = buffer.indexOf(';', cursor);
        if (end < 0) {
            return buffer.length();
        }
        return end;
    }

    private static boolean isInsideQuotes(String text)
    {
        // doubled quotes, which escape a quote, keep the count even
        return CharMatcher.is('\'').countIn(text) % 2 == 1 || CharMatcher.is('"').countIn(text) % 2 == 1;
    }

    private static boolean isIdentifierPart(char c)
    {
        return Character.isLetterOrDigit(c) || c == '_' || c == '.';
    }

    private static String quote(String identifier)
    {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    @Override
    public void close()
    {
        executor.shutdownNow();
    }

    @VisibleForTesting
    interface Metadata
    {
        List<String> catalogs();

        List<String> schemas(String catalog);

        List<String> tables(String catalog, String schema);

        List<String> columns(TableName table);

        List<String> functions();
    }

    private class CachedMetadata
            implements Metadata
    {
        private final long deadline;

        public CachedMetadata(long deadline)
        {
            this.deadline = deadline;
        }

        @Override
        public List<String> catalogs()
        {
            return load(catalogCache, GLOBAL_KEY);
        }

        @Override
        public List<String> schemas(String catalog)
        {
            return load(schemaCache, catalog);
        }

        @Override
        public List<String> tables(String catalog, String schema)
        {
            return load(tableCache, new SchemaName(catalog, schema));
        }

        @Override
        public List<String> columns(TableName table)
        {
            return load(columnCache, table);
        }

        @Override
        public List<String> functions()
        {
            // the function list is large, so never block completion on loading it
            return requireNonNullElse(functionCache.getIfPresent(GLOBAL_KEY), ImmutableList.of());
        }

        private <K> List<String> load(LoadingCache<K, List<String>> cache, K key)
        {
            List<String> cached = cache.getIfPresent(key);
            if (cached != null) {
                return cached;
            }
            // all loads of one completion share the deadline, and a load that misses it
            // keeps running and fills the cache for the next completion
            Future<List<String>> future = executor.submit(() -> cache.getUnchecked(key));
            try {
                return future.get(Math.max(deadline - System.nanoTime(), 0), NANOSECONDS);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return ImmutableList.of();
            }
            catch (ExecutionException | TimeoutException e) {
                return ImmutableList.of();
            }
        }
    }

    private static class Candidates
    {
        private final String replacementPrefix;
        private final String prefix;
        private final Set<String> seen = new HashSet<>();
        private final ImmutableList.Builder<Candidate> candidates = ImmutableList.builder();

        public Candidates(String replacementPrefix, String prefix)
        {
            this.replacementPrefix = replacementPrefix;
            this.prefix = prefix;
        }

        public void addNames(List<String> names, String description, boolean complete)
        {
            for (String name : names) {
                add(name, quoteIfNeeded(name), description, complete);
            }
        }

        public void addFunctions(List<String> names)
        {
            for (String name : names) {
                add(name, name, "function", true);
            }
        }

        private void add(String name, String value, String description, boolean complete)
        {
            String fullValue = replacementPrefix + value;
            if (name.toLowerCase(ENGLISH).startsWith(prefix) && seen.add(fullValue)) {
                candidates.add(new Candidate(fullValue, name, null, description, null, null, complete));
            }
        }

        private static String quoteIfNeeded(String name)
        {
            if (PLAIN_IDENTIFIER.matcher(name).matches()) {
                return name;
            }
            return quote(name);
        }

        public List<Candidate> build()
        {
            return candidates.build();
        }
    }

    private static final class SchemaName
    {
        private final String catalog;
        private final String schema;

        public SchemaName(String catalog, String schema)
        {
            this.catalog = requireNonNull(catalog, "catalog is null");
            this.schema = requireNonNull(schema, "schema is null");
        }

        public String catalog()
        {
            return catalog;
        }

        public String schema()
        {
            return schema;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (!(o instanceof SchemaName)) {
                return false;
            }
            SchemaName that = (SchemaName) o;
            return catalog.equals(that.catalog) && schema.equals(that.schema);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(catalog, schema);
        }
    }

    @VisibleForTesting
    static final class TableName
    {
        private final String catalog;
        private final String schema;
        private final String table;

        public TableName(String catalog, String schema, String table)
        {
            this.catalog = requireNonNull(catalog, "catalog is null");
            this.schema = requireNonNull(schema, "schema is null");
            this.table = requireNonNull(table, "table is null");
        }

        public String catalog()
        {
            return catalog;
        }

        public String schema()
        {
            return schema;
        }

        public String table()
        {
            return table;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (!(o instanceof TableName)) {
                return false;
            }
            TableName that = (TableName) o;
            return catalog.equals(that.catalog) && schema.equals(that.schema) && table.equals(that.table);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(catalog, schema, table);
        }
    }
}
