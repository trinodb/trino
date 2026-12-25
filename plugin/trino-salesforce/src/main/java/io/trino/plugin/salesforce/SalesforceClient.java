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
package io.trino.plugin.salesforce;

import com.google.common.cache.Cache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.inject.Inject;
import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;
import com.opencsv.RFC4180Parser;
import com.opencsv.exceptions.CsvValidationException;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.Response;
import io.airlift.http.client.ResponseHandler;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.spi.TrinoException;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

import static com.google.common.base.Strings.emptyToNull;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.net.HttpHeaders.ACCEPT;
import static com.google.common.net.HttpHeaders.ACCEPT_ENCODING;
import static com.google.common.net.HttpHeaders.AUTHORIZATION;
import static com.google.common.net.HttpHeaders.CONTENT_ENCODING;
import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static com.google.common.net.MediaType.JSON_UTF_8;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.Request.Builder.prepareDelete;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePatch;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_API_LIMIT_EXCEEDED;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_AUTHENTICATION_ERROR;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_CONNECTION_ERROR;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_INVALID_RESPONSE;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_QUERY_ERROR;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_REQUEST_ERROR;
import static io.trino.spi.StandardErrorCode.CONFIGURATION_INVALID;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/// Calls the Salesforce REST API and Bulk API 2.0 as the identity of [SalesforceAuthenticator].
///
/// Requests go to the configured instance only. Redirects are not followed, and the URL of a
/// next result page is accepted only as a path of the REST API.
public class SalesforceClient
{
    private static final Logger log = Logger.get(SalesforceClient.class);

    // Decimal numbers are kept exact instead of being read as double
    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .build();
    private static final Pattern LIMIT_INFO = Pattern.compile("api-usage=(\\d+)/(\\d+)");
    private static final Pattern RECORD_ID = Pattern.compile("[A-Za-z0-9]{15,18}");
    private static final Pattern NEXT_RECORDS_PATH = Pattern.compile("/services/data/v[0-9.]+/query/[A-Za-z0-9_-]+");
    private static final Set<Integer> RETRYABLE_STATUSES = ImmutableSet.of(429, 502, 503, 504);
    private static final String OBJECT_LIST_KEY = "";
    /// Salesforce rejects a request URI longer than 16384 bytes
    private static final int MAX_URI_LENGTH = 16_000;

    private final HttpClient httpClient;
    private final SalesforceAuthenticator authenticator;
    private final SalesforceStats stats;
    private final URI instanceUrl;
    private final String apiVersion;
    private final URI apiUrl;
    private final int maxRetries;
    private final Duration retryBackoff;
    private final int restBatchSize;
    private final double apiUsageThreshold;
    private final Cache<String, Map<String, String>> objectNamesCache;
    private final Cache<String, SalesforceObject> describeCache;

    private volatile boolean apiVersionVerified;

    public record QueryPage(List<String[]> rows, Optional<String> next) {}

    @Inject
    public SalesforceClient(@ForSalesforce HttpClient httpClient, SalesforceAuthenticator authenticator, SalesforceStats stats, SalesforceConfig config)
    {
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.authenticator = requireNonNull(authenticator, "authenticator is null");
        this.stats = requireNonNull(stats, "stats is null");
        this.instanceUrl = config.getInstanceUrl();
        this.apiVersion = config.getApiVersion();
        this.apiUrl = instanceUrl.resolve("/services/data/v" + apiVersion + "/");
        this.maxRetries = config.getMaxRetries();
        this.retryBackoff = config.getRetryBackoff();
        this.restBatchSize = config.getRestBatchSize();
        this.apiUsageThreshold = config.getApiUsageThreshold();
        // One catalog is one Salesforce identity, so the caches hold what that identity can see
        this.objectNamesCache = EvictableCacheBuilder.newBuilder()
                .expireAfterWrite(config.getMetadataCacheTtl().toMillis(), MILLISECONDS)
                .maximumSize(1)
                .shareNothingWhenDisabled()
                .build();
        this.describeCache = EvictableCacheBuilder.newBuilder()
                .expireAfterWrite(config.getMetadataCacheTtl().toMillis(), MILLISECONDS)
                .maximumSize(config.getMetadataCacheMaximumSize())
                .shareNothingWhenDisabled()
                .build();
    }

    /// The queryable objects, as a map from the lower case name to the API name
    public Map<String, String> objectNames()
    {
        return cached(objectNamesCache, OBJECT_LIST_KEY, this::loadObjectNames);
    }

    private Map<String, String> loadObjectNames()
    {
        verifyApiVersion();
        SalesforceObjectList list = execute(prepareGet().setUri(apiUrl.resolve("sobjects/")), true, response -> MAPPER.readValue(body(response), SalesforceObjectList.class));
        // Salesforce API names are unique regardless of case. Should that ever not hold, the first name in API name order wins
        Map<String, String> names = new TreeMap<>();
        list.sobjects().stream()
                .filter(SalesforceObject::queryable)
                .map(SalesforceObject::name)
                .filter(name -> SalesforceColumnHandle.IDENTIFIER.matcher(name).matches())
                .sorted()
                .forEach(name -> {
                    String existing = names.putIfAbsent(name.toLowerCase(Locale.ROOT), name);
                    if (existing != null) {
                        log.warn("Salesforce object %s is hidden by %s, which has the same name in lower case", name, existing);
                    }
                });
        return ImmutableMap.copyOf(names);
    }

    private void verifyApiVersion()
    {
        if (apiVersionVerified) {
            return;
        }
        JsonNode versions = execute(prepareGet().setUri(instanceUrl.resolve("/services/data/")), true, response -> MAPPER.readTree(body(response)));
        List<String> available = new ArrayList<>();
        versions.forEach(version -> available.add(version.path("version").asString("")));
        if (!available.contains(apiVersion)) {
            throw new TrinoException(CONFIGURATION_INVALID, "Salesforce API version %s is not available at %s. Available versions: %s".formatted(apiVersion, instanceUrl.getHost(), available));
        }
        apiVersionVerified = true;
    }

    /// @param objectName API name of a queryable object
    public SalesforceObject describe(String objectName)
    {
        return cached(describeCache, objectName, () -> execute(
                prepareGet().setUri(apiUrl.resolve("sobjects/" + objectName + "/describe/")),
                true,
                response -> MAPPER.readValue(body(response), SalesforceObject.class)));
    }

    private static <T> T cached(Cache<String, T> cache, String key, Supplier<T> loader)
    {
        try {
            return uncheckedCacheGet(cache, key, loader);
        }
        catch (UncheckedExecutionException e) {
            throwIfInstanceOf(e.getCause(), TrinoException.class);
            throw e;
        }
    }

    public boolean fitsRestQuery(String soql)
    {
        return queryUri(soql).toASCIIString().length() <= MAX_URI_LENGTH;
    }

    private URI queryUri(String soql)
    {
        return uriBuilderFrom(apiUrl.resolve("query")).addParameter("q", soql).build();
    }

    /// Reads one page of a REST query. The records are parsed as they arrive.
    ///
    /// @param next the next page of an earlier result. The first page is read when empty
    /// @param fields the fields of a record to return, in order
    public QueryPage query(String soql, Optional<String> next, List<String> fields)
    {
        URI uri = next.map(this::nextRecordsUri).orElseGet(() -> queryUri(soql));
        return execute(
                prepareGet().setUri(uri).setHeader("Sforce-Query-Options", "batchSize=" + restBatchSize),
                true,
                response -> readQueryPage(body(response), fields));
    }

    private URI nextRecordsUri(String path)
    {
        if (!NEXT_RECORDS_PATH.matcher(path).matches()) {
            throw new TrinoException(SALESFORCE_INVALID_RESPONSE, "Salesforce returned an unexpected URL for the next records");
        }
        return instanceUrl.resolve(path);
    }

    private static QueryPage readQueryPage(InputStream input, List<String> fields)
            throws IOException
    {
        ImmutableList.Builder<String[]> rows = ImmutableList.builder();
        Optional<String> next = Optional.empty();
        try (JsonParser parser = MAPPER.createParser(input)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new TrinoException(SALESFORCE_INVALID_RESPONSE, "Salesforce query response is not a JSON object");
            }
            while (parser.nextToken() == JsonToken.PROPERTY_NAME) {
                String name = parser.currentName();
                JsonToken value = parser.nextToken();
                if (name.equals("nextRecordsUrl") && value == JsonToken.VALUE_STRING) {
                    next = Optional.of(parser.getString());
                }
                else if (name.equals("records") && value == JsonToken.START_ARRAY) {
                    while (parser.nextToken() != JsonToken.END_ARRAY) {
                        JsonNode record = parser.readValueAsTree();
                        String[] row = new String[fields.size()];
                        for (int i = 0; i < row.length; i++) {
                            row[i] = toText(record.get(fields.get(i)));
                        }
                        rows.add(row);
                    }
                }
                else {
                    parser.skipChildren();
                }
            }
        }
        return new QueryPage(rows.build(), next);
    }

    private static String toText(JsonNode value)
    {
        if (value == null || value.isNull()) {
            return null;
        }
        if (value.isString()) {
            // Salesforce has no empty text: it is stored as null
            return emptyToNull(value.asString());
        }
        if (value.isNumber()) {
            return value.decimalValue().toPlainString();
        }
        if (value.isBoolean()) {
            return Boolean.toString(value.booleanValue());
        }
        // a compound field, such as an address
        return value.toString();
    }

    /// The number of records the count query matches
    public long count(String countSoql)
    {
        return execute(prepareGet().setUri(queryUri(countSoql)), true, response -> MAPPER.readTree(body(response)).path("totalSize").asLong());
    }

    /// Creates a Bulk API 2.0 query job. The request is never repeated after it may have reached
    /// Salesforce, so that no second job is created.
    public String createBulkJob(String soql)
    {
        String body = MAPPER.writeValueAsString(ImmutableMap.of(
                "operation", "query",
                "query", soql,
                "contentType", "CSV",
                "columnDelimiter", "COMMA",
                "lineEnding", "LF"));
        String id = execute(
                preparePost()
                        .setUri(apiUrl.resolve("jobs/query"))
                        .setHeader(CONTENT_TYPE, JSON_UTF_8.toString())
                        .setBodyGenerator(createStaticBodyGenerator(body, UTF_8)),
                false,
                response -> MAPPER.readTree(body(response)).path("id").asString(""));
        if (!RECORD_ID.matcher(id).matches()) {
            throw new TrinoException(SALESFORCE_INVALID_RESPONSE, "Salesforce returned no id for the Bulk API query job");
        }
        return id;
    }

    /// @return whether the results of the job can be read
    public boolean isBulkJobComplete(String jobId)
    {
        JsonNode job = execute(prepareGet().setUri(bulkJobUri(jobId)), true, response -> MAPPER.readTree(body(response)));
        String state = job.path("state").asString("");
        if (state.equals("Failed") || state.equals("Aborted")) {
            throw new TrinoException(SALESFORCE_QUERY_ERROR, "Salesforce Bulk API query job %s %s: %s".formatted(jobId, state.toLowerCase(Locale.ROOT), job.path("errorMessage").asString("")));
        }
        return state.equals("JobComplete");
    }

    /// Reads one page of the results of a completed Bulk API query job
    public QueryPage bulkResults(String jobId, Optional<String> locator, int maxRecords, List<String> fields)
    {
        var uri = uriBuilderFrom(URI.create(bulkJobUri(jobId) + "/results")).addParameter("maxRecords", Integer.toString(maxRecords));
        locator.ifPresent(value -> uri.addParameter("locator", value));
        return execute(prepareGet().setUri(uri.build()).setHeader(ACCEPT, "text/csv"), true, response -> {
            // the header is the text "null" on the last page
            Optional<String> next = Optional.ofNullable(response.getHeader("Sforce-Locator")).filter(value -> !value.isEmpty() && !value.equals("null"));
            return new QueryPage(readCsv(body(response), fields), next);
        });
    }

    private static List<String[]> readCsv(InputStream input, List<String> fields)
            throws IOException
    {
        try (CSVReader reader = new CSVReaderBuilder(new InputStreamReader(input, UTF_8)).withCSVParser(new RFC4180Parser()).withKeepCarriageReturn(true).build()) {
            String[] header = reader.readNext();
            if (header == null) {
                return ImmutableList.of();
            }
            // The order of the columns is not relied on
            Map<String, Integer> positions = new HashMap<>();
            for (int i = 0; i < header.length; i++) {
                positions.put(header[i].toLowerCase(Locale.ROOT), i);
            }
            int[] indexes = new int[fields.size()];
            for (int i = 0; i < indexes.length; i++) {
                Integer position = positions.get(fields.get(i).toLowerCase(Locale.ROOT));
                if (position == null) {
                    throw new TrinoException(SALESFORCE_INVALID_RESPONSE, "Salesforce Bulk API result has no column %s".formatted(fields.get(i)));
                }
                indexes[i] = position;
            }
            ImmutableList.Builder<String[]> rows = ImmutableList.builder();
            String[] line;
            while ((line = reader.readNext()) != null) {
                String[] row = new String[indexes.length];
                for (int i = 0; i < row.length; i++) {
                    row[i] = emptyToNull(line[indexes[i]]);
                }
                rows.add(row);
            }
            return rows.build();
        }
        catch (CsvValidationException | ArrayIndexOutOfBoundsException e) {
            throw new IOException("Malformed CSV in Salesforce Bulk API result", e);
        }
    }

    public void abortBulkJob(String jobId)
    {
        execute(
                preparePatch()
                        .setUri(bulkJobUri(jobId))
                        .setHeader(CONTENT_TYPE, JSON_UTF_8.toString())
                        .setBodyGenerator(createStaticBodyGenerator("{\"state\":\"Aborted\"}", UTF_8)),
                true,
                _ -> null);
    }

    public void deleteBulkJob(String jobId)
    {
        execute(prepareDelete().setUri(bulkJobUri(jobId)), true, _ -> null);
    }

    private URI bulkJobUri(String jobId)
    {
        if (!RECORD_ID.matcher(jobId).matches()) {
            throw new IllegalArgumentException("Invalid Bulk API job id");
        }
        return apiUrl.resolve("jobs/query/" + jobId);
    }

    /// Fails when the organization has used more of its daily API request allocation than configured
    public void checkApiAllowance()
    {
        if (!isApiUsageThresholdReached()) {
            return;
        }
        // The usage falls again with time, which this node does not learn without a request
        execute(prepareGet().setUri(apiUrl.resolve("limits")), true, _ -> null);
        if (isApiUsageThresholdReached()) {
            throw new TrinoException(SALESFORCE_API_LIMIT_EXCEEDED, "Salesforce API usage is %s of %s requests, which reaches the limit set with salesforce.api-usage-threshold".formatted(stats.getApiUsage(), stats.getApiLimit()));
        }
    }

    private boolean isApiUsageThresholdReached()
    {
        long limit = stats.getApiLimit();
        return limit > 0 && stats.getApiUsage() >= limit * apiUsageThreshold;
    }

    /// @param repeatable whether the request can be sent again after a failure that leaves its effect unknown
    private <T> T execute(Request.Builder request, boolean repeatable, ResponseReader<T> reader)
    {
        boolean tokenRenewed = false;
        int failures = 0;
        while (true) {
            String token = authenticator.token();
            // a redirect could take the token to another host
            Request authorized = request
                    .setHeader(AUTHORIZATION, "Bearer " + token)
                    .setHeader(ACCEPT_ENCODING, "gzip")
                    .setFollowRedirects(false)
                    .build();
            stats.getRequests().update(1);
            long start = System.nanoTime();
            try {
                return httpClient.execute(authorized, new Handler<>(reader));
            }
            catch (ResponseException e) {
                // Salesforce answered, so the request had no effect and can be sent again
                if (e.status == 401 && !tokenRenewed && authenticator.renew(token)) {
                    tokenRenewed = true;
                    continue;
                }
                if (!RETRYABLE_STATUSES.contains(e.status) || failures >= maxRetries) {
                    stats.getFailures().update(1);
                    throw e.toTrinoException();
                }
            }
            catch (TransportException e) {
                if (!repeatable || failures >= maxRetries) {
                    stats.getFailures().update(1);
                    throw new TrinoException(SALESFORCE_CONNECTION_ERROR, "Request to Salesforce at %s failed".formatted(instanceUrl.getHost()), e.getCause());
                }
            }
            finally {
                stats.getRequestTime().addNanos(System.nanoTime() - start);
            }
            stats.getRetries().update(1);
            sleep(retryBackoff.toMillis() << failures);
            failures++;
        }
    }

    private static InputStream body(Response response)
            throws IOException
    {
        if ("gzip".equals(response.getHeader(CONTENT_ENCODING))) {
            return new GZIPInputStream(response.getInputStream());
        }
        return response.getInputStream();
    }

    private static void sleep(long millis)
    {
        try {
            Thread.sleep(millis);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(SALESFORCE_CONNECTION_ERROR, "Interrupted while waiting to retry a Salesforce request");
        }
    }

    private void recordApiUsage(String limitInfo)
    {
        if (limitInfo == null) {
            return;
        }
        Matcher matcher = LIMIT_INFO.matcher(limitInfo);
        if (matcher.find()) {
            stats.recordApiUsage(Long.parseLong(matcher.group(1)), Long.parseLong(matcher.group(2)));
        }
    }

    private interface ResponseReader<T>
    {
        T read(Response response)
                throws IOException;
    }

    private class Handler<T>
            implements ResponseHandler<T, RuntimeException>
    {
        private final ResponseReader<T> reader;

        public Handler(ResponseReader<T> reader)
        {
            this.reader = requireNonNull(reader, "reader is null");
        }

        @Override
        public T handleException(Request request, Exception exception)
        {
            throw new TransportException(exception);
        }

        @Override
        public T handle(Request request, Response response)
        {
            recordApiUsage(response.getHeader("Sforce-Limit-Info"));
            int status = response.getStatusCode();
            try {
                if (status >= 200 && status < 300) {
                    return reader.read(response);
                }
                throw readError(status, body(response));
            }
            catch (IOException | JacksonException e) {
                throw new TransportException(e);
            }
        }
    }

    /// Salesforce reports an error as `[{"message": "...", "errorCode": "..."}]`
    private static ResponseException readError(int status, InputStream body)
    {
        if (status >= 300 && status < 400) {
            return new ResponseException(status, "", "Salesforce answered with a redirect, which is not followed");
        }
        try {
            JsonNode error = MAPPER.readTree(body).path(0);
            return new ResponseException(status, error.path("errorCode").asString(""), error.path("message").asString(""));
        }
        catch (JacksonException e) {
            return new ResponseException(status, "", "");
        }
    }

    private static class TransportException
            extends RuntimeException
    {
        public TransportException(Exception cause)
        {
            super(cause);
        }
    }

    private static class ResponseException
            extends RuntimeException
    {
        private final int status;
        private final String errorCode;

        public ResponseException(int status, String errorCode, String message)
        {
            super(message);
            this.status = status;
            this.errorCode = errorCode;
        }

        public TrinoException toTrinoException()
        {
            String message = "Salesforce request failed with HTTP status %s %s: %s".formatted(status, errorCode, getMessage());
            if (status == 401) {
                return new TrinoException(SALESFORCE_AUTHENTICATION_ERROR, message);
            }
            if (status == 429 || errorCode.equals("REQUEST_LIMIT_EXCEEDED")) {
                return new TrinoException(SALESFORCE_API_LIMIT_EXCEEDED, message);
            }
            if (errorCode.equals("INVALID_QUERY_LOCATOR")) {
                return new TrinoException(SALESFORCE_QUERY_ERROR, message + ". The result of the query expired before all of it was read. Run the query again");
            }
            if (status == 400) {
                return new TrinoException(SALESFORCE_QUERY_ERROR, message);
            }
            return new TrinoException(SALESFORCE_REQUEST_ERROR, message);
        }
    }

    public record SalesforceObjectList(List<SalesforceObject> sobjects) {}
}
