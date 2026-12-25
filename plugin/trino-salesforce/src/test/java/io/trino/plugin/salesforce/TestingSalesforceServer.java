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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Injector;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.http.server.HttpServerConfig;
import io.airlift.http.server.testing.TestingHttpServer;
import io.airlift.http.server.testing.TestingHttpServerModule;
import io.airlift.node.testing.TestingNodeModule;
import io.airlift.units.DataSize;
import jakarta.servlet.Servlet;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.GZIPOutputStream;

import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static java.nio.charset.StandardCharsets.UTF_8;

/// A Salesforce stand-in that serves the REST and Bulk API 2.0 resources the connector uses.
///
/// It does not evaluate SOQL: a query is answered with the result registered for its exact text,
/// and an unknown query fails like a malformed one. A test therefore also checks the SOQL sent.
public class TestingSalesforceServer
        implements AutoCloseable
{
    public static final String API_VERSION = "62.0";
    public static final String CLIENT_ID = "test-client";
    public static final String CLIENT_SECRET = "test-secret";

    private static final ObjectMapper MAPPER = JsonMapper.builder().build();
    private static final String API_PATH = "/services/data/v" + API_VERSION + "/";

    private final LifeCycleManager lifeCycleManager;
    private final URI baseUri;

    private final Map<String, SalesforceObject> objects = new ConcurrentHashMap<>();
    private final Map<String, List<String>> queryResults = new ConcurrentHashMap<>();
    private final Map<String, Long> counts = new ConcurrentHashMap<>();
    private final Map<String, String> bulkResults = new ConcurrentHashMap<>();
    private final Map<String, String> cursors = new ConcurrentHashMap<>();
    private final Map<String, String> bulkJobs = new ConcurrentHashMap<>();
    private final Deque<Integer> failures = new ArrayDeque<>();

    private final List<String> queries = new CopyOnWriteArrayList<>();
    private final List<String> bulkQueries = new CopyOnWriteArrayList<>();
    private final List<String> abortedJobs = new CopyOnWriteArrayList<>();
    private final List<String> deletedJobs = new CopyOnWriteArrayList<>();
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private final AtomicInteger tokenRequests = new AtomicInteger();
    private final AtomicInteger nextId = new AtomicInteger();

    private volatile String validToken;
    private volatile String undescribableObject = "";
    private volatile int pageSize = 2000;
    private volatile int bulkPollsBeforeComplete;
    private volatile boolean lastResponseCompressed;
    private volatile String limitInfo = "api-usage=5/15000";

    public TestingSalesforceServer()
    {
        Injector injector = new Bootstrap(
                new TestingNodeModule(),
                new TestingHttpServerModule("testing-salesforce-server"),
                binder -> binder.bind(Servlet.class).toInstance(new SalesforceServlet()),
                // Salesforce accepts a query of 16 kB in the URI
                binder -> configBinder(binder).bindConfigDefaults(HttpServerConfig.class, config -> config.setMaxRequestHeaderSize(DataSize.of(32, KILOBYTE))))
                .doNotInitializeLogging()
                .initialize();
        lifeCycleManager = injector.getInstance(LifeCycleManager.class);
        baseUri = injector.getInstance(TestingHttpServer.class).getBaseUrl();
    }

    public URI baseUri()
    {
        return baseUri;
    }

    public Map<String, String> connectorProperties()
    {
        return ImmutableMap.of(
                "salesforce.instance-url", baseUri.toString(),
                "salesforce.client-id", CLIENT_ID,
                "salesforce.client-secret", CLIENT_SECRET,
                "salesforce.retry-backoff", "1ms",
                "salesforce.bulk.poll-interval", "100ms");
    }

    public void addObject(SalesforceObject object)
    {
        objects.put(object.name(), object);
    }

    /// @param records the JSON objects of the records
    public void addQueryResult(String soql, String... records)
    {
        queryResults.put(soql, ImmutableList.copyOf(records));
    }

    public void addCount(String soql, long count)
    {
        counts.put(soql, count);
    }

    /// @param csv the result with its header line
    public void addBulkResult(String soql, String csv)
    {
        bulkResults.put(soql, csv);
    }

    public void setPageSize(int pageSize)
    {
        this.pageSize = pageSize;
    }

    public void setBulkPollsBeforeComplete(int polls)
    {
        this.bulkPollsBeforeComplete = polls;
    }

    public void setLimitInfo(String limitInfo)
    {
        this.limitInfo = limitInfo;
    }

    /// The next API requests are answered with these HTTP statuses
    public synchronized void failNextRequests(Integer... statuses)
    {
        failures.addAll(ImmutableList.copyOf(statuses));
    }

    public void setUndescribableObject(String undescribableObject)
    {
        this.undescribableObject = undescribableObject;
    }

    /// Tokens issued so far are rejected from now on
    public void expireTokens()
    {
        validToken = "expired";
    }

    public List<String> queries()
    {
        return ImmutableList.copyOf(queries);
    }

    public List<String> bulkQueries()
    {
        return ImmutableList.copyOf(bulkQueries);
    }

    public List<String> abortedJobs()
    {
        return ImmutableList.copyOf(abortedJobs);
    }

    public List<String> deletedJobs()
    {
        return ImmutableList.copyOf(deletedJobs);
    }

    /// Method and path of every API request
    public List<String> requests()
    {
        return ImmutableList.copyOf(requests);
    }

    public boolean lastResponseCompressed()
    {
        return lastResponseCompressed;
    }

    public int tokenRequests()
    {
        return tokenRequests.get();
    }

    public void resetRecordings()
    {
        queries.clear();
        bulkQueries.clear();
        abortedJobs.clear();
        deletedJobs.clear();
        requests.clear();
    }

    @Override
    public void close()
    {
        lifeCycleManager.stop();
    }

    private synchronized Integer nextFailure()
    {
        return failures.poll();
    }

    private class SalesforceServlet
            extends HttpServlet
    {
        @Override
        protected void service(HttpServletRequest request, HttpServletResponse response)
                throws IOException
        {
            String path = request.getRequestURI();
            if (path.equals("/services/oauth2/token")) {
                token(request, response);
                return;
            }
            requests.add(request.getMethod() + " " + path);
            response.setHeader("Sforce-Limit-Info", limitInfo);

            Integer failure = nextFailure();
            if (failure != null) {
                if (failure == 302) {
                    response.setHeader("Location", "http://127.0.0.1:1/elsewhere");
                }
                error(response, failure, failure == 403 ? "REQUEST_LIMIT_EXCEEDED" : "INJECTED_FAILURE", "Injected failure");
                return;
            }
            if (!("Bearer " + validToken).equals(request.getHeader("Authorization"))) {
                response.setHeader("WWW-Authenticate", "Token");
                error(response, 401, "INVALID_SESSION_ID", "Session expired or invalid");
                return;
            }

            if (path.equals("/services/data/")) {
                json(response, "[{\"version\":\"61.0\"},{\"version\":\"%s\"}]".formatted(API_VERSION));
            }
            else if (path.equals(API_PATH + "sobjects/")) {
                List<SalesforceObject> list = objects.values().stream()
                        .map(object -> new SalesforceObject(object.name(), object.label(), object.queryable(), null))
                        .toList();
                json(response, MAPPER.writeValueAsString(ImmutableMap.of("sobjects", list)));
            }
            else if (path.startsWith(API_PATH + "sobjects/") && path.endsWith("/describe/")) {
                SalesforceObject object = objects.get(path.substring((API_PATH + "sobjects/").length(), path.length() - "/describe/".length()));
                if (object == null || object.name().equals(undescribableObject)) {
                    error(response, 404, "NOT_FOUND", "The requested resource does not exist");
                    return;
                }
                json(response, MAPPER.writeValueAsString(object));
            }
            else if (path.equals(API_PATH + "limits")) {
                json(response, "{}");
            }
            else if (path.equals(API_PATH + "query")) {
                query(request.getParameter("q"), 0, request, response);
            }
            else if (path.startsWith(API_PATH + "query/")) {
                String cursor = path.substring((API_PATH + "query/").length());
                String soql = cursors.get(cursor);
                if (soql == null) {
                    error(response, 400, "INVALID_QUERY_LOCATOR", "invalid query locator");
                    return;
                }
                query(soql, Integer.parseInt(cursor.substring(cursor.lastIndexOf('-') + 1)), request, response);
            }
            else if (path.startsWith(API_PATH + "jobs/query")) {
                bulk(request, response, path.substring((API_PATH + "jobs/query").length()));
            }
            else {
                error(response, 404, "NOT_FOUND", "The requested resource does not exist");
            }
        }

        private void token(HttpServletRequest request, HttpServletResponse response)
                throws IOException
        {
            tokenRequests.incrementAndGet();
            boolean clientCredentials = "client_credentials".equals(request.getParameter("grant_type")) &&
                    CLIENT_ID.equals(request.getParameter("client_id")) &&
                    CLIENT_SECRET.equals(request.getParameter("client_secret"));
            boolean jwt = "urn:ietf:params:oauth:grant-type:jwt-bearer".equals(request.getParameter("grant_type")) &&
                    request.getParameter("assertion") != null &&
                    request.getParameter("assertion").split("\\.").length == 3;
            if (!clientCredentials && !jwt) {
                response.setStatus(400);
                json(response, "{\"error\":\"invalid_client\",\"error_description\":\"invalid client credentials\"}");
                return;
            }
            validToken = "token-" + tokenRequests.get();
            json(response, "{\"access_token\":\"%s\",\"instance_url\":\"%s\",\"token_type\":\"Bearer\"}".formatted(validToken, baseUri));
        }

        private void query(String soql, int offset, HttpServletRequest request, HttpServletResponse response)
                throws IOException
        {
            if (offset == 0) {
                queries.add(soql);
            }
            if (soql.startsWith("SELECT COUNT() FROM ")) {
                json(response, "{\"totalSize\":%s,\"done\":true,\"records\":[]}".formatted(counts.getOrDefault(soql, 0L)));
                return;
            }
            List<String> records = queryResults.get(soql);
            if (records == null) {
                error(response, 400, "MALFORMED_QUERY", "No result is registered for: " + soql);
                return;
            }
            int end = Math.min(offset + pageSize, records.size());
            StringBuilder body = new StringBuilder("{\"totalSize\":%s,\"done\":%s,".formatted(records.size(), end == records.size()));
            if (end < records.size()) {
                String cursor = "01g" + nextId.incrementAndGet() + "-" + end;
                cursors.put(cursor, soql);
                body.append("\"nextRecordsUrl\":\"%squery/%s\",".formatted(API_PATH, cursor));
            }
            body.append("\"records\":[").append(String.join(",", records.subList(offset, end))).append("]}");
            response.setContentType("application/json");
            compressed(request, response, body.toString());
        }

        private void bulk(HttpServletRequest request, HttpServletResponse response, String subPath)
                throws IOException
        {
            if (subPath.isEmpty() && request.getMethod().equals("POST")) {
                String soql = MAPPER.readTree(request.getInputStream()).get("query").asString();
                bulkQueries.add(soql);
                if (!bulkResults.containsKey(soql)) {
                    error(response, 400, "MALFORMED_QUERY", "No bulk result is registered for: " + soql);
                    return;
                }
                String id = "750000000000%03dAAA".formatted(nextId.incrementAndGet());
                bulkJobs.put(id, soql);
                cursors.put(id, Integer.toString(bulkPollsBeforeComplete));
                json(response, "{\"id\":\"%s\",\"state\":\"UploadComplete\"}".formatted(id));
                return;
            }
            String id = subPath.substring(1).replace("/results", "");
            String soql = bulkJobs.get(id);
            if (soql == null) {
                error(response, 404, "NOT_FOUND", "Job not found");
                return;
            }
            switch (request.getMethod()) {
                case "PATCH" -> {
                    abortedJobs.add(id);
                    json(response, "{\"id\":\"%s\",\"state\":\"Aborted\"}".formatted(id));
                }
                case "DELETE" -> {
                    deletedJobs.add(id);
                    bulkJobs.remove(id);
                    response.setStatus(204);
                }
                default -> {
                    if (subPath.endsWith("/results")) {
                        bulkResultPage(request, response, soql);
                        return;
                    }
                    int remainingPolls = Integer.parseInt(cursors.get(id));
                    cursors.put(id, Integer.toString(remainingPolls - 1));
                    json(response, "{\"id\":\"%s\",\"state\":\"%s\"}".formatted(id, remainingPolls > 0 ? "InProgress" : "JobComplete"));
                }
            }
        }

        private void bulkResultPage(HttpServletRequest request, HttpServletResponse response, String soql)
                throws IOException
        {
            // a record ends with a line feed after a quote. Other line breaks are part of a value
            List<String> lines = new ArrayList<>(List.of(bulkResults.get(soql).split("(?<=\")\n")));
            String header = lines.removeFirst();
            int offset = 0;
            if (request.getParameter("locator") != null) {
                offset = Integer.parseInt(request.getParameter("locator"));
            }
            int end = Math.min(offset + Math.min(pageSize, Integer.parseInt(request.getParameter("maxRecords"))), lines.size());
            response.setHeader("Sforce-Locator", end < lines.size() ? Integer.toString(end) : "null");
            response.setHeader("Sforce-NumberOfRecords", Integer.toString(end - offset));
            response.setContentType("text/csv");
            compressed(request, response, header + "\n" + String.join("\n", lines.subList(offset, end)) + "\n");
        }

        private void compressed(HttpServletRequest request, HttpServletResponse response, String body)
                throws IOException
        {
            lastResponseCompressed = "gzip".equals(request.getHeader("Accept-Encoding"));
            if (!lastResponseCompressed) {
                response.getOutputStream().write(body.getBytes(UTF_8));
                return;
            }
            response.setHeader("Content-Encoding", "gzip");
            try (GZIPOutputStream output = new GZIPOutputStream(response.getOutputStream())) {
                output.write(body.getBytes(UTF_8));
            }
        }

        private static void json(HttpServletResponse response, String body)
                throws IOException
        {
            response.setContentType("application/json");
            response.getOutputStream().write(body.getBytes(UTF_8));
        }

        private static void error(HttpServletResponse response, int status, String errorCode, String message)
                throws IOException
        {
            response.setStatus(status);
            json(response, MAPPER.writeValueAsString(ImmutableList.of(ImmutableMap.of("message", message, "errorCode", errorCode))));
        }
    }
}
