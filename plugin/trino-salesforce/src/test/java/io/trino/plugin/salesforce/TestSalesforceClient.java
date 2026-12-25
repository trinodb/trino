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
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.http.client.jetty.JettyHttpClient;
import io.airlift.units.Duration;
import io.trino.plugin.salesforce.SalesforceClient.QueryPage;
import io.trino.plugin.salesforce.SalesforceConfig.AuthType;
import io.trino.spi.ErrorCodeSupplier;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.SourcePage;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.function.Consumer;

import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_API_LIMIT_EXCEEDED;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_AUTHENTICATION_ERROR;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_INVALID_RESPONSE;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_QUERY_ERROR;
import static io.trino.plugin.salesforce.SalesforceErrorCode.SALESFORCE_REQUEST_ERROR;
import static io.trino.plugin.salesforce.SalesforceQueryRunner.addTestObjects;
import static io.trino.spi.StandardErrorCode.CONFIGURATION_INVALID;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
final class TestSalesforceClient
{
    private static final String DESCRIBE_ACCOUNT = "GET /services/data/v62.0/sobjects/Account/describe/";
    private static final SalesforceColumnHandle NAME = new SalesforceColumnHandle("Name", VARCHAR, "string", true, true, true, true, Optional.empty());

    private final TestingSalesforceServer server = new TestingSalesforceServer();
    private final HttpClient httpClient = new JettyHttpClient(new HttpClientConfig());

    TestSalesforceClient()
    {
        addTestObjects(server);
    }

    @BeforeEach
    void reset()
    {
        server.resetRecordings();
        server.setPageSize(2000);
        server.setBulkPollsBeforeComplete(0);
        server.setLimitInfo("api-usage=5/15000");
    }

    @AfterAll
    void close()
    {
        httpClient.close();
        server.close();
    }

    @Test
    void testObjectNames()
    {
        SalesforceClient client = createClient(_ -> {});
        int tokenRequests = server.tokenRequests();
        // objects that cannot be queried are left out
        assertThat(client.objectNames()).containsOnlyKeys("account", "flowview", "invoice__c", "ns__managed__c", "wide__c");
        assertThat(client.objectNames()).containsEntry("ns__managed__c", "ns__Managed__c");
        assertThat(server.tokenRequests()).isEqualTo(tokenRequests + 1);
        // the API version is checked once, and the list is cached
        assertThat(server.requests()).containsExactly("GET /services/data/", "GET /services/data/v62.0/sobjects/");
    }

    @Test
    void testDescribeIsLazyAndCached()
    {
        SalesforceClient client = createClient(_ -> {});
        assertThat(client.describe("Account").fields()).extracting(SalesforceField::name).contains("Id", "OwnerId", "BillingAddress");
        client.describe("Account");
        assertThat(server.requests()).containsExactly(DESCRIBE_ACCOUNT);

        SalesforceClient uncached = createClient(config -> config.setMetadataCacheTtl(new Duration(0, SECONDS)));
        server.resetRecordings();
        uncached.describe("Account");
        uncached.describe("Account");
        assertThat(server.requests()).containsExactly(DESCRIBE_ACCOUNT, DESCRIBE_ACCOUNT);
    }

    @Test
    void testUnavailableApiVersion()
    {
        SalesforceClient client = createClient(config -> config.setApiVersion("63.0"));
        assertFailure(client::objectNames, CONFIGURATION_INVALID, "Salesforce API version 63.0 is not available at 127.0.0.1. Available versions: [61.0, 62.0]");
    }

    @Test
    void testTokenRenewal()
    {
        SalesforceClient client = createClient(_ -> {});
        client.objectNames();
        int tokenRequests = server.tokenRequests();
        server.expireTokens();
        assertThat(client.describe("Account").name()).isEqualTo("Account");
        assertThat(server.tokenRequests()).isEqualTo(tokenRequests + 1);
    }

    @Test
    void testFixedAccessTokenIsNotRenewed()
    {
        SalesforceClient client = createClient(config -> config.setAuthType(AuthType.ACCESS_TOKEN).setAccessToken("not-valid"));
        int tokenRequests = server.tokenRequests();
        assertFailure(() -> client.describe("Account"), SALESFORCE_AUTHENTICATION_ERROR, "Salesforce request failed with HTTP status 401 INVALID_SESSION_ID: Session expired or invalid");
        assertThat(server.tokenRequests()).isEqualTo(tokenRequests);
    }

    @Test
    void testInvalidCredentials()
    {
        SalesforceClient client = createClient(config -> config.setClientSecret("wrong-secret"));
        assertThatThrownBy(() -> client.describe("Account"))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(SALESFORCE_AUTHENTICATION_ERROR.toErrorCode()))
                .hasMessageContaining("invalid_client")
                .hasMessageNotContaining("wrong-secret");
    }

    @Test
    void testJwtBearer()
            throws Exception
    {
        Path keyFile = Files.createTempFile("salesforce", ".pem");
        try {
            byte[] key = KeyPairGenerator.getInstance("RSA").generateKeyPair().getPrivate().getEncoded();
            Files.writeString(keyFile, "-----BEGIN PRIVATE KEY-----\n" + Base64.getMimeEncoder().encodeToString(key) + "\n-----END PRIVATE KEY-----\n");
            SalesforceClient client = createClient(config -> config
                    .setAuthType(AuthType.JWT)
                    .setJwtUsername("user@example.com")
                    .setJwtPrivateKeyFile(keyFile.toFile()));
            assertThat(client.describe("Account").name()).isEqualTo("Account");
        }
        finally {
            Files.delete(keyFile);
        }
    }

    @Test
    void testRetry()
    {
        SalesforceClient client = createClient(_ -> {});
        client.objectNames();
        server.resetRecordings();
        server.failNextRequests(503, 502);
        assertThat(client.describe("Account").name()).isEqualTo("Account");
        assertThat(server.requests()).containsExactly(DESCRIBE_ACCOUNT, DESCRIBE_ACCOUNT, DESCRIBE_ACCOUNT);
    }

    @Test
    void testRetriesAreBounded()
    {
        SalesforceClient client = createClient(config -> config.setMaxRetries(1));
        client.objectNames();
        server.resetRecordings();
        server.failNextRequests(503, 503, 503);
        assertFailure(() -> client.describe("Account"), SALESFORCE_REQUEST_ERROR, "Salesforce request failed with HTTP status 503 INJECTED_FAILURE: Injected failure");
        assertThat(server.requests()).containsExactly(DESCRIBE_ACCOUNT, DESCRIBE_ACCOUNT);
        // the third failure is still queued, and is within the bound of the next call
        assertThat(client.describe("Account").name()).isEqualTo("Account");
    }

    @Test
    void testApiLimitIsNotRetried()
    {
        SalesforceClient client = createClient(_ -> {});
        client.objectNames();
        server.resetRecordings();
        server.failNextRequests(403);
        assertFailure(() -> client.describe("Account"), SALESFORCE_API_LIMIT_EXCEEDED, "Salesforce request failed with HTTP status 403 REQUEST_LIMIT_EXCEEDED: Injected failure");
        assertThat(server.requests()).containsExactly(DESCRIBE_ACCOUNT);
    }

    @Test
    void testApiUsageThreshold()
    {
        SalesforceClient client = createClient(config -> config.setApiUsageThreshold(0.9));
        server.setLimitInfo("api-usage=80/100; api-bursts=1/750");
        client.describe("Account");
        client.checkApiAllowance();

        server.setLimitInfo("api-usage=90/100");
        client.describe("Invoice__c");
        assertFailure(client::checkApiAllowance, SALESFORCE_API_LIMIT_EXCEEDED, "Salesforce API usage is 90 of 100 requests, which reaches the limit set with salesforce.api-usage-threshold");
    }

    @Test
    void testApiUsageIsReadAgainAtThreshold()
    {
        SalesforceClient client = createClient(config -> config.setApiUsageThreshold(0.9));
        server.setLimitInfo("api-usage=95/100");
        client.describe("Account");
        // a worker sends no request other than for a scan, so it must not rely on usage from the past
        server.setLimitInfo("api-usage=1/100");
        client.checkApiAllowance();
    }

    @Test
    void testConcurrentTokenRenewal()
            throws Exception
    {
        SalesforceClient client = createClient(config -> config.setMetadataCacheTtl(new Duration(0, SECONDS)));
        client.describe("Account");
        int tokenRequests = server.tokenRequests();
        server.expireTokens();
        try (ExecutorService executor = newFixedThreadPool(16)) {
            List<Future<SalesforceObject>> futures = executor.invokeAll(nCopies(64, () -> client.describe("Account")));
            for (Future<SalesforceObject> future : futures) {
                assertThat(future.get().name()).isEqualTo("Account");
            }
        }
        assertThat(server.tokenRequests()).isEqualTo(tokenRequests + 1);
    }

    @Test
    void testCompression()
    {
        SalesforceClient client = createClient(_ -> {});
        String soql = "SELECT Name FROM Account";
        server.addQueryResult(soql, "{\"Name\":\"a\"}");
        assertThat(client.query(soql, Optional.empty(), ImmutableList.of("Name")).rows()).containsExactly(new String[] {"a"});
        assertThat(server.lastResponseCompressed()).isTrue();
    }

    @Test
    void testRedirectIsNotFollowed()
    {
        SalesforceClient client = createClient(_ -> {});
        client.objectNames();
        server.failNextRequests(302);
        assertFailure(() -> client.describe("Account"), SALESFORCE_REQUEST_ERROR, "Salesforce request failed with HTTP status 302 : Salesforce answered with a redirect, which is not followed");
    }

    @Test
    void testRestPagination()
    {
        SalesforceClient client = createClient(_ -> {});
        String soql = "SELECT Name FROM Account";
        server.addQueryResult(soql, "{\"Name\":\"a\"}", "{\"Name\":\"b\"}", "{\"Name\":null}", "{\"Name\":\"d\"}", "{\"Name\":\"e\"}");
        server.setPageSize(2);

        List<String> names = new ArrayList<>();
        int pages = 0;
        Optional<String> next = Optional.empty();
        do {
            QueryPage page = client.query(soql, next, ImmutableList.of("Name"));
            page.rows().forEach(row -> names.add(row[0]));
            next = page.next();
            pages++;
        }
        while (next.isPresent());
        assertThat(names).containsExactly("a", "b", null, "d", "e");
        assertThat(pages).isEqualTo(3);
        assertThat(server.queries()).containsExactly(soql);
    }

    @Test
    void testInvalidQueryLocator()
    {
        SalesforceClient client = createClient(_ -> {});
        assertThatThrownBy(() -> client.query("", Optional.of("/services/data/v62.0/query/01gExpired-2000"), ImmutableList.of()))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(SALESFORCE_QUERY_ERROR.toErrorCode()))
                .hasMessageContaining("INVALID_QUERY_LOCATOR")
                .hasMessageContaining("Run the query again");
        // the token is sent to the configured instance only
        assertFailure(
                () -> client.query("", Optional.of("https://elsewhere.example.com/services/data/v62.0/query/01g-2000"), ImmutableList.of()),
                SALESFORCE_INVALID_RESPONSE,
                "Salesforce returned an unexpected URL for the next records");
    }

    @Test
    void testMalformedQuery()
    {
        SalesforceClient client = createClient(_ -> {});
        assertFailure(() -> client.query("SELECT Nothing FROM Account", Optional.empty(), ImmutableList.of()), SALESFORCE_QUERY_ERROR, "Salesforce request failed with HTTP status 400 MALFORMED_QUERY: No result is registered for: SELECT Nothing FROM Account");
    }

    @Test
    void testBulkLifecycle()
            throws Exception
    {
        SalesforceClient client = createClient(_ -> {});
        String soql = "SELECT Name FROM Account";
        server.addBulkResult(soql, "\"Name\"\n\"a\"\n\"comma, \"\"quoted\"\"\"\n\"\"\n\"d\"\n\"two\r\nlines\nor three\"\n");
        server.setPageSize(2);
        server.setBulkPollsBeforeComplete(2);

        List<Object> names = new ArrayList<>();
        try (SalesforcePageSource pageSource = createPageSource(client, soql)) {
            while (!pageSource.isFinished()) {
                pageSource.isBlocked().get(10, SECONDS);
                SourcePage page = pageSource.getNextSourcePage();
                if (page != null) {
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        names.add(VARCHAR.getObjectValue(page.getBlock(0), position));
                    }
                }
            }
        }
        assertThat(names).containsExactly("a", "comma, \"quoted\"", null, "d", "two\r\nlines\nor three");
        // one job is created, it is not aborted, and it is removed
        assertThat(server.bulkQueries()).containsExactly(soql);
        assertThat(server.abortedJobs()).isEmpty();
        assertThat(server.deletedJobs()).hasSize(1);
        assertThat(server.queries()).isEmpty();
    }

    @Test
    void testBulkJobIsAbortedOnCancellation()
            throws Exception
    {
        SalesforceClient client = createClient(_ -> {});
        String soql = "SELECT Name FROM Account";
        server.addBulkResult(soql, "\"Name\"\n\"a\"\n");
        server.setBulkPollsBeforeComplete(1000);

        SalesforcePageSource pageSource = createPageSource(client, soql);
        assertThat(pageSource.getNextSourcePage()).isNull();
        assertThat(pageSource.isFinished()).isFalse();
        // the engine closes the page source when the query is cancelled
        pageSource.close();
        assertThat(pageSource.isFinished()).isTrue();
        assertThat(server.abortedJobs()).hasSize(1);
        assertThat(server.deletedJobs()).isEqualTo(server.abortedJobs());
    }

    @Test
    void testQueryTimeout()
            throws Exception
    {
        SalesforceClient client = createClient(_ -> {});
        try (SalesforcePageSource pageSource = new SalesforcePageSource(client, "SELECT Name FROM Account", ImmutableList.of(NAME), false, false, new Duration(1, MILLISECONDS), new Duration(1, MILLISECONDS), 1000)) {
            Thread.sleep(20);
            assertThatThrownBy(pageSource::getNextSourcePage).hasMessage("Salesforce query exceeded salesforce.query-timeout");
        }
    }

    private static SalesforcePageSource createPageSource(SalesforceClient client, String soql)
    {
        return new SalesforcePageSource(client, soql, ImmutableList.of(NAME), true, false, new Duration(1, MINUTES), new Duration(10, MILLISECONDS), 1000);
    }

    private SalesforceClient createClient(Consumer<SalesforceConfig> customizer)
    {
        SalesforceConfig config = new SalesforceConfig()
                .setInstanceUrl(server.baseUri())
                .setClientId(TestingSalesforceServer.CLIENT_ID)
                .setClientSecret(TestingSalesforceServer.CLIENT_SECRET)
                .setRetryBackoff(new Duration(1, MILLISECONDS));
        customizer.accept(config);
        return new SalesforceClient(httpClient, new SalesforceAuthenticator(httpClient, config), new SalesforceStats(), config);
    }

    private static void assertFailure(ThrowingCallable callable, ErrorCodeSupplier errorCode, String message)
    {
        assertThatThrownBy(callable)
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(errorCode.toErrorCode()))
                .hasMessage(message);
    }
}
