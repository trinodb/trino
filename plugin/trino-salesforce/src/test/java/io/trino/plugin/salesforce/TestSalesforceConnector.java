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

import com.google.common.collect.ImmutableMap;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Base64;
import java.util.Map;
import java.util.Random;
import java.util.stream.IntStream;

import static io.trino.plugin.salesforce.SalesforceQueryRunner.WIDE_COLUMNS;
import static io.trino.plugin.salesforce.SalesforceQueryRunner.addTestObjects;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/// Runs queries through the engine against [TestingSalesforceServer], and checks the SOQL
/// that reaches Salesforce together with the result.
@Execution(SAME_THREAD)
final class TestSalesforceConnector
        extends AbstractTestQueryFramework
{
    private static final String ACME =
            """
            {"attributes":{"type":"Account"},"Id":"001000000000001AAA","Name":"Acme","Industry":"Energy","AnnualRevenue":1000000.50,\
            "NumberOfEmployees":120,"Active__c":true,"CreatedDate":"2024-01-15T10:30:00.000+0000","LastActivityDate":"2024-02-01",\
            "OwnerId":"005000000000001AAA","BillingAddress":{"city":"Pune","country":"India"},"Score__c":1234567890123456.75,"Rating__c":4.5,"Description":"First"}""";
    private static final String LOWER_CASE_ACME =
            """
            {"attributes":{"type":"Account"},"Id":"001000000000002AAA","Name":"acme","Industry":null,"AnnualRevenue":null,\
            "NumberOfEmployees":7,"Active__c":false,"CreatedDate":"2023-06-01T00:00:00.000+0000","LastActivityDate":null,\
            "OwnerId":"005000000000001AAA","BillingAddress":null,"Score__c":null,"Rating__c":null,"Description":null}""";
    private static final String ALL_FIELDS = "Id, Name, Industry, AnnualRevenue, NumberOfEmployees, Active__c, CreatedDate, LastActivityDate, OwnerId, BillingAddress, Score__c, Rating__c, Description";

    private TestingSalesforceServer server;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        server = closeAfterClass(new TestingSalesforceServer());
        addTestObjects(server);
        return SalesforceQueryRunner.createQueryRunner(ImmutableMap.of(
                "salesforce", catalog("salesforce.query-mode", "REST"),
                "salesforce_group_by", catalog("salesforce.query-mode", "REST", "salesforce.group-by-pushdown.enabled", "true"),
                "salesforce_bulk", catalog("salesforce.query-mode", "BULK"),
                "salesforce_auto", catalog("salesforce.bulk.row-threshold", "10"),
                "salesforce_uncached", catalog("salesforce.metadata.cache-ttl", "0s")));
    }

    private Map<String, String> catalog(String... properties)
    {
        ImmutableMap.Builder<String, String> catalog = ImmutableMap.<String, String>builder().putAll(server.connectorProperties());
        for (int i = 0; i < properties.length; i += 2) {
            catalog.put(properties[i], properties[i + 1]);
        }
        return catalog.buildOrThrow();
    }

    @BeforeEach
    void reset()
    {
        server.resetRecordings();
    }

    @AfterAll
    void clear()
    {
        server = null;
    }

    @Test
    void testShowTables()
    {
        // standard, custom and managed package objects. The object that cannot be queried is left out
        assertQuery("SHOW TABLES", "VALUES 'account', 'flowview', 'invoice__c', 'ns__managed__c', 'wide__c'");
        assertQuery("SHOW SCHEMAS", "VALUES 'default', 'information_schema'");
        assertQueryFails("SELECT * FROM hidden", ".*Table 'salesforce.default.hidden' does not exist");
    }

    @Test
    void testDescribe()
    {
        assertThat(computeActual("SHOW COLUMNS FROM account").getMaterializedRows().stream().map(Object::toString))
                .containsExactly(
                        "[id, varchar(18), filterable, sortable, groupable, Id label]",
                        "[name, varchar, filterable, sortable, groupable, Name label]",
                        "[industry, varchar, filterable, sortable, groupable, Industry label]",
                        "[annualrevenue, double, filterable, sortable, AnnualRevenue label]",
                        "[numberofemployees, integer, filterable, sortable, NumberOfEmployees label]",
                        "[active__c, boolean, filterable, sortable, groupable, Active__c label]",
                        "[createddate, timestamp(3) with time zone, filterable, sortable, CreatedDate label]",
                        "[lastactivitydate, date, filterable, sortable, groupable, LastActivityDate label]",
                        "[ownerid, varchar(18), filterable, sortable, groupable, Owner ID (references User, relationship Owner)]",
                        "[billingaddress, varchar, , BillingAddress label]",
                        "[score__c, double, filterable, sortable, Score__c label]",
                        "[rating__c, double, filterable, sortable, Rating__c label]",
                        "[description, varchar, , Description label]");
        assertQuery(
                "SELECT column_name, is_nullable FROM information_schema.columns WHERE table_schema = 'default' AND table_name = 'invoice__c'",
                "VALUES ('id', 'NO'), ('amount__c', 'YES')");
    }

    @Test
    void testListColumnsOfAllTables()
    {
        assertQuery(
                "SELECT table_name, count(*) FROM salesforce_uncached.information_schema.columns WHERE table_schema = 'default' GROUP BY table_name",
                "VALUES ('account', 13), ('flowview', 3), ('invoice__c', 2), ('ns__managed__c', 1), ('wide__c', 400)");

        // one object that cannot be described does not hide the others
        server.setUndescribableObject("Account");
        try {
            assertQuery(
                    "SELECT DISTINCT table_name FROM salesforce_uncached.information_schema.columns WHERE table_schema = 'default'",
                    "VALUES 'flowview', 'invoice__c', 'ns__managed__c', 'wide__c'");
        }
        finally {
            server.setUndescribableObject("");
        }
    }

    @Test
    void testSelectAll()
    {
        server.addQueryResult("SELECT " + ALL_FIELDS + " FROM Account", ACME, LOWER_CASE_ACME);
        assertThat(computeActual("SELECT * FROM account").getMaterializedRows().stream().map(Object::toString))
                .containsExactly(
                        "[001000000000001AAA, Acme, Energy, 1000000.5, 120, true, 2024-01-15T10:30Z[UTC], 2024-02-01, 005000000000001AAA, {\"city\":\"Pune\",\"country\":\"India\"}, 1.2345678901234568E15, 4.5, First]",
                        "[001000000000002AAA, acme, null, null, 7, false, 2023-06-01T00:00Z[UTC], null, 005000000000001AAA, null, null, null, null]");
        assertThat(server.queries()).containsExactly("SELECT " + ALL_FIELDS + " FROM Account");
    }

    @Test
    void testRestPagination()
    {
        server.addQueryResult("SELECT Name FROM Account", "{\"Name\":\"a\"}", "{\"Name\":\"b\"}", "{\"Name\":\"c\"}");
        server.setPageSize(1);
        try {
            assertQuery("SELECT name FROM account", "VALUES 'a', 'b', 'c'");
        }
        finally {
            server.setPageSize(2000);
        }
    }

    @Test
    void testFilterPushdown()
    {
        server.addQueryResult("SELECT Name FROM Account WHERE NumberOfEmployees > 100", "{\"Name\":\"Acme\"}");
        assertQuery("SELECT name FROM account WHERE numberofemployees > 100", "VALUES 'Acme'");
        assertThat(server.queries()).containsExactly("SELECT Name FROM Account WHERE NumberOfEmployees > 100");

        server.addQueryResult(
                "SELECT Name FROM Account WHERE Active__c = true AND CreatedDate >= 2024-01-01T00:00:00Z AND (LastActivityDate = 2024-02-01 OR LastActivityDate = null) AND (Score__c >= 10.0 AND Score__c <= 20.0)",
                "{\"Name\":\"Acme\"}");
        assertQuery(
                """
                SELECT name FROM account
                WHERE active__c AND createddate >= TIMESTAMP '2024-01-01 00:00:00 UTC'
                AND (lastactivitydate = DATE '2024-02-01' OR lastactivitydate IS NULL) AND score__c BETWEEN 10 AND 20
                """,
                "VALUES 'Acme'");

        server.addQueryResult("SELECT Name FROM Account WHERE Active__c = false", "{\"Name\":\"acme\"}");
        assertQuery("SELECT name FROM account WHERE NOT active__c", "VALUES 'acme'");
        assertQuery("SELECT name FROM account WHERE active__c <> true", "VALUES 'acme'");
    }

    @Test
    void testTextFilterIsAppliedAgain()
    {
        // Salesforce compares text regardless of case, so it also returns the record that Trino must not
        server.addQueryResult("SELECT Name FROM Account WHERE Name = 'Acme'", "{\"Name\":\"Acme\"}", "{\"Name\":\"acme\"}");
        assertQuery("SELECT name FROM account WHERE name = 'Acme'", "VALUES 'Acme'");

        server.addQueryResult("SELECT Id, Name FROM Account WHERE Name IN ('O\\'Brien', 'acme')", "{\"Id\":\"001000000000002AAA\",\"Name\":\"acme\"}");
        assertQuery("SELECT id FROM account WHERE name IN ('O''Brien', 'acme')", "VALUES '001000000000002AAA'");

        // a count must not be pushed down over a filter that Trino applies again
        server.addQueryResult("SELECT Name FROM Account WHERE Name = 'Acme'", "{\"Name\":\"Acme\"}", "{\"Name\":\"acme\"}");
        assertQuery("SELECT count(*) FROM account WHERE name = 'Acme'", "VALUES 1");
    }

    @Test
    void testFilterThatSalesforceCannotEvaluate()
    {
        // a text range, a field that is not filterable, and a condition over two fields
        server.addQueryResult("SELECT Name, Description FROM Account", "{\"Name\":\"Acme\",\"Description\":\"First\"}", "{\"Name\":\"acme\",\"Description\":null}");
        assertQuery("SELECT name FROM account WHERE description LIKE 'F%'", "VALUES 'Acme'");

        server.addQueryResult("SELECT Name FROM Account", "{\"Name\":\"Acme\"}", "{\"Name\":\"acme\"}");
        assertQuery("SELECT name FROM account WHERE name > 'Z'", "VALUES 'acme'");

        server.addQueryResult("SELECT Name, NumberOfEmployees, Active__c FROM Account", "{\"Name\":\"Acme\",\"NumberOfEmployees\":120,\"Active__c\":true}", "{\"Name\":\"acme\",\"NumberOfEmployees\":7,\"Active__c\":false}");
        assertQuery("SELECT name FROM account WHERE numberofemployees > 100 OR NOT active__c", "VALUES 'Acme', 'acme'");
    }

    @Test
    void testLimitPushdown()
    {
        server.addQueryResult("SELECT Name FROM Account LIMIT 1", "{\"Name\":\"Acme\"}");
        assertQuery("SELECT name FROM account LIMIT 1", "VALUES 'Acme'");

        server.addQueryResult("SELECT Name FROM Account WHERE NumberOfEmployees > 100 LIMIT 1", "{\"Name\":\"Acme\"}");
        assertQuery("SELECT name FROM account WHERE numberofemployees > 100 LIMIT 1", "VALUES 'Acme'");
    }

    @Test
    void testTopNPushdown()
    {
        server.addQueryResult("SELECT Name, NumberOfEmployees FROM Account ORDER BY NumberOfEmployees DESC NULLS LAST LIMIT 1", "{\"Name\":\"Acme\",\"NumberOfEmployees\":120}");
        assertQuery("SELECT name FROM account ORDER BY numberofemployees DESC LIMIT 1", "VALUES 'Acme'");

        // Salesforce orders text by the locale of its user
        server.addQueryResult("SELECT Name FROM Account", "{\"Name\":\"acme\"}", "{\"Name\":\"Acme\"}");
        assertQuery("SELECT name FROM account ORDER BY name LIMIT 1", "VALUES 'Acme'");
    }

    @Test
    void testAggregationPushdown()
    {
        server.addQueryResult("SELECT COUNT(Id) trino_agg_0 FROM Account", "{\"attributes\":{\"type\":\"AggregateResult\"},\"trino_agg_0\":2}");
        assertQuery("SELECT count(*) FROM account", "VALUES 2");

        server.addQueryResult(
                "SELECT COUNT(Id) trino_agg_0, SUM(Score__c) trino_agg_1, MAX(NumberOfEmployees) trino_agg_2, COUNT(Name) trino_agg_3 FROM Account WHERE Active__c = true",
                "{\"trino_agg_0\":1,\"trino_agg_1\":12.5,\"trino_agg_2\":120,\"trino_agg_3\":1}");
        assertQuery("SELECT count(*), sum(score__c), max(numberofemployees), count(name) FROM account WHERE active__c", "VALUES (1, 12.50, 120, 1)");

        // without a matching record Salesforce may return no row, where SQL returns one
        server.addQueryResult("SELECT COUNT(Id) trino_agg_0, MAX(NumberOfEmployees) trino_agg_1 FROM Account WHERE NumberOfEmployees > 1000");
        assertQuery("SELECT count(*), max(numberofemployees) FROM account WHERE numberofemployees > 1000", "VALUES (0, NULL)");

        // a filter that matches nothing needs no request
        server.resetRecordings();
        assertQuery("SELECT count(*) FROM account WHERE numberofemployees > 5 AND numberofemployees < 3", "VALUES 0");
        assertThat(server.queries()).isEmpty();
    }

    @Test
    void testAggregationThatStaysInTrino()
    {
        // amounts are converted by Salesforce in an organization with several currencies, and text is compared regardless of case
        server.addQueryResult("SELECT Name, AnnualRevenue FROM Account", "{\"Name\":\"Acme\",\"AnnualRevenue\":10.5}", "{\"Name\":\"acme\",\"AnnualRevenue\":null}");
        assertQuery("SELECT sum(annualrevenue), count(DISTINCT name) FROM account", "VALUES (10.50, 2)");

        // GROUP BY is not pushed down unless enabled
        server.addQueryResult("SELECT Active__c FROM Account", "{\"Active__c\":true}", "{\"Active__c\":false}", "{\"Active__c\":false}");
        assertQuery("SELECT active__c, count(*) FROM account GROUP BY active__c", "VALUES (true, 1), (false, 2)");
    }

    @Test
    void testGroupByPushdown()
    {
        server.addQueryResult("SELECT Active__c, COUNT(Id) trino_agg_0 FROM Account GROUP BY Active__c", "{\"Active__c\":true,\"trino_agg_0\":1}", "{\"Active__c\":false,\"trino_agg_0\":2}");
        assertQuery("SELECT active__c, count(*) FROM salesforce_group_by.default.account GROUP BY active__c", "VALUES (true, 1), (false, 2)");

        // text is not grouped by Salesforce
        server.addQueryResult("SELECT Industry FROM Account", "{\"Industry\":\"Energy\"}", "{\"Industry\":\"energy\"}");
        assertQuery("SELECT industry, count(*) FROM salesforce_group_by.default.account GROUP BY industry", "VALUES ('Energy', 1), ('energy', 1)");
    }

    @Test
    void testBulkMode()
    {
        server.addBulkResult("SELECT Id, Amount__c FROM Invoice__c", "\"Id\",\"Amount__c\"\n\"a0X000000000001AAA\",\"12.5\"\n\"a0X000000000002AAA\",\"\"\n");
        assertQuery("SELECT id, amount__c FROM salesforce_bulk.default.invoice__c", "VALUES ('a0X000000000001AAA', 12.50), ('a0X000000000002AAA', NULL)");
        assertThat(server.bulkQueries()).containsExactly("SELECT Id, Amount__c FROM Invoice__c");
        assertThat(server.queries()).isEmpty();
        assertThat(server.deletedJobs()).hasSize(1);

        // the Bulk API has no aggregation, no sorting worth using and no compound fields
        server.addQueryResult("SELECT COUNT(Id) trino_agg_0 FROM Invoice__c", "{\"trino_agg_0\":2}");
        assertQuery("SELECT count(*) FROM salesforce_bulk.default.invoice__c", "VALUES 2");
        server.addQueryResult("SELECT BillingAddress FROM Account", "{\"BillingAddress\":{\"city\":\"Pune\"}}");
        assertQuery("SELECT billingaddress FROM salesforce_bulk.default.account", "VALUES '{\"city\":\"Pune\"}'");
        assertThat(server.bulkQueries()).hasSize(1);
    }

    @Test
    void testAutoMode()
    {
        // above the threshold of 10 records
        server.addCount("SELECT COUNT() FROM Invoice__c", 50);
        server.addBulkResult("SELECT Id FROM Invoice__c", "\"Id\"\n\"a0X000000000001AAA\"\n");
        assertQuery("SELECT id FROM salesforce_auto.default.invoice__c", "VALUES 'a0X000000000001AAA'");
        assertThat(server.bulkQueries()).containsExactly("SELECT Id FROM Invoice__c");

        server.resetRecordings();
        server.addCount("SELECT COUNT() FROM Invoice__c WHERE Amount__c > 100.0", 3);
        server.addQueryResult("SELECT Id FROM Invoice__c WHERE Amount__c > 100.0", "{\"Id\":\"a0X000000000001AAA\"}");
        assertQuery("SELECT id FROM salesforce_auto.default.invoice__c WHERE amount__c > 100", "VALUES 'a0X000000000001AAA'");
        assertThat(server.bulkQueries()).isEmpty();

        // a small LIMIT needs no count
        server.resetRecordings();
        server.addQueryResult("SELECT Id FROM Invoice__c LIMIT 5", "{\"Id\":\"a0X000000000001AAA\"}");
        assertQuery("SELECT id FROM salesforce_auto.default.invoice__c LIMIT 5", "VALUES 'a0X000000000001AAA'");
        assertThat(server.queries()).containsExactly("SELECT Id FROM Invoice__c LIMIT 5");
    }

    @Test
    void testFederation()
    {
        server.addQueryResult("SELECT Name, NumberOfEmployees FROM Account", "{\"Name\":\"Acme\",\"NumberOfEmployees\":120}", "{\"Name\":\"acme\",\"NumberOfEmployees\":7}");
        assertQuery(
                "SELECT a.name, n.name FROM account a JOIN tpch.tiny.nation n ON a.numberofemployees = n.nationkey",
                "VALUES ('acme', 'GERMANY')");
    }

    @Test
    void testExplainShowsPushdown()
    {
        assertThat((String) computeScalar("EXPLAIN SELECT name FROM account WHERE numberofemployees > 100 LIMIT 3"))
                .contains("Account WHERE NumberOfEmployees > 100 LIMIT 3");
        assertThat((String) computeScalar("EXPLAIN SELECT count(*) FROM account"))
                .contains("Account GROUP BY []")
                .doesNotContain("Aggregate");
    }

    @Test
    void testNumberWithMoreDigitsThanDeclared()
    {
        // Salesforce stores a number as a double, and does not limit it to the declared scale
        server.addQueryResult("SELECT Id, Amount__c FROM Invoice__c", "{\"Id\":\"a0X000000000001AAA\",\"Amount__c\":1.23456}", "{\"Id\":\"a0X000000000002AAA\",\"Amount__c\":1.2345678901234568E+17}");
        assertQuery("SELECT * FROM invoice__c", "VALUES ('a0X000000000001AAA', 1.23456e0), ('a0X000000000002AAA', 1.2345678901234568e17)");
    }

    @Test
    void testLiteralsThatSalesforceRejects()
    {
        // a number above the range of an integer needs a decimal point
        server.addQueryResult("SELECT Id FROM Invoice__c WHERE Amount__c > 3000000000.0", "{\"Id\":\"a0X000000000001AAA\"}");
        assertQuery("SELECT id FROM invoice__c WHERE amount__c > 3000000000", "VALUES 'a0X000000000001AAA'");

        // which an integer field does not accept, so the filter stays in Trino
        server.addQueryResult("SELECT Id, Size FROM FlowView", "{\"Id\":\"300000000000001AAA\",\"Size\":4000000000}", "{\"Id\":\"300000000000002AAA\",\"Size\":1}");
        assertQuery("SELECT id FROM flowview WHERE size > 3000000000", "VALUES '300000000000001AAA'");

        // text that is no record ID
        server.addQueryResult("SELECT Id FROM Account", "{\"Id\":\"001000000000001AAA\"}");
        assertQueryReturnsEmptyResult("SELECT id FROM account WHERE id = 'abc'");

        server.addQueryResult("SELECT Name FROM Account", "{\"Name\":\"Acme\"}");
        assertQuery("SELECT name FROM account LIMIT 3000000000", "VALUES 'Acme'");
    }

    @Test
    void testLargeResponse()
    {
        // The HTTP client counts the bytes before decompression, so the text must not compress to less than 16 MB
        byte[] bytes = new byte[24_000];
        Random random = new Random(1);
        String[] records = new String[1000];
        for (int i = 0; i < records.length; i++) {
            random.nextBytes(bytes);
            records[i] = "{\"Description\":\"%s\"}".formatted(Base64.getEncoder().encodeToString(bytes));
        }
        server.addQueryResult("SELECT Description FROM Account", records);
        assertQuery("SELECT count(*), min(length(description)) FROM account", "VALUES (1000, 32000)");
    }

    @Test
    void testWideObject()
    {
        String columns = IntStream.range(0, WIDE_COLUMNS).mapToObj("Column_With_A_Long_Name_%03d__c"::formatted).collect(joining(", "));
        server.addQueryResult("SELECT " + columns + " FROM Wide__c", "{\"Column_With_A_Long_Name_000__c\":\"first\"}");
        assertThat(computeActual("SELECT * FROM wide__c").getMaterializedRows().getFirst().getField(0)).isEqualTo("first");
    }

    @Test
    void testCountOfObjectWithoutAggregation()
    {
        server.addQueryResult("SELECT Id FROM FlowView", "{\"Id\":\"300000000000001AAA\"}", "{\"Id\":\"300000000000002AAA\"}");
        assertQuery("SELECT count(*) FROM flowview", "VALUES 2");
        server.addQueryResult("SELECT IsActive FROM FlowView", "{\"IsActive\":true}", "{\"IsActive\":true}");
        assertQuery("SELECT count(*) FROM (SELECT DISTINCT isactive FROM salesforce_group_by.default.flowview)", "VALUES 1");
    }

    @Test
    void testReadOnly()
    {
        assertQueryFails("INSERT INTO invoice__c (id) VALUES ('x')", ".*does not support inserts.*");
        assertQueryFails("DELETE FROM invoice__c", ".*does not support .*");
        assertQueryFails("CREATE TABLE created (a integer)", ".*does not support creating tables.*");
    }
}
