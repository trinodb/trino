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
package io.trino.plugin.cdata;

import com.google.common.collect.ImmutableMap;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.List;

import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

/// Validates any licensed CData JDBC driver against a real account. It runs only when the driver
/// JAR is on the test class path (`-Dcdata.driver.jar=...`) and these environment variables are set:
///
/// - `CDATA_TEST_DRIVER_CLASS`, for example `cdata.jdbc.salesforce.SalesforceDriver`
/// - `CDATA_TEST_JDBC_URL`, without secrets
/// - `CDATA_TEST_CONNECTION_PROPERTIES`, the value of `cdata.connection-properties`
/// - `CDATA_TEST_CATALOG_PROPERTIES`, optional, more catalog properties as `name=value` lines
/// - `CDATA_TEST_TABLE`, optional, `schema.table` to read. The first table listed is used otherwise
///
/// Only `SELECT` and `SHOW` statements are executed. That writes are denied is covered by
/// [TestCDataConnector]. The table should be small, it is read several times.
@EnabledIfEnvironmentVariable(named = "CDATA_TEST_DRIVER_CLASS", matches = ".+")
final class TestCDataLiveDriver
        extends AbstractTestQueryFramework
{
    private static final String CATALOG = "live";

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        ImmutableMap.Builder<String, String> properties = ImmutableMap.<String, String>builder()
                .put("cdata.driver-class", System.getenv("CDATA_TEST_DRIVER_CLASS"))
                .put("connection-url", System.getenv("CDATA_TEST_JDBC_URL"))
                .put("cdata.connection-properties", System.getenv().getOrDefault("CDATA_TEST_CONNECTION_PROPERTIES", ""))
                .put("case-insensitive-name-matching", "true")
                .put("metadata.cache-ttl", "10m");
        System.getenv().getOrDefault("CDATA_TEST_CATALOG_PROPERTIES", "").lines()
                .map(line -> line.split("=", 2))
                .filter(pair -> pair.length == 2)
                .forEach(pair -> properties.put(pair[0].trim(), pair[1].trim()));

        QueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder().setCatalog(CATALOG).build()).build();
        try {
            queryRunner.installPlugin(new CDataPlugin());
            queryRunner.createCatalog(CATALOG, "cdata", properties.buildKeepingLast());
            return queryRunner;
        }
        catch (Throwable e) {
            queryRunner.close();
            throw e;
        }
    }

    @Test
    void testMetadataAndQueries()
    {
        String table = System.getenv("CDATA_TEST_TABLE");
        if (table == null || table.isBlank()) {
            List<Object> first = computeActual("SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema <> 'information_schema' ORDER BY 1, 2 LIMIT 1")
                    .getMaterializedRows().getFirst().getFields();
            table = "\"%s\".\"%s\"".formatted(first.get(0), first.get(1));
        }

        // metadata discovery and type mapping: every column of the table gets a Trino type
        assertThat(computeActual("SHOW SCHEMAS").getRowCount()).isGreaterThan(1);
        assertThat(computeActual("SHOW COLUMNS FROM " + table).getRowCount()).isPositive();

        // limit, and reading every mapped type
        long limited = computeActual("SELECT * FROM %s LIMIT 5".formatted(table)).getRowCount();
        assertThat(limited).isLessThanOrEqualTo(5);

        // pagination: the full count must not depend on how the rows are grouped
        long total = (long) computeScalar("SELECT count(*) FROM " + table);
        assertThat(total).isGreaterThanOrEqualTo(limited);
        String column = (String) computeActual("SHOW COLUMNS FROM " + table).getMaterializedRows().getFirst().getField(0);
        assertThat(computeScalar("SELECT coalesce(sum(c), 0) FROM (SELECT count(*) AS c FROM %s GROUP BY \"%s\")".formatted(table, column)))
                .isEqualTo(total);

        // join, executed by Trino on two scans
        assertThat(computeScalar("SELECT count(*) FROM (SELECT * FROM %1$s LIMIT 5) a CROSS JOIN (SELECT * FROM %1$s LIMIT 5) b".formatted(table)))
                .isEqualTo(limited * limited);
    }
}
