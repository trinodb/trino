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
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import static com.google.common.base.Strings.nullToEmpty;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

/// Optional test against a real Zendesk account. It needs the licensed CData JDBC driver, which is not
/// part of this repository, so it only runs when `ZENDESK_JDBC_URL` is set:
///
/// ```
/// ./mvnw test -pl plugin/trino-cdata -Dtest=TestCDataZendeskIntegration -Dcdata.driver.jar=/path/to/cdata.jdbc.zendesk.jar
/// ```
///
/// Only row counts and column names are asserted. No ticket data is printed.
@EnabledIfEnvironmentVariable(named = "ZENDESK_JDBC_URL", matches = ".+")
final class TestCDataZendeskIntegration
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder().setCatalog("zendesk").build()).build();
        try {
            queryRunner.installPlugin(new CDataPlugin());
            queryRunner.createCatalog("zendesk", "cdata", ImmutableMap.<String, String>builder()
                    .put("cdata.driver-class", "cdata.jdbc.zendesk.ZendeskDriver")
                    .put("connection-url", System.getenv("ZENDESK_JDBC_URL"))
                    .put("cdata.connection-properties", "OAuthClientId=%s;OAuthClientSecret=%s;OAuthAccessToken=%s;OAuthRefreshToken=%s;RTK=%s".formatted(
                            environment("ZENDESK_CLIENT_ID"),
                            environment("ZENDESK_CLIENT_SECRET"),
                            environment("ZENDESK_ACCESS_TOKEN"),
                            environment("ZENDESK_REFRESH_TOKEN"),
                            environment("CDATA_ZENDESK_RTK")))
                    .put("case-insensitive-name-matching", "true")
                    .put("metadata.cache-ttl", "10m")
                    .buildOrThrow());
            return queryRunner;
        }
        catch (Throwable e) {
            queryRunner.close();
            throw e;
        }
    }

    @Test
    void testTickets()
    {
        String schema = (String) computeScalar("SELECT table_schema FROM zendesk.information_schema.tables WHERE table_name = 'tickets'");
        String tickets = "zendesk.\"%s\".tickets".formatted(schema);

        assertThat(query("SHOW SCHEMAS FROM zendesk")).result().onlyColumnAsSet().contains(schema);
        assertThat(query("SHOW TABLES FROM zendesk.\"%s\"".formatted(schema))).result().onlyColumnAsSet().contains("tickets");
        assertThat(query("SELECT column_name FROM zendesk.information_schema.columns WHERE table_schema = '%s' AND table_name = 'tickets'".formatted(schema)))
                .result().onlyColumnAsSet().contains("id", "subject", "status");

        assertThat(computeActual("SELECT * FROM %s LIMIT 10".formatted(tickets)).getRowCount()).isLessThanOrEqualTo(10);

        MaterializedResult open = computeActual("SELECT id, subject, status FROM %s WHERE status = 'open' LIMIT 100".formatted(tickets));
        assertThat(open.getRowCount()).isLessThanOrEqualTo(100);
        assertThat(open.getMaterializedRows()).allSatisfy(row -> assertThat(row.getField(2)).isEqualTo("open"));

        long total = (long) computeScalar("SELECT count(*) FROM " + tickets);
        assertThat(computeScalar("SELECT sum(total_tickets) FROM (SELECT status, count(*) AS total_tickets FROM %s GROUP BY status)".formatted(tickets)))
                .isEqualTo(total);
    }

    private static String environment(String name)
    {
        return nullToEmpty(System.getenv(name));
    }
}
