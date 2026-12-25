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
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static org.assertj.core.api.Assertions.assertThat;

/// Runs against a real Salesforce organization, such as a Developer Edition, when the environment
/// variables SALESFORCE_INSTANCE_URL, SALESFORCE_CLIENT_ID and SALESFORCE_CLIENT_SECRET of a
/// client credentials application are set. It checks the behavior of Salesforce that the
/// connector relies on and that Salesforce does not document.
@EnabledIfEnvironmentVariable(named = "SALESFORCE_INSTANCE_URL", matches = ".+")
final class TestSalesforceLive
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        ImmutableMap<String, String> credentials = ImmutableMap.of(
                "salesforce.instance-url", System.getenv("SALESFORCE_INSTANCE_URL"),
                "salesforce.client-id", System.getenv("SALESFORCE_CLIENT_ID"),
                "salesforce.client-secret", System.getenv("SALESFORCE_CLIENT_SECRET"));
        return SalesforceQueryRunner.createQueryRunner(ImmutableMap.of(
                "salesforce", ImmutableMap.<String, String>builder().putAll(credentials).put("salesforce.query-mode", "REST").buildOrThrow(),
                "salesforce_bulk", ImmutableMap.<String, String>builder().putAll(credentials).put("salesforce.query-mode", "BULK").buildOrThrow()));
    }

    @Test
    void testMetadata()
    {
        assertThat(computeActual("SHOW TABLES").getOnlyColumnAsSet()).contains("account", "user");
        assertThat(computeActual("SHOW COLUMNS FROM account").getMaterializedRows()).isNotEmpty();
    }

    @Test
    void testPushdownMatchesTrino()
    {
        // each pair is the same question, answered once by Salesforce and once by Trino
        assertThat(computeScalar("SELECT count(*) FROM account"))
                .isEqualTo(computeScalar("SELECT count(*) FROM (SELECT id FROM account WHERE rand() >= 0)"));
        assertThat(computeScalar("SELECT count(*) FROM account WHERE numberofemployees > 100"))
                .isEqualTo(computeScalar("SELECT count(*) FROM (SELECT numberofemployees FROM account WHERE rand() >= 0) WHERE numberofemployees > 100"));
        assertThat(computeScalar("SELECT count(*) FROM account WHERE numberofemployees IS NULL"))
                .isEqualTo(computeScalar("SELECT count(*) FROM (SELECT numberofemployees FROM account WHERE rand() >= 0) WHERE numberofemployees IS NULL"));
        // an aggregation over no records returns one row: count 0, the rest null
        MaterializedResult empty = computeActual("SELECT count(*), sum(numberofemployees), max(createddate) FROM account WHERE numberofemployees < -1");
        assertThat(empty.getRowCount()).isEqualTo(1);
        assertThat(empty.getMaterializedRows().getFirst().getFields()).containsExactly(0L, null, null);
    }

    @Test
    void testBulkMatchesRest()
    {
        assertEqualsIgnoreOrder(
                computeActual("SELECT id, name, createddate, numberofemployees FROM salesforce_bulk.default.account").getMaterializedRows(),
                computeActual("SELECT id, name, createddate, numberofemployees FROM account").getMaterializedRows());
    }
}
