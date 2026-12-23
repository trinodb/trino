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
package io.trino.tests.product.suite;

import io.trino.tests.product.TestGroup;
import io.trino.tests.product.postgresql.PostgresqlBasicEnvironment;
import io.trino.tests.product.postgresql.PostgresqlSecretsProviderEnvironment;
import io.trino.tests.product.suite.SuiteRunner.TestRunResult;

import java.util.ArrayList;
import java.util.List;

/**
 * JUnit 5 test suite for PostgreSQL connector tests.
 * <p>
 * This suite runs two sequential test runs:
 * <ol>
 *   <li>PostgreSQL basic tests: All tests tagged with {@code postgresql} but not {@code postgresql_secrets_provider}</li>
 *   <li>PostgreSQL secrets-provider tests: All tests tagged with {@code postgresql_secrets_provider}</li>
 * </ol>
 * <p>
 * To run this suite:
 * <pre>
 * mvn exec:java -Dexec.mainClass="io.trino.tests.product.suite.SuitePostgresql"
 * </pre>
 */
public final class SuitePostgresql
{
    private SuitePostgresql() {}

    public static void main(String[] args)
            throws Exception
    {
        SuiteRunner.initialize(SuitePostgresql.class);

        List<TestRunResult> results = new ArrayList<>();

        // Run 1: PostgreSQL basic tests
        results.add(SuiteRunner.forEnvironment(PostgresqlBasicEnvironment.class)
                .includeTag(TestGroup.Postgresql.class)
                .excludeTag(TestGroup.PostgresqlSecretsProvider.class)
                .run());

        // Run 2: PostgreSQL tests with secrets-provider configuration
        results.add(SuiteRunner.forEnvironment(PostgresqlSecretsProviderEnvironment.class)
                .includeTag(TestGroup.PostgresqlSecretsProvider.class)
                .run());

        // Print combined summary
        SuiteRunner.printSummary(results);

        // Exit with appropriate code
        System.exit(SuiteRunner.hasFailures(results) ? 1 : 0);
    }
}
