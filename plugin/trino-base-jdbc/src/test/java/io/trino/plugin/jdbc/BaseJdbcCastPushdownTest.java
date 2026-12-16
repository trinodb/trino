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
package io.trino.plugin.jdbc;

import io.trino.Session;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedResult;
import io.trino.testing.sql.SqlExecutor;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Optional;

import static io.trino.testing.assertions.TrinoExceptionAssert.assertThatTrinoException;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public abstract class BaseJdbcCastPushdownTest
        extends AbstractTestQueryFramework
{
    protected abstract String leftTable();

    protected abstract String rightTable();

    protected abstract SqlExecutor onRemoteDatabase();

    protected abstract List<CastTestCase> supportedCastTypePushdown();

    protected abstract List<CastTestCase> unsupportedCastTypePushdown();

    protected abstract List<InvalidCastTestCase> invalidCast();

    @ParameterizedTest
    @MethodSource("supportedCastTypePushdown")
    public void testProjectionWithSupportedCastPushdown(CastTestCase testCase)
    {
        assertThat(query("SELECT CAST(%s AS %s) FROM %s".formatted(testCase.sourceColumn(), testCase.castType(), leftTable())))
                .isFullyPushedDown();
    }

    @ParameterizedTest
    @MethodSource("unsupportedCastTypePushdown")
    public void testProjectionWithUnsupportedCastPushdown(CastTestCase testCase)
    {
        assertThat(query("SELECT CAST(%s AS %s) FROM %s".formatted(testCase.sourceColumn(), testCase.castType(), leftTable())))
                .isNotFullyPushedDown(ProjectNode.class);
    }

    @ParameterizedTest
    @MethodSource("supportedCastTypePushdown")
    public void testJoinWithSupportedCastPushdown(CastTestCase testCase)
    {
        assertThat(query("SELECT l.id FROM %s l JOIN %s r ON CAST(l.%s AS %s) = r.%s".formatted(leftTable(), rightTable(), testCase.sourceColumn(), testCase.castType(), testCase.targetColumn())))
                .isFullyPushedDown();
    }

    @ParameterizedTest
    @MethodSource("unsupportedCastTypePushdown")
    public void testJoinWithUnsupportedCastPushdown(CastTestCase testCase)
    {
        assertThat(query("SELECT l.id FROM %s l JOIN %s r ON CAST(l.%s AS %s) = r.%s".formatted(leftTable(), rightTable(), testCase.sourceColumn(), testCase.castType(), testCase.targetColumn())))
                .joinIsNotFullyPushedDown();
    }

    @ParameterizedTest
    @MethodSource("invalidCast")
    public void testInvalidCast(InvalidCastTestCase testCase)
    {
        assertInvalidCast(leftTable(), List.of(testCase));
    }

    protected void assertInvalidCast(String tableName, List<InvalidCastTestCase> invalidCastTestCases)
    {
        Session withoutPushdown = Session.builder(getSession())
                .setSystemProperty("allow_pushdown_into_connectors", "false")
                .build();

        for (InvalidCastTestCase testCase : invalidCastTestCases) {
            if (testCase.pushdownErrorMessage().isPresent()) {
                assertInvalidCastFailure(getSession(), tableName, testCase, testCase.pushdownErrorMessage().get());
                assertInvalidCastFailure(withoutPushdown, tableName, testCase, testCase.errorMessage());
            }
            else {
                assertInvalidCastFailure(getSession(), tableName, testCase, testCase.errorMessage());
            }
        }
    }

    private void assertInvalidCastFailure(Session session, String tableName, InvalidCastTestCase testCase, String expectedMessage)
    {
        String sql = "SELECT CAST(%s AS %s) FROM %s".formatted(testCase.sourceColumn(), testCase.castType(), tableName);
        MaterializedResult result;
        try {
            result = getQueryRunner().execute(session, sql).toTestTypes();
        }
        catch (Throwable throwable) {
            try {
                assertThatTrinoException(throwable)
                        .hasMessageMatching(expectedMessage);
            }
            catch (AssertionError e) {
                throw invalidCastAssertionError(tableName, testCase, sql, e);
            }
            return;
        }

        throw invalidCastAssertionError(
                tableName,
                testCase,
                sql,
                new AssertionError("Expected invalid cast query to fail, but it returned " + describeResult(result)));
    }

    private static AssertionError invalidCastAssertionError(String tableName, InvalidCastTestCase testCase, String sql, AssertionError cause)
    {
        return new AssertionError(
                "Invalid cast assertion failed for table '%s', source column '%s', cast type '%s', query: %s"
                        .formatted(tableName, testCase.sourceColumn(), testCase.castType(), sql),
                cause);
    }

    private static String describeResult(MaterializedResult result)
    {
        if (result.getRowCount() == 0) {
            return "0 rows";
        }

        List<?> sampleRows = result.getMaterializedRows().stream()
                .limit(10)
                .toList();
        if (result.getRowCount() > sampleRows.size()) {
            return "%s rows, first %s: %s".formatted(result.getRowCount(), sampleRows.size(), sampleRows);
        }
        return "%s rows: %s".formatted(result.getRowCount(), sampleRows);
    }

    public record CastTestCase(String sourceColumn, String castType, String targetColumn)
    {
        public CastTestCase
        {
            requireNonNull(sourceColumn, "sourceColumn is null");
            requireNonNull(castType, "castType is null");
            requireNonNull(targetColumn, "targetColumn is null");
        }
    }

    public record InvalidCastTestCase(String sourceColumn, String castType, String errorMessage, Optional<String> pushdownErrorMessage)
    {
        public InvalidCastTestCase(String sourceColumn, String castType)
        {
            this(sourceColumn, castType, "(.*)Cannot cast (.*) to (.*)");
        }

        public InvalidCastTestCase(String sourceColumn, String castType, String errorMessage)
        {
            this(sourceColumn, castType, errorMessage, Optional.empty());
        }

        public InvalidCastTestCase(String sourceColumn, String castType, String errorMessage, @Language("RegExp") String pushdownErrorMessage)
        {
            this(sourceColumn, castType, errorMessage, Optional.of(pushdownErrorMessage));
        }

        public InvalidCastTestCase
        {
            requireNonNull(sourceColumn, "sourceColumn is null");
            requireNonNull(castType, "castType is null");
            requireNonNull(errorMessage, "errorMessage is null");
            requireNonNull(pushdownErrorMessage, "pushdownErrorMessage is null");
        }
    }
}
