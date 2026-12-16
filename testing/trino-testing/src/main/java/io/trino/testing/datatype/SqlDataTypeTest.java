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
package io.trino.testing.datatype;

import io.trino.Session;
import io.trino.spi.type.Type;
import io.trino.sql.query.QueryAssertions;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TemporaryRelation;
import org.intellij.lang.annotations.Language;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.lang.String.format;
import static java.util.Collections.unmodifiableList;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

public final class SqlDataTypeTest
{
    public static SqlDataTypeTest create()
    {
        return new SqlDataTypeTest();
    }

    private final List<TestCase> testCases = new ArrayList<>();

    private SqlDataTypeTest() {}

    public SqlDataTypeTest addRoundTrip(@Language("SQL") String literal)
    {
        return addRoundTrip(literal, literal);
    }

    public SqlDataTypeTest addRoundTrip(@Language("SQL") String inputLiteral, @Language("SQL") String expectedLiteral)
    {
        testCases.add(new TestCase(Optional.empty(), Optional.empty(), inputLiteral, Optional.empty(), expectedLiteral));
        return this;
    }

    public SqlDataTypeTest addRoundTrip(@Language("SQL") String inputType, @Language("SQL") String literal, Type expectedType)
    {
        return addRoundTrip(inputType, literal, expectedType, literal);
    }

    public SqlDataTypeTest addRoundTrip(@Language("SQL") String inputType, @Language("SQL") String inputLiteral, Type expectedType, @Language("SQL") String expectedLiteral)
    {
        addRoundTrip(Optional.empty(), inputType, inputLiteral, expectedType, expectedLiteral);
        return this;
    }

    public SqlDataTypeTest addRoundTrip(String columnName, @Language("SQL") String inputType, @Language("SQL") String inputLiteral, Type expectedType, @Language("SQL") String expectedLiteral)
    {
        addRoundTrip(Optional.of(columnName), inputType, inputLiteral, expectedType, expectedLiteral);
        return this;
    }

    public SqlDataTypeTest addRoundTrip(Optional<String> columnName, @Language("SQL") String inputType, @Language("SQL") String inputLiteral, Type expectedType, @Language("SQL") String expectedLiteral)
    {
        testCases.add(new TestCase(columnName, Optional.of(inputType), inputLiteral, Optional.of(expectedType), expectedLiteral));
        return this;
    }

    public SqlDataTypeTest execute(QueryRunner queryRunner, DataSetup dataSetup)
    {
        return execute(queryRunner, queryRunner.getDefaultSession(), dataSetup);
    }

    public SqlDataTypeTest execute(QueryRunner queryRunner, Session session, DataSetup dataSetup)
    {
        return execute(queryRunner, List.of(session), dataSetup);
    }

    public SqlDataTypeTest execute(QueryRunner queryRunner, List<Session> sessions, DataSetup dataSetup)
    {
        checkState(!testCases.isEmpty(), "No test cases");
        checkArgument(!sessions.isEmpty(), "No sessions");
        try (TemporaryRelation temporaryRelation = dataSetup.setupTemporaryRelation(unmodifiableList(testCases))) {
            for (Session session : sessions) {
                try {
                    verifySelect(queryRunner, session, temporaryRelation);
                    verifyPredicate(queryRunner, session, temporaryRelation);
                }
                catch (AssertionError e) {
                    if (sessions.size() > 1) {
                        throw new AssertionError(format("Verification failed for time zone %s", session.getTimeZoneKey()), e);
                    }
                    throw e;
                }
                catch (RuntimeException e) {
                    if (sessions.size() > 1) {
                        throw new RuntimeException(format("Verification failed for time zone %s", session.getTimeZoneKey()), e);
                    }
                    throw e;
                }
            }
        }
        return this;
    }

    private void verifySelect(QueryRunner queryRunner, Session session, TemporaryRelation temporaryRelation)
    {
        String selectQuery = "SELECT * FROM " + temporaryRelation.getName();
        MaterializedResult actual = queryRunner.execute(session, selectQuery);
        MaterializedResult expected = queryRunner.execute(session, testCases.stream()
                .map(TestCase::getExpectedLiteral)
                .collect(joining(",", "VALUES ROW(", ")")));

        // Verify types if specified
        for (int column = 0; column < testCases.size(); column++) {
            TestCase testCase = testCases.get(column);
            if (testCase.getExpectedType().isPresent()) {
                Type expectedType = testCase.getExpectedType().get();
                assertThat(actual.getTypes())
                        .as(format("Output types for query [%s]", selectQuery))
                        .element(column).isEqualTo(expectedType);
                assertThat(expected.getTypes())
                        .as(format("Expected literal type at column %d (check consistency of expected type and expected literal)", column + 1))
                        .element(column).isEqualTo(expectedType);
            }
        }

        verifyColumnValues(actual, expected, temporaryRelation);
    }

    private void verifyColumnValues(MaterializedResult actual, MaterializedResult expected, TemporaryRelation temporaryRelation)
    {
        assertThat(actual.getRowCount())
                .as("Row count for round-trip relation %s", temporaryRelation.getName())
                .isEqualTo(expected.getRowCount());

        for (int row = 0; row < actual.getRowCount(); row++) {
            MaterializedRow actualRow = actual.getMaterializedRows().get(row);
            MaterializedRow expectedRow = expected.getMaterializedRows().get(row);
            assertThat(actualRow.getFieldCount())
                    .as("Column count for round-trip relation %s row %s", temporaryRelation.getName(), row + 1)
                    .isEqualTo(expectedRow.getFieldCount());

            for (int column = 0; column < testCases.size(); column++) {
                assertThat(new MaterializedRow(actualRow.getPrecision(), actualRow.getField(column)))
                        .as("Round-trip mismatch for row %s, column %s (%s) in %s: %s", row + 1, column + 1, getColumnName(column), temporaryRelation.getName(), testCases.get(column))
                        .isEqualTo(new MaterializedRow(expectedRow.getPrecision(), expectedRow.getField(column)));
            }
        }
    }

    private void verifyPredicate(QueryRunner queryRunner, Session session, TemporaryRelation temporaryRelation)
    {
        String queryWithAll = "SELECT 'all found' FROM " + temporaryRelation.getName() + " WHERE " +
                IntStream.range(0, testCases.size())
                        .mapToObj(this::getPredicate)
                        .collect(joining(" AND "));

        MaterializedResult result = queryRunner.execute(session, queryWithAll);
        if (result.getOnlyColumnAsSet().equals(Set.of("all found"))) {
            return;
        }

        @SuppressWarnings("resource") // Closing QueryAssertions would close the QueryRunner
        QueryAssertions queryAssertions = new QueryAssertions(queryRunner);

        for (int column = 0; column < testCases.size(); column++) {
            assertThat(queryAssertions.query(session, "SELECT 'found' FROM " + temporaryRelation.getName() + " WHERE " + getPredicate(column)))
                    .matches("VALUES 'found'");
        }
    }

    private String getPredicate(int column)
    {
        return format("%s IS NOT DISTINCT FROM %s", getColumnName(column), testCases.get(column).getExpectedLiteral());
    }

    private String getColumnName(int column)
    {
        return testCases.get(column).getColumnName().orElseGet(() -> "col_" + column);
    }

    private static class TestCase
            implements ColumnSetup
    {
        private final Optional<String> columnName;
        private final Optional<String> declaredType;
        private final String inputLiteral;
        private final Optional<Type> expectedType;
        private final String expectedLiteral;

        public TestCase(Optional<String> columnName, Optional<String> declaredType, String inputLiteral, Optional<Type> expectedType, String expectedLiteral)
        {
            this.columnName = requireNonNull(columnName, "columnName is null");
            this.declaredType = requireNonNull(declaredType, "declaredType is null");
            this.expectedType = requireNonNull(expectedType, "expectedType is null");
            this.inputLiteral = requireNonNull(inputLiteral, "inputLiteral is null");
            this.expectedLiteral = requireNonNull(expectedLiteral, "expectedLiteral is null");
        }

        @Override
        public Optional<String> getDeclaredType()
        {
            return declaredType;
        }

        @Override
        public String getInputLiteral()
        {
            return inputLiteral;
        }

        public Optional<Type> getExpectedType()
        {
            return expectedType;
        }

        public String getExpectedLiteral()
        {
            return expectedLiteral;
        }

        public Optional<String> getColumnName()
        {
            return columnName;
        }

        @Override
        public String toString()
        {
            return format(
                    "columnName=%s, declaredType=%s, inputLiteral=%s, expectedLiteral=%s",
                    columnName.orElse("<default>"),
                    declaredType.orElse("<inferred>"),
                    inputLiteral,
                    expectedLiteral);
        }
    }
}
