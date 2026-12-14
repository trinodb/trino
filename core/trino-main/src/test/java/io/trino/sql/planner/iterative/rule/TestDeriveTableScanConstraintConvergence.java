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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SystemSessionProperties.ITERATIVE_OPTIMIZER_TIMEOUT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.testing.TestingSession.testSessionBuilder;

public class TestDeriveTableScanConstraintConvergence
        extends BasePlanTest
{
    private static final String CATALOG = "test";
    private static final String SCHEMA = "default";

    @Override
    protected PlanTester createPlanTester()
    {
        PlanTester planTester = PlanTester.create(testSessionBuilder()
                .setCatalog(CATALOG)
                .setSchema(SCHEMA)
                .build());
        planTester.createCatalog(CATALOG, createConnectorFactory(), ImmutableMap.of());
        return planTester;
    }

    @Test
    public void testDerivedAndResidualConstraintsReachScan()
    {
        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(ITERATIVE_OPTIMIZER_TIMEOUT, "5s")
                .build();

        TupleDomain<ColumnHandle> expectedConstraint = TupleDomain.withColumnDomains(ImmutableMap.of(
                new MockConnectorColumnHandle("a", INTEGER), Domain.create(ValueSet.ofRanges(Range.equal(INTEGER, 2L), Range.range(INTEGER, 4L, true, 7L, true)), false),
                new MockConnectorColumnHandle("b", INTEGER), Domain.create(ValueSet.ofRanges(Range.greaterThan(INTEGER, 0L)), false)));
        assertPlan(
                "SELECT a FROM (SELECT a, CAST(a AS bigint) AS e FROM t WHERE b > 0) WHERE e = 2 OR e BETWEEN 4 AND 7",
                session,
                anyTree(tableScan(
                        table -> ((MockConnectorTableHandle) table).getConstraint().equals(expectedConstraint),
                        TupleDomain.all(),
                        ImmutableMap.of())));
    }

    private static MockConnectorFactory createConnectorFactory()
    {
        return MockConnectorFactory.builder()
                .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("a", INTEGER), new ColumnMetadata("b", INTEGER)))
                // like Iceberg and Hive for data columns, keep the constraints applied earlier and enforce none of them
                .withApplyFilter((_, table, constraint) -> {
                    MockConnectorTableHandle handle = (MockConnectorTableHandle) table;
                    TupleDomain<ColumnHandle> newConstraint = handle.getConstraint().intersect(constraint.getSummary());
                    if (newConstraint.equals(handle.getConstraint())) {
                        return Optional.empty();
                    }
                    return Optional.of(new ConstraintApplicationResult<>(
                            new MockConnectorTableHandle(handle.getTableName(), newConstraint, Optional.empty()),
                            constraint.getSummary(),
                            constraint.getExpression(),
                            false));
                })
                .withName(CATALOG)
                .build();
    }
}
