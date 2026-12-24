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
package io.trino.sql.planner.sanity;

import com.google.common.collect.ImmutableList;
import io.trino.execution.warnings.WarningCollector;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.SensitiveExpression;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;

import static com.google.common.base.Throwables.getStackTraceAsString;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPlanSanityChecker
{
    @Test
    public void testFailureOmitsPlanWithSensitiveExpression()
    {
        // The filter reads a column that its source does not produce
        Expression predicate = new Reference(BOOLEAN, "missing");
        assertThat(failure(predicate)).contains("Current plan:");
        assertThat(failure(new SensitiveExpression(predicate))).doesNotContain("Current plan:");
    }

    private static String failure(Expression predicate)
    {
        PlanNode plan = new FilterNode(new PlanNodeId("1"), new ValuesNode(new PlanNodeId("0"), ImmutableList.of()), predicate);
        StringBuilder stackTrace = new StringBuilder();
        assertThatThrownBy(() -> new PlanSanityChecker(true).validateIntermediatePlan(plan, TEST_SESSION, PLANNER_CONTEXT, WarningCollector.NOOP))
                .hasMessageContaining("dependencies")
                .satisfies(failure -> stackTrace.append(getStackTraceAsString(failure)));
        return stackTrace.toString();
    }
}
