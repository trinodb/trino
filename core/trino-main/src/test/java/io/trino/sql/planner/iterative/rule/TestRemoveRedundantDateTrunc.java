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
import com.google.common.collect.ImmutableSet;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.plan.Assignments;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.TimeType.createTimeType;
import static io.trino.spi.type.TimeWithTimeZoneType.createTimeWithTimeZoneType;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;

public class TestRemoveRedundantDateTrunc
        extends BaseRuleTest
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();

    @Test
    public void testDate()
    {
        assertRemoved("day", DATE);
        assertRemoved("DAY", DATE);
        assertKept("month", DATE);
        assertKept("invalidfield", DATE);
    }

    @Test
    public void testTimestamp()
    {
        assertRemoved("millisecond", createTimestampType(0));
        assertRemoved("millisecond", createTimestampType(3));
        assertKept("millisecond", createTimestampType(4));
        assertKept("millisecond", createTimestampType(12));
        assertRemoved("second", createTimestampType(0));
        assertRemoved("Second", createTimestampType(0));
        assertKept("second", createTimestampType(1));
        assertKept("minute", createTimestampType(0));
        assertKept("day", createTimestampType(0));

        for (int precision = 0; precision <= 12; precision++) {
            assertKept("invalidfield", createTimestampType(precision));
        }
    }

    @Test
    public void testTimestampWithTimeZone()
    {
        assertRemoved("millisecond", createTimestampWithTimeZoneType(3));
        assertKept("millisecond", createTimestampWithTimeZoneType(6));
        assertRemoved("second", createTimestampWithTimeZoneType(0));
        assertKept("second", createTimestampWithTimeZoneType(3));
        assertKept("minute", createTimestampWithTimeZoneType(0));

        for (int precision = 0; precision <= 12; precision++) {
            assertKept("invalidfield", createTimestampWithTimeZoneType(precision));
        }
    }

    @Test
    public void testTime()
    {
        assertRemoved("millisecond", createTimeType(3));
        assertKept("millisecond", createTimeType(9));
        assertRemoved("second", createTimeType(0));
        assertKept("second", createTimeType(3));
        assertKept("minute", createTimeType(0));

        for (int precision = 0; precision <= 12; precision++) {
            assertKept("invalidfield", createTimeType(precision));
        }
    }

    @Test
    public void testTimeWithTimeZone()
    {
        assertRemoved("millisecond", createTimeWithTimeZoneType(3));
        assertKept("millisecond", createTimeWithTimeZoneType(12));
        assertRemoved("second", createTimeWithTimeZoneType(0));
        assertKept("second", createTimeWithTimeZoneType(3));
        assertKept("hour", createTimeWithTimeZoneType(0));

        for (int precision = 0; precision <= 12; precision++) {
            assertKept("invalidfield", createTimeWithTimeZoneType(precision));
        }
    }

    @Test
    public void testPartiallyEvaluatedDateTrunc()
    {
        Reference dateInput = new Reference(DATE, "input");
        Call partialDay = partiallyEvaluatedDateTrunc("day", dateInput);
        tester().assertThat(new RemoveRedundantDateTrunc().projectExpressionRewrite())
                .on(p -> p.project(
                        Assignments.of(p.symbol("output", DATE), partialDay),
                        p.values(p.symbol("input", DATE))))
                .matches(project(
                        Map.of("output", PlanMatchPattern.expression(dateInput)),
                        values("input")));

        Call partialMonth = partiallyEvaluatedDateTrunc("month", dateInput);
        tester().assertThat(new RemoveRedundantDateTrunc().projectExpressionRewrite())
                .on(p -> p.project(
                        Assignments.of(p.symbol("output", DATE), partialMonth),
                        p.values(p.symbol("input", DATE))))
                .doesNotFire();
    }

    private void assertRemoved(String unit, Type type)
    {
        Reference input = new Reference(type, "input");
        Expression dateTrunc = dateTrunc(unit, input);
        tester().assertThat(new RemoveRedundantDateTrunc().projectExpressionRewrite())
                .on(p -> p.project(
                        Assignments.of(p.symbol("output", type), dateTrunc),
                        p.values(p.symbol("input", type))))
                .matches(project(
                        Map.of("output", PlanMatchPattern.expression(input)),
                        values("input")));
    }

    private void assertKept(String unit, Type type)
    {
        Expression dateTrunc = dateTrunc(unit, new Reference(type, "input"));
        tester().assertThat(new RemoveRedundantDateTrunc().projectExpressionRewrite())
                .on(p -> p.project(
                        Assignments.of(p.symbol("output", type), dateTrunc),
                        p.values(p.symbol("input", type))))
                .doesNotFire();
    }

    private static Call dateTrunc(String unit, Reference input)
    {
        ResolvedFunction dateTrunc = FUNCTIONS.resolveFunction("date_trunc", fromTypes(VARCHAR, input.type()));
        return new Call(dateTrunc, ImmutableList.of(new Constant(VARCHAR, utf8Slice(unit)), input));
    }

    private static Call partiallyEvaluatedDateTrunc(String unit, Reference input)
    {
        ResolvedFunction dateTrunc = FUNCTIONS.resolveFunction("date_trunc", fromTypes(VARCHAR, input.type()))
                .withPartialEvaluation(Map.of(0, new io.trino.spi.expression.Constant(utf8Slice(unit), VARCHAR)), ImmutableSet.of(), false);
        return new Call(dateTrunc, ImmutableList.of(input));
    }
}
