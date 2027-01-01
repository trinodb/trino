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
package io.trino.sql.ir.optimizer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.rule.RemoveRedundantAtTimeZone;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static org.assertj.core.api.Assertions.assertThat;

final class TestRemoveRedundantAtTimeZone
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution(createTestTransactionManager(), PLANNER_CONTEXT);
    private static final Session SESSION = testSession();
    private static final String SESSION_ZONE = SESSION.getTimeZoneKey().getId();

    @Test
    void testCastFromTimestampAtSessionZone()
    {
        for (int precision : new int[] {0, 3, 6, 9, 12}) {
            Expression cast = new Cast(new Reference(createTimestampType(precision), "x"), createTimestampWithTimeZoneType(precision));
            assertThat(optimize(atTimeZone(cast, SESSION_ZONE)))
                    .describedAs("precision %s", precision)
                    .isEqualTo(Optional.of(cast));
        }
    }

    @Test
    void testCastFromTimestampAtOtherZone()
    {
        Expression cast = new Cast(new Reference(createTimestampType(3), "x"), createTimestampWithTimeZoneType(3));
        assertThat(optimize(atTimeZone(cast, "Asia/Tokyo")))
                .isEmpty();
    }

    @Test
    void testStackedAtTimeZone()
    {
        Expression inner = atTimeZone(new Reference(createTimestampWithTimeZoneType(6), "x"), "Asia/Tokyo");
        assertThat(optimize(atTimeZone(inner, "Asia/Tokyo")))
                .isEqualTo(Optional.of(inner));
        assertThat(optimize(atTimeZone(inner, "Europe/Warsaw")))
                .isEmpty();
        assertThat(optimize(atTimeZone(inner, "+09:00")))
                .isEmpty();
    }

    @Test
    void testUnknownValueZone()
    {
        assertThat(optimize(atTimeZone(new Reference(createTimestampWithTimeZoneType(3), "x"), SESSION_ZONE)))
                .isEmpty();
    }

    @Test
    void testNonConstantZone()
    {
        Expression cast = new Cast(new Reference(createTimestampType(3), "x"), createTimestampWithTimeZoneType(3));
        Expression call = new Call(
                FUNCTIONS.resolveFunction("at_timezone", fromTypes(cast.type(), VARCHAR)),
                ImmutableList.of(cast, new Reference(VARCHAR, "zone")));
        assertThat(optimize(call))
                .isEmpty();
    }

    @Test
    void testInvalidZone()
    {
        Expression inner = atTimeZone(new Reference(createTimestampWithTimeZoneType(3), "x"), "Asia/Tokyo");
        assertThat(optimize(atTimeZone(inner, "No/Such_Zone")))
                .isEmpty();
        assertThat(optimize(atTimeZone(inner, "")))
                .isEmpty();

        Expression nullZone = new Call(
                FUNCTIONS.resolveFunction("at_timezone", fromTypes(inner.type(), VARCHAR)),
                ImmutableList.of(inner, new Constant(VARCHAR, null)));
        assertThat(optimize(nullZone))
                .isEmpty();
    }

    @Test
    void testOtherFunction()
    {
        Expression inner = atTimeZone(new Reference(createTimestampWithTimeZoneType(3), "x"), "Asia/Tokyo");
        Expression call = new Call(
                FUNCTIONS.resolveFunction("date_trunc", fromTypes(VARCHAR, inner.type())),
                ImmutableList.of(new Constant(VARCHAR, utf8Slice("day")), inner));
        assertThat(optimize(call))
                .isEmpty();
    }

    private static Call atTimeZone(Expression value, String zone)
    {
        return new Call(
                FUNCTIONS.resolveFunction("at_timezone", fromTypes(value.type(), VARCHAR)),
                ImmutableList.of(value, new Constant(VARCHAR, utf8Slice(zone))));
    }

    private static Optional<Expression> optimize(Expression expression)
    {
        return new RemoveRedundantAtTimeZone().apply(expression, SESSION, emptySymbolAllocator(), ImmutableMap.of());
    }
}
