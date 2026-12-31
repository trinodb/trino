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
package io.trino.sql.routine;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.hash.HashCode;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import io.trino.connector.system.GlobalSystemConnector;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionKind;
import io.trino.spi.function.FunctionNullability;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Reference;
import io.trino.sql.query.QueryAssertions;
import io.trino.sql.routine.ir.IrBlock;
import io.trino.sql.routine.ir.IrReturn;
import io.trino.sql.routine.ir.IrRoutine;
import io.trino.sql.routine.ir.IrVariable;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.function.FunctionKind.AGGREGATE;
import static io.trino.spi.function.FunctionKind.SCALAR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSqlRoutineHash
{
    @Test
    void testResolvedFunctionMetadataAffectsHash()
    {
        List<HashCode> hashes = List.of(
                hashRoutineCalling(resolvedFunction(SCALAR, true, false, new FunctionNullability(true, List.of(false)))),
                hashRoutineCalling(resolvedFunction(AGGREGATE, true, false, new FunctionNullability(true, List.of(false)))),
                hashRoutineCalling(resolvedFunction(SCALAR, false, false, new FunctionNullability(true, List.of(false)))),
                hashRoutineCalling(resolvedFunction(SCALAR, true, true, new FunctionNullability(true, List.of(false)))),
                hashRoutineCalling(resolvedFunction(SCALAR, true, false, new FunctionNullability(false, List.of(false)))),
                hashRoutineCalling(resolvedFunction(SCALAR, true, false, new FunctionNullability(true, List.of(true)))));

        assertThat(hashes).doesNotHaveDuplicates();
    }

    @Test
    void testSqlWrapperReflectsCalleeNullHandlingChange()
    {
        try (QueryAssertions assertions = new QueryAssertions()) {
            // RETURNS NULL ON NULL INPUT -> CALLED ON NULL INPUT
            assertThat(assertions.query(
                    """
                    WITH
                        FUNCTION callee_a(x bigint) RETURNS bigint RETURNS NULL ON NULL INPUT RETURN COALESCE(x, -1),
                        FUNCTION wrapper_a(x bigint) RETURNS bigint CALLED ON NULL INPUT RETURN callee_a(x)
                    SELECT wrapper_a(v)
                    FROM (VALUES (BIGINT '3'), (CAST(NULL AS bigint))) AS t(v)
                    """))
                    .matches("VALUES (BIGINT '3'), (CAST(NULL AS bigint))");

            assertThat(assertions.query(
                    """
                    WITH
                        FUNCTION callee_a(x bigint) RETURNS bigint CALLED ON NULL INPUT RETURN COALESCE(x, -1),
                        FUNCTION wrapper_a(x bigint) RETURNS bigint CALLED ON NULL INPUT RETURN callee_a(x)
                    SELECT wrapper_a(v)
                    FROM (VALUES (BIGINT '3'), (CAST(NULL AS bigint))) AS t(v)
                    """))
                    .matches("VALUES (BIGINT '3'), (BIGINT '-1')");

            // CALLED ON NULL INPUT -> RETURNS NULL ON NULL INPUT
            assertThat(assertions.query(
                    """
                    WITH
                        FUNCTION callee_b(x bigint) RETURNS bigint CALLED ON NULL INPUT RETURN COALESCE(x, -1),
                        FUNCTION wrapper_b(x bigint) RETURNS bigint CALLED ON NULL INPUT RETURN callee_b(x)
                    SELECT wrapper_b(v)
                    FROM (VALUES (BIGINT '3'), (CAST(NULL AS bigint))) AS t(v)
                    """))
                    .matches("VALUES (BIGINT '3'), (BIGINT '-1')");

            assertThat(assertions.query(
                    """
                    WITH
                        FUNCTION callee_b(x bigint) RETURNS bigint RETURNS NULL ON NULL INPUT RETURN COALESCE(x, -1),
                        FUNCTION wrapper_b(x bigint) RETURNS bigint CALLED ON NULL INPUT RETURN callee_b(x)
                    SELECT wrapper_b(v)
                    FROM (VALUES (BIGINT '3'), (CAST(NULL AS bigint))) AS t(v)
                    """))
                    .matches("VALUES (BIGINT '3'), (CAST(NULL AS bigint))");
        }
    }

    private static HashCode hashRoutineCalling(ResolvedFunction callee)
    {
        IrRoutine routine = new IrRoutine(
                BIGINT,
                List.of(new IrVariable(0, BIGINT, constantNull(BIGINT))),
                new IrBlock(
                        List.of(),
                        List.of(new IrReturn(new Call(callee, List.of(new Reference(BIGINT, "x")))))));
        Hasher hasher = Hashing.sha256().newHasher();
        SqlRoutineHash.hash(routine, hasher, TESTING_BLOCK_ENCODING_SERDE);
        return hasher.hash();
    }

    private static ResolvedFunction resolvedFunction(FunctionKind kind, boolean deterministic, boolean neverFails, FunctionNullability nullability)
    {
        return new ResolvedFunction(
                new BoundSignature(new CatalogSchemaFunctionName("system", "$query", "callee"), BIGINT, List.of(BIGINT)),
                GlobalSystemConnector.CATALOG_HANDLE,
                new FunctionId("$trino_sql_callee"),
                kind,
                deterministic,
                neverFails,
                nullability,
                ImmutableMap.of(),
                ImmutableSet.of());
    }
}
