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
package io.trino.metadata;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Key;
import io.trino.Session;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.cache.CacheStatsMBean;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.spi.Plugin;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.LanguageFunction;
import io.trino.spi.function.LanguageFunctionEngine;
import io.trino.spi.function.ScalarFunctionAdapter;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.function.SchemaFunctionName;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.Type;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.testing.MaterializedResult;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.testing.TestingMetadata;
import jakarta.annotation.Nullable;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.metadata.LanguageFunctionManager.createEngineFunctionId;
import static io.trino.metadata.LanguageFunctionManager.isTrinoSqlLanguageFunction;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.session.PropertyMetadata.stringProperty;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.util.Reflection.methodHandle;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public final class TestLanguageFunctionManager
{
    private enum FirstEnum
    {
        VALUE,
        OTHER,
    }

    private enum SecondEnum
    {
        VALUE
    }

    public record OpaquePropertyValue(long factor)
    {
        @Override
        public String toString()
        {
            // Intentionally omits factor to verify non-canonical property values never collide via toString()
            return "opaque";
        }
    }

    @Test
    void testCreateEngineFunctionIdDeterministicAndOrderIndependent()
    {
        Map<String, Object> propertiesOrder1 = ImmutableMap.of(
                "alpha", "one",
                "beta", 42,
                "list", List.of("x", "y"));

        Map<String, Object> propertiesOrder2 = ImmutableMap.of(
                "list", List.of("x", "y"),
                "beta", 42,
                "alpha", "one");

        LanguageFunctionDefinition firstDefinition = new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT, VARCHAR), "def f(x, y): return x", propertiesOrder1);
        LanguageFunctionDefinition secondDefinition = new LanguageFunctionDefinition("python", BIGINT, List.of(BIGINT, VARCHAR), "def f(x, y): return x", propertiesOrder2);

        Optional<FunctionId> firstId = createEngineFunctionId(firstDefinition);
        Optional<FunctionId> secondId = createEngineFunctionId(secondDefinition);

        assertThat(firstId).isPresent();
        assertThat(firstId).isEqualTo(secondId);
        assertThat(isTrinoSqlLanguageFunction(firstId.orElseThrow())).isTrue();
    }

    @Test
    void testCreateEngineFunctionIdCollisionResistance()
    {
        LanguageFunctionDefinition base = new LanguageFunctionDefinition(
                "PYTHON",
                BIGINT,
                List.of(BIGINT, VARCHAR),
                "def f(x, y): return x",
                ImmutableMap.of("handler", "f"));

        List<FunctionId> candidates = List.of(
                createEngineFunctionId(base).orElseThrow(),
                // Language
                createEngineFunctionId(new LanguageFunctionDefinition("OTHER", BIGINT, List.of(BIGINT, VARCHAR), "def f(x, y): return x", ImmutableMap.of("handler", "f"))).orElseThrow(),
                // Return type (primitive, parameterized, named row field)
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", INTEGER, List.of(BIGINT, VARCHAR), "def f(x, y): return x", ImmutableMap.of("handler", "f"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", createVarcharType(10), List.of(BIGINT, VARCHAR), "def f(x, y): return x", ImmutableMap.of("handler", "f"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", createVarcharType(20), List.of(BIGINT, VARCHAR), "def f(x, y): return x", ImmutableMap.of("handler", "f"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", rowType(field("a", BIGINT)), List.of(BIGINT, VARCHAR), "def f(x, y): return x", ImmutableMap.of("handler", "f"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", rowType(field("b", BIGINT)), List.of(BIGINT, VARCHAR), "def f(x, y): return x", ImmutableMap.of("handler", "f"))).orElseThrow(),
                // Argument types (type, order, count)
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(INTEGER, VARCHAR), "def f(x, y): return x", ImmutableMap.of("handler", "f"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(VARCHAR, BIGINT), "def f(x, y): return x", ImmutableMap.of("handler", "f"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "def f(x, y): return x", ImmutableMap.of("handler", "f"))).orElseThrow(),
                // Definition body (including unpaired surrogates)
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT, VARCHAR), "def f(x, y): return x + 1", ImmutableMap.of("handler", "f"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT, VARCHAR), "\uD800", ImmutableMap.of("handler", "f"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT, VARCHAR), "\uD801", ImmutableMap.of("handler", "f"))).orElseThrow(),
                // Property keys and count
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT, VARCHAR), "def f(x, y): return x", ImmutableMap.of("other", "f"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT, VARCHAR), "def f(x, y): return x", ImmutableMap.of())).orElseThrow(),
                // Length-prefix boundary where string value directly precedes next sorted property key
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("a", "bc", "d", "e"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("a", "b", "cd", "e"))).orElseThrow(),
                // Property values: String, Boolean, Integer, Long, Double, Enum, List (with null), and cross-type separation
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", "1"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", "2"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", true))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", false))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", "true"))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", 1))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", 2))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", 1L))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", 2L))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", 1.0d))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", 2.0d))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", 0.0d))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", -0.0d))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", FirstEnum.VALUE))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", FirstEnum.OTHER))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", SecondEnum.VALUE))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", List.of("a", "b")))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", List.of("a", "c")))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", Arrays.asList("a", null)))).orElseThrow(),
                createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", List.of("a", "null")))).orElseThrow());

        assertThat(candidates).doesNotHaveDuplicates();

        // Non-canonical NaN bit patterns hash identically to Double.NaN
        Optional<FunctionId> canonicalNanId = createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", Double.NaN)));
        Optional<FunctionId> nonCanonicalNanId = createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", Double.longBitsToDouble(0x7FF8000000000001L))));
        assertThat(canonicalNanId).isPresent().isEqualTo(nonCanonicalNanId);
    }

    @Test
    void testCreateEngineFunctionIdUnsupportedPropertyFallback()
    {
        OpaquePropertyValue opaqueValue = new OpaquePropertyValue(2);
        assertThat(createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", opaqueValue)))).isEmpty();
        assertThat(createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", List.of(opaqueValue))))).isEmpty();
        assertThat(createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", Set.of("a"))))).isEmpty();
        assertThat(createEngineFunctionId(new LanguageFunctionDefinition("PYTHON", BIGINT, List.of(BIGINT), "body", ImmutableMap.of("k", ImmutableMap.of("a", "b"))))).isEmpty();

        CountingEngine engine = new CountingEngine();
        InMemoryFunctionMetadata functionMetadata = new InMemoryFunctionMetadata();

        try (StandaloneQueryRunner runner = createRunner(engine, functionMetadata)) {
            MaterializedResult firstResult = runner.execute(
                    """
                    WITH FUNCTION opaque_scale(x bigint)
                    RETURNS bigint
                    LANGUAGE COUNTING
                    WITH (handler = 'mul', opaque_factor = '2')
                    AS $$
                    body
                    $$
                    SELECT opaque_scale(k) FROM data.test.nums
                    """);
            assertThat(firstResult.getOnlyColumn()).containsExactlyInAnyOrder(2L, 4L, 6L);

            MaterializedResult secondResult = runner.execute(
                    """
                    WITH FUNCTION opaque_scale(x bigint)
                    RETURNS bigint
                    LANGUAGE COUNTING
                    WITH (handler = 'mul', opaque_factor = '5')
                    AS $$
                    body
                    $$
                    SELECT opaque_scale(k) FROM data.test.nums
                    """);
            assertThat(secondResult.getOnlyColumn()).containsExactlyInAnyOrder(5L, 10L, 15L);
            assertThat(engine.specializeCalls()).isEqualTo(2);
        }
    }

    @Test
    void testCrossQuerySpecializationAndCompilationCacheHits()
    {
        CountingEngine engine = new CountingEngine();
        InMemoryFunctionMetadata functionMetadata = new InMemoryFunctionMetadata();

        try (StandaloneQueryRunner runner = createRunner(engine, functionMetadata)) {
            PageFunctionCompiler pageCompiler = runner.getCoordinator().getInstance(Key.get(PageFunctionCompiler.class));
            CacheStatsMBean projectionCache = pageCompiler.getProjectionCache();

            String inlineFunction1 =
                    """
                    WITH FUNCTION scale(x bigint)
                    RETURNS bigint
                    LANGUAGE COUNTING
                    WITH (handler = 'mul', factor = '2')
                    AS $$
                    body
                    $$
                    """;
            // Same function with reversed property order and lowercase delimited language
            String inlineFunction2 =
                    """
                    WITH FUNCTION scale(x bigint)
                    RETURNS bigint
                    LANGUAGE "counting"
                    WITH (factor = '2', handler = 'mul')
                    AS $$
                    body
                    $$
                    """;

            // Cold inline query compiles projection and specializes function
            long loadsBeforeInline = projectionCache.getLoadCount();
            assertThat(runner.execute(inlineFunction1 + "SELECT scale(k) FROM data.test.nums").getOnlyColumn())
                    .containsExactlyInAnyOrder(2L, 4L, 6L);
            long loadsAfterFirstInline = projectionCache.getLoadCount();
            assertThat(loadsAfterFirstInline).isGreaterThan(loadsBeforeInline);

            // Warm repeat queries (identical and canonically equivalent) hit compiled projection cache
            for (String functionDeclaration : List.of(inlineFunction1, inlineFunction2)) {
                long requestsBefore = projectionCache.getRequestCount();
                assertThat(runner.execute(functionDeclaration + "SELECT scale(k) FROM data.test.nums").getOnlyColumn())
                        .containsExactlyInAnyOrder(2L, 4L, 6L);
                assertThat(projectionCache.getLoadCount()).isEqualTo(loadsAfterFirstInline);
                assertThat(projectionCache.getRequestCount()).isGreaterThan(requestsBefore);
            }

            // Different projection over the same function misses projection cache but hits FunctionManager cache
            assertThat(runner.execute(inlineFunction1 + "SELECT scale(k) + k FROM data.test.nums").getOnlyColumn())
                    .containsExactlyInAnyOrder(3L, 6L, 9L);
            assertThat(projectionCache.getLoadCount()).isGreaterThan(loadsAfterFirstInline);
            assertThat(engine.specializeCalls()).isEqualTo(1);

            // Stored function: warm query hits projection cache, new projection hits FunctionManager cache
            engine.resetCounts();
            runner.execute(
                    """
                    CREATE FUNCTION store.test.stored_scale(x bigint)
                    RETURNS bigint
                    LANGUAGE COUNTING
                    WITH (handler = 'mul', factor = '3')
                    AS $$
                    stored_body
                    $$
                    """);

            long loadsBeforeStored = projectionCache.getLoadCount();
            assertThat(runner.execute("SELECT store.test.stored_scale(k) FROM data.test.nums").getOnlyColumn())
                    .containsExactlyInAnyOrder(3L, 6L, 9L);
            long loadsAfterFirstStored = projectionCache.getLoadCount();
            assertThat(loadsAfterFirstStored).isGreaterThan(loadsBeforeStored);

            long requestsBeforeStoredWarm = projectionCache.getRequestCount();
            assertThat(runner.execute("SELECT store.test.stored_scale(k) FROM data.test.nums").getOnlyColumn())
                    .containsExactlyInAnyOrder(3L, 6L, 9L);
            assertThat(projectionCache.getLoadCount()).isEqualTo(loadsAfterFirstStored);
            assertThat(projectionCache.getRequestCount()).isGreaterThan(requestsBeforeStoredWarm);

            assertThat(runner.execute("SELECT store.test.stored_scale(k) + k FROM data.test.nums").getOnlyColumn())
                    .containsExactlyInAnyOrder(4L, 8L, 12L);
            assertThat(projectionCache.getLoadCount()).isGreaterThan(loadsAfterFirstStored);
            assertThat(engine.specializeCalls()).isEqualTo(1);

            // CREATE OR REPLACE changing only a property produces a new content hash (no stale cache hit)
            runner.execute(
                    """
                    CREATE OR REPLACE FUNCTION store.test.stored_scale(x bigint)
                    RETURNS bigint
                    LANGUAGE COUNTING
                    WITH (handler = 'mul', factor = '5')
                    AS $$
                    stored_body
                    $$
                    """);

            assertThat(runner.execute("SELECT store.test.stored_scale(k) FROM data.test.nums").getOnlyColumn())
                    .containsExactlyInAnyOrder(5L, 10L, 15L);
            assertThat(engine.specializeCalls()).isEqualTo(2);
        }
    }

    @Test
    void testSameQueryEngineFunctionsPreserveNullHandling()
    {
        CountingEngine engine = new CountingEngine();
        InMemoryFunctionMetadata functionMetadata = new InMemoryFunctionMetadata();

        try (StandaloneQueryRunner runner = createRunner(engine, functionMetadata)) {
            MaterializedResult result = runner.execute(
                    """
                    WITH
                        FUNCTION strict_scale(x bigint)
                        RETURNS bigint
                        LANGUAGE COUNTING
                        DETERMINISTIC
                        RETURNS NULL ON NULL INPUT
                        WITH (handler = 'mul', factor = '2')
                        AS $$
                        shared_body
                        $$,
                        FUNCTION nullable_scale(x bigint)
                        RETURNS bigint
                        LANGUAGE COUNTING
                        NOT DETERMINISTIC
                        CALLED ON NULL INPUT
                        WITH (handler = 'mul', factor = '2')
                        AS $$
                        shared_body
                        $$
                    SELECT strict_scale(v), nullable_scale(v)
                    FROM (VALUES (BIGINT '3'), (CAST(NULL AS bigint))) AS t(v)
                    """);

            assertEqualsIgnoreOrder(
                    result,
                    resultBuilder(BIGINT, BIGINT)
                            .row(6L, 6L)
                            .row(null, -1L)
                            .build());
        }
    }

    @Test
    void testSqlWrapperReflectsEngineCalleeNullHandlingChange()
    {
        CountingEngine engine = new CountingEngine();
        InMemoryFunctionMetadata functionMetadata = new InMemoryFunctionMetadata();

        try (StandaloneQueryRunner runner = createRunner(engine, functionMetadata)) {
            // RETURNS NULL ON NULL INPUT -> CALLED ON NULL INPUT
            assertThat(runner.execute(
                    """
                    WITH
                        FUNCTION callee_a(x bigint)
                        RETURNS bigint
                        LANGUAGE COUNTING
                        RETURNS NULL ON NULL INPUT
                        WITH (handler = 'mul', factor = '2')
                        AS $$
                        wrapped_body
                        $$,
                        FUNCTION wrapper_a(x bigint)
                        RETURNS bigint
                        CALLED ON NULL INPUT
                        RETURN callee_a(x)
                    SELECT wrapper_a(v)
                    FROM (VALUES (BIGINT '3'), (CAST(NULL AS bigint))) AS t(v)
                    """).getOnlyColumn())
                    .containsExactlyInAnyOrder(6L, null);

            assertThat(runner.execute(
                    """
                    WITH
                        FUNCTION callee_a(x bigint)
                        RETURNS bigint
                        LANGUAGE COUNTING
                        CALLED ON NULL INPUT
                        WITH (handler = 'mul', factor = '2')
                        AS $$
                        wrapped_body
                        $$,
                        FUNCTION wrapper_a(x bigint)
                        RETURNS bigint
                        CALLED ON NULL INPUT
                        RETURN callee_a(x)
                    SELECT wrapper_a(v)
                    FROM (VALUES (BIGINT '3'), (CAST(NULL AS bigint))) AS t(v)
                    """).getOnlyColumn())
                    .containsExactlyInAnyOrder(6L, -1L);

            // CALLED ON NULL INPUT -> RETURNS NULL ON NULL INPUT
            assertThat(runner.execute(
                    """
                    WITH
                        FUNCTION callee_b(x bigint)
                        RETURNS bigint
                        LANGUAGE COUNTING
                        CALLED ON NULL INPUT
                        WITH (handler = 'mul', factor = '2')
                        AS $$
                        wrapped_body
                        $$,
                        FUNCTION wrapper_b(x bigint)
                        RETURNS bigint
                        CALLED ON NULL INPUT
                        RETURN callee_b(x)
                    SELECT wrapper_b(v)
                    FROM (VALUES (BIGINT '3'), (CAST(NULL AS bigint))) AS t(v)
                    """).getOnlyColumn())
                    .containsExactlyInAnyOrder(6L, -1L);

            assertThat(runner.execute(
                    """
                    WITH
                        FUNCTION callee_b(x bigint)
                        RETURNS bigint
                        LANGUAGE COUNTING
                        RETURNS NULL ON NULL INPUT
                        WITH (handler = 'mul', factor = '2')
                        AS $$
                        wrapped_body
                        $$,
                        FUNCTION wrapper_b(x bigint)
                        RETURNS bigint
                        CALLED ON NULL INPUT
                        RETURN callee_b(x)
                    SELECT wrapper_b(v)
                    FROM (VALUES (BIGINT '3'), (CAST(NULL AS bigint))) AS t(v)
                    """).getOnlyColumn())
                    .containsExactlyInAnyOrder(6L, null);
        }
    }

    private static StandaloneQueryRunner createRunner(CountingEngine engine, InMemoryFunctionMetadata functionMetadata)
    {
        Session session = testSessionBuilder().setCatalog("data").setSchema("test").build();
        StandaloneQueryRunner runner = new StandaloneQueryRunner(session);
        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withListSchemaNames(_ -> ImmutableList.of("test"))
                .withListTables((_, _) -> ImmutableList.of("nums"))
                .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("k", BIGINT)))
                .withData((_, _) -> ImmutableList.of(
                        ImmutableList.of(1L),
                        ImmutableList.of(2L),
                        ImmutableList.of(3L)))
                .build()));
        runner.createCatalog("data", "mock", Map.of());

        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withName("funcstore")
                .withMetadataWrapper(_ -> functionMetadata)
                .build()));
        runner.createCatalog("store", "funcstore", Map.of());
        runner.installPlugin(new CountingEnginePlugin(engine));
        return runner;
    }

    private record CountingEnginePlugin(LanguageFunctionEngine engine)
            implements Plugin
    {
        private CountingEnginePlugin
        {
            requireNonNull(engine, "engine is null");
        }

        @Override
        public Iterable<LanguageFunctionEngine> getLanguageFunctionEngines()
        {
            return List.of(engine);
        }
    }

    public static final class CountingEngine
            implements LanguageFunctionEngine
    {
        private static final MethodHandle MULTIPLY = methodHandle(CountingEngine.class, "multiply", long.class, Long.class);

        private final AtomicInteger specializeCalls = new AtomicInteger();

        public int specializeCalls()
        {
            return specializeCalls.get();
        }

        public void resetCounts()
        {
            specializeCalls.set(0);
        }

        @Override
        public String getLanguage()
        {
            return "COUNTING";
        }

        @Override
        public List<PropertyMetadata<?>> getFunctionProperties()
        {
            return List.of(
                    stringProperty("handler", "Handler name", "", false),
                    stringProperty("factor", "Multiplication factor", "1", false),
                    new PropertyMetadata<>(
                            "opaque_factor",
                            "Opaque non-canonical factor",
                            VARCHAR,
                            OpaquePropertyValue.class,
                            null,
                            false,
                            value -> new OpaquePropertyValue(Long.parseLong((String) value)),
                            value -> Long.toString(value.factor())));
        }

        @Override
        public void validateScalarFunction(Type returnType, List<Type> argumentTypes, String definition, Map<String, Object> properties) {}

        @Override
        public ScalarFunctionImplementation getScalarFunctionImplementation(
                Type returnType,
                List<Type> argumentTypes,
                String definition,
                Map<String, Object> properties,
                InvocationConvention invocationConvention)
        {
            specializeCalls.incrementAndGet();
            OpaquePropertyValue opaqueFactor = (OpaquePropertyValue) properties.get("opaque_factor");
            long factor = opaqueFactor != null ? opaqueFactor.factor() : Long.parseLong((String) properties.get("factor"));
            MethodHandle target = MethodHandles.insertArguments(MULTIPLY, 0, factor);
            MethodHandle adapted = ScalarFunctionAdapter.adapt(
                    target,
                    returnType,
                    argumentTypes,
                    simpleConvention(NULLABLE_RETURN, BOXED_NULLABLE),
                    invocationConvention);
            return ScalarFunctionImplementation.builder()
                    .methodHandle(adapted)
                    .build();
        }

        @UsedByGeneratedCode
        public static Long multiply(long factor, @Nullable Long x)
        {
            if (x == null) {
                return -1L;
            }
            return factor * x;
        }
    }

    private static final class InMemoryFunctionMetadata
            extends TestingMetadata
    {
        private final Map<SchemaFunctionName, Map<String, LanguageFunction>> functions = new ConcurrentHashMap<>();

        @Override
        public List<String> listSchemaNames(ConnectorSession session)
        {
            return List.of("test");
        }

        @Override
        public Collection<LanguageFunction> getLanguageFunctions(ConnectorSession session, SchemaFunctionName name)
        {
            Map<String, LanguageFunction> overloads = functions.get(name);
            return overloads == null ? List.of() : List.copyOf(overloads.values());
        }

        @Override
        public void createLanguageFunction(ConnectorSession session, SchemaFunctionName name, LanguageFunction function, boolean replace)
        {
            functions.computeIfAbsent(name, _ -> new ConcurrentHashMap<>())
                    .put(function.signatureToken(), function);
        }
    }
}
