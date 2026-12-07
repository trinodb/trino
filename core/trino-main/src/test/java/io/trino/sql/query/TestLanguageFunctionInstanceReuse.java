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
package io.trino.sql.query;

import io.trino.annotation.UsedByGeneratedCode;
import io.trino.spi.Plugin;
import io.trino.spi.TrinoException;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.LanguageFunctionEngine;
import io.trino.spi.function.ScalarFunctionAdapter;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.Closeable;
import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.util.Reflection.methodHandle;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
public class TestLanguageFunctionInstanceReuse
{
    private static final String TWICE_FUNCTION =
            """
            WITH FUNCTION twice(x bigint)
            RETURNS bigint
            LANGUAGE COUNTING
            AS $$
            $$
            """;

    private final CountingLanguageFunctionEngine engine = new CountingLanguageFunctionEngine();
    private final QueryAssertions assertions;

    public TestLanguageFunctionInstanceReuse()
    {
        assertions = new QueryAssertions(testSessionBuilder().build());
        assertions.addPlugin(new CountingLanguageEnginePlugin(engine));
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @BeforeEach
    public void reset()
    {
        engine.reset();
    }

    @Test
    public void testConstantFoldingReusesInstanceWithinQuery()
    {
        assertThat(assertions.query(TWICE_FUNCTION + "SELECT twice(BIGINT '1'), twice(BIGINT '2'), twice(BIGINT '3')"))
                .matches("VALUES (BIGINT '2', BIGINT '4', BIGINT '6')");

        assertThat(engine.createdInstances()).isEqualTo(1);
        assertThat(engine.closedInstances()).isEqualTo(1);
    }

    @Test
    public void testNullArgumentDoesNotCreateInstance()
    {
        assertThat(assertions.query(
                """
                WITH FUNCTION twice(x bigint)
                RETURNS bigint
                LANGUAGE COUNTING
                RETURNS NULL ON NULL INPUT
                AS $$
                $$
                SELECT twice(CAST(NULL AS bigint))
                """))
                .matches("VALUES CAST(NULL AS bigint)");

        assertThat(engine.createdInstances()).isEqualTo(0);
        assertThat(engine.closedInstances()).isEqualTo(0);
    }

    @Test
    public void testUserErrorReusesInstance()
    {
        // optimizer retries folding a constant call that fails with a user error;
        // the same instance is reused across retries and subsequent calls, then closed
        assertions.execute("EXPLAIN " + TWICE_FUNCTION + "SELECT twice(BIGINT '-1'), twice(BIGINT '2')");

        assertThat(engine.createdInstances()).isEqualTo(1);
        assertThat(engine.closedInstances()).isEqualTo(1);
    }

    @Test
    public void testNonUserErrorClosesInstance()
    {
        // non-user errors discard and close the instance instead of returning it to the pool
        assertions.execute("EXPLAIN " + TWICE_FUNCTION + "SELECT twice(BIGINT '0')");

        assertThat(engine.createdInstances()).isGreaterThan(1);
        assertThat(engine.closedInstances()).isEqualTo(engine.createdInstances());
    }

    @Test
    public void testCloseFailureDoesNotFailQuery()
    {
        engine.setFailOnClose(true);

        assertThat(assertions.query(TWICE_FUNCTION + "SELECT twice(BIGINT '1'), twice(BIGINT '2'), twice(BIGINT '3')"))
                .matches("VALUES (BIGINT '2', BIGINT '4', BIGINT '6')");

        assertThat(engine.createdInstances()).isEqualTo(1);
        assertThat(engine.closedInstances()).isEqualTo(1);
    }

    @Test
    public void testIdleInstanceReleasedAfterPlanning()
    {
        // closed_instances() is non-deterministic so it runs during execution, after planning
        // finishes and before query cleanup; it observes that the idle instance was already closed
        assertThat(assertions.query(
                """
                WITH
                    FUNCTION twice(x bigint)
                    RETURNS bigint
                    LANGUAGE COUNTING
                    AS $$
                    $$,
                    FUNCTION closed_instances()
                    RETURNS bigint
                    LANGUAGE COUNTING
                    NOT DETERMINISTIC
                    AS $$
                    $$
                SELECT twice(BIGINT '1'), twice(BIGINT '2'), closed_instances()
                """))
                .matches("VALUES (BIGINT '2', BIGINT '4', BIGINT '1')");

        assertThat(engine.createdInstances()).isEqualTo(1);
        assertThat(engine.closedInstances()).isEqualTo(1);
    }

    private record CountingLanguageEnginePlugin(LanguageFunctionEngine engine)
            implements Plugin
    {
        private CountingLanguageEnginePlugin
        {
            requireNonNull(engine, "engine is null");
        }

        @Override
        public Iterable<LanguageFunctionEngine> getLanguageFunctionEngines()
        {
            return List.of(engine);
        }
    }

    public static class CountingLanguageFunctionEngine
            implements LanguageFunctionEngine
    {
        private static final MethodHandle TWICE = methodHandle(CountingInstance.class, "twice", long.class);
        private static final MethodHandle CREATE_INSTANCE = methodHandle(CountingLanguageFunctionEngine.class, "createInstance");
        private static final MethodHandle CLOSED_INSTANCES = methodHandle(CountingLanguageFunctionEngine.class, "closedInstancesAsLong");

        private final AtomicInteger createdInstances = new AtomicInteger();
        private final AtomicInteger closedInstances = new AtomicInteger();
        private volatile boolean failOnClose;

        public int createdInstances()
        {
            return createdInstances.get();
        }

        public int closedInstances()
        {
            return closedInstances.get();
        }

        public void setFailOnClose(boolean failOnClose)
        {
            this.failOnClose = failOnClose;
        }

        public void reset()
        {
            createdInstances.set(0);
            closedInstances.set(0);
            failOnClose = false;
        }

        @UsedByGeneratedCode
        public long closedInstancesAsLong()
        {
            return closedInstances.get();
        }

        @Override
        public String getLanguage()
        {
            return "COUNTING";
        }

        @Override
        public List<PropertyMetadata<?>> getFunctionProperties()
        {
            return List.of();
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
            if (argumentTypes.isEmpty()) {
                MethodHandle adapted = ScalarFunctionAdapter.adapt(
                        CLOSED_INSTANCES.bindTo(this),
                        returnType,
                        argumentTypes,
                        new InvocationConvention(List.of(), FAIL_ON_NULL, false, false),
                        invocationConvention);
                return ScalarFunctionImplementation.builder()
                        .methodHandle(adapted)
                        .build();
            }

            MethodHandle adapted = ScalarFunctionAdapter.adapt(
                    TWICE,
                    returnType,
                    argumentTypes,
                    new InvocationConvention(List.of(NEVER_NULL), FAIL_ON_NULL, false, true),
                    invocationConvention);

            return ScalarFunctionImplementation.builder()
                    .methodHandle(adapted)
                    .instanceFactory(CREATE_INSTANCE.bindTo(this))
                    .build();
        }

        @UsedByGeneratedCode
        public CountingInstance createInstance()
        {
            createdInstances.incrementAndGet();
            return new CountingInstance(closedInstances, failOnClose);
        }
    }

    public static class CountingInstance
            implements Closeable
    {
        private final AtomicInteger closedInstances;
        private final boolean failOnClose;

        public CountingInstance(AtomicInteger closedInstances, boolean failOnClose)
        {
            this.closedInstances = requireNonNull(closedInstances, "closedInstances is null");
            this.failOnClose = failOnClose;
        }

        @UsedByGeneratedCode
        public long twice(long x)
        {
            if (x < 0) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "negative argument: " + x);
            }
            if (x == 0) {
                throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "internal failure");
            }
            return x * 2;
        }

        @Override
        public void close()
        {
            closedInstances.incrementAndGet();
            if (failOnClose) {
                throw new RuntimeException("close failed");
            }
        }
    }
}
