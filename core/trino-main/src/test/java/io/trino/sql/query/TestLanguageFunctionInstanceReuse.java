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

import io.trino.spi.Plugin;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.LanguageFunctionEngine;
import io.trino.spi.function.ScalarFunctionAdapter;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.Type;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.Test;

import java.io.Closeable;
import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.session.PropertyMetadata.stringProperty;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.Reflection.methodHandle;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLanguageFunctionInstanceReuse
{
    @Test
    public void testConstantFoldingReusesInstanceWithinQuery()
    {
        CountingLanguageFunctionEngine engine = new CountingLanguageFunctionEngine();

        try (QueryRunner runner = new StandaloneQueryRunner(testSessionBuilder().build());
                QueryAssertions assertions = new QueryAssertions(runner)) {
            runner.installPlugin(new CountingLanguageEnginePlugin(engine));

            // the calls are evaluated by the planner, one after another
            assertThat(assertions.query(
                    """
                    WITH FUNCTION twice(x bigint)
                    RETURNS bigint
                    LANGUAGE COUNTING
                    AS $$
                    $$
                    SELECT twice(BIGINT '1'), twice(BIGINT '2'), twice(BIGINT '3')
                    """))
                    .matches("VALUES (BIGINT '2', BIGINT '4', BIGINT '6')");

            assertThat(engine.createdInstances()).isEqualTo(1);
            // the instance is closed when the query is cleaned up
            assertEventually(() -> assertThat(engine.closedInstances()).isEqualTo(1));
        }
    }

    public static class CountingLanguageEnginePlugin
            implements Plugin
    {
        private final CountingLanguageFunctionEngine engine;

        public CountingLanguageEnginePlugin(CountingLanguageFunctionEngine engine)
        {
            this.engine = engine;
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

        private final AtomicInteger createdInstances = new AtomicInteger();
        private final AtomicInteger closedInstances = new AtomicInteger();

        public int createdInstances()
        {
            return createdInstances.get();
        }

        public int closedInstances()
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
            return List.of(stringProperty("handler", "handler", "", false));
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
            MethodHandle adapted = ScalarFunctionAdapter.adapt(
                    TWICE,
                    returnType,
                    argumentTypes,
                    new InvocationConvention(nCopies(argumentTypes.size(), NEVER_NULL), FAIL_ON_NULL, false, true),
                    invocationConvention);

            return ScalarFunctionImplementation.builder()
                    .methodHandle(adapted)
                    .instanceFactory(CREATE_INSTANCE.bindTo(this))
                    .build();
        }

        public CountingInstance createInstance()
        {
            createdInstances.incrementAndGet();
            return new CountingInstance(closedInstances);
        }
    }

    public static class CountingInstance
            implements Closeable
    {
        private final AtomicInteger closedInstances;

        public CountingInstance(AtomicInteger closedInstances)
        {
            this.closedInstances = closedInstances;
        }

        public long twice(long x)
        {
            return x * 2;
        }

        @Override
        public void close()
        {
            closedInstances.incrementAndGet();
        }
    }
}
