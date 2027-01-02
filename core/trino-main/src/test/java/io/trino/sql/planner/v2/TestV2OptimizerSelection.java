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
package io.trino.sql.planner.v2;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestV2OptimizerSelection
{
    @Test
    void testClusterWithoutV2()
    {
        try (QueryRunner queryRunner = new StandaloneQueryRunner(TEST_SESSION)) {
            assertThat(queryRunner.execute("SELECT 1").getOnlyValue()).isEqualTo(1);
            assertThatThrownBy(() -> queryRunner.execute("SET SESSION %s = true".formatted(V2_OPTIMIZER_ENABLED)))
                    .hasMessageContaining("Session property 'v2_optimizer_enabled' does not exist");
        }
        assertThatThrownBy(() -> new StandaloneQueryRunner(TEST_SESSION, server -> server.addProperty("experimental.v2-optimizer.enabled", "true")).close())
                .hasMessageContaining("Configuration property 'experimental.v2-optimizer.enabled' was not used");
    }

    @Test
    void testSessionChoosesOptimizer()
    {
        AtomicInteger v2Plans = new AtomicInteger();
        try (QueryRunner queryRunner = createQueryRunner(v2Plans, false)) {
            queryRunner.execute("SELECT 1");
            queryRunner.execute("EXPLAIN SELECT 1");
            assertThat(v2Plans).hasValue(0);

            queryRunner.execute(withV2Optimizer(true), "SELECT 1");
            assertThat(v2Plans).hasValue(1);

            // EXPLAIN plans the explained query and the query that returns the plan text
            v2Plans.set(0);
            queryRunner.execute(withV2Optimizer(true), "EXPLAIN SELECT 1");
            assertThat(v2Plans).hasValue(2);
        }
    }

    @Test
    void testV2OptimizerByDefault()
    {
        AtomicInteger v2Plans = new AtomicInteger();
        try (QueryRunner queryRunner = createQueryRunner(v2Plans, true)) {
            queryRunner.execute("SELECT 1");
            assertThat(v2Plans).hasValue(1);

            v2Plans.set(0);
            queryRunner.execute(withV2Optimizer(false), "SELECT 1");
            assertThat(v2Plans).hasValue(0);
        }
    }

    @Test
    void testServerWithoutV2Optimizer()
    {
        try (QueryRunner queryRunner = new StandaloneQueryRunner(TEST_SESSION, server -> server.addProperty("experimental.v2-execution-enabled", "true"))) {
            assertThatThrownBy(() -> queryRunner.execute(withV2Optimizer(true), "SELECT 1"))
                    .hasMessage("This server does not have the V2 optimizer");
        }
    }

    private static QueryRunner createQueryRunner(AtomicInteger v2Plans, boolean v2OptimizerEnabled)
    {
        V2OptimizerFactory factory = defaultOptimizers -> ImmutableList.<PlanOptimizer>builder()
                .add((plan, _) -> {
                    v2Plans.incrementAndGet();
                    return plan;
                })
                .addAll(defaultOptimizers)
                .build();

        return new StandaloneQueryRunner(TEST_SESSION, server -> server
                .addProperty("experimental.v2-execution-enabled", "true")
                .addProperty("experimental.v2-optimizer.enabled", String.valueOf(v2OptimizerEnabled))
                .setAdditionalModule(binder -> newOptionalBinder(binder, V2OptimizerFactory.class).setBinding().toInstance(factory)));
    }

    private static Session withV2Optimizer(boolean enabled)
    {
        return Session.builder(TEST_SESSION)
                .setSystemProperty(V2_OPTIMIZER_ENABLED, String.valueOf(enabled))
                .build();
    }
}
