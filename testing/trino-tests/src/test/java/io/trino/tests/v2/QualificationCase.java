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
package io.trino.tests.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.ErrorCodeSupplier;
import io.trino.tests.v2.ExecutionEvidence.Expectation;
import org.intellij.lang.annotations.Language;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.tests.v2.ExecutionEvidence.fromInventory;
import static java.util.Objects.requireNonNull;

/**
 * One SQL witness for a route. A writing case names {@code ${target}} in its statements, which
 * the harness replaces with a table in the target schema owned by one engine, so that each
 * engine's effects can be compared. {@code ${table}} is that table's name within the schema.
 *
 * @param operators operator types the stock run must report, proving the witness reaches its route
 * @param runsOnV2 operator types a V2 driver must bind when V2 is requested, proving the V2 route
 * @param ordered whether the result order is part of the answer
 * @param comparableResult whether two correct executions return the same rows
 * @param drawnFrom for a result that may legally differ, a query whose result holds every row it may return
 * @param expectedError the error both engines must raise instead of a result
 * @param targetSchema the schema of the table a writing case creates or changes
 * @param setup statements that create the target on stock before the measured statement
 * @param effect a query that reads the target after the measured statement
 * @param teardown statements that drop what the setup created beside the target, after the effect is read
 * @param statistics whether the target's statistics after the measured statement are part of its effect
 * @param stableParallelism whether the task and driver counts are deterministic for this plan
 * @param stopsEarly whether a satisfied final LIMIT may cancel upstream tasks of a successful query
 */
public record QualificationCase(
        String name,
        Optional<OperatorFamily> family,
        String sql,
        Set<String> operators,
        Set<String> runsOnV2,
        Expectation expectation,
        boolean ordered,
        boolean comparableResult,
        Optional<String> drawnFrom,
        Optional<String> expectedError,
        Optional<String> targetSchema,
        List<String> setup,
        Optional<String> effect,
        List<String> teardown,
        boolean statistics,
        Map<String, String> sessionProperties,
        boolean stableParallelism,
        boolean stopsEarly)
{
    public QualificationCase
    {
        requireNonNull(name, "name is null");
        requireNonNull(family, "family is null");
        requireNonNull(sql, "sql is null");
        operators = ImmutableSet.copyOf(operators);
        runsOnV2 = ImmutableSet.copyOf(runsOnV2);
        requireNonNull(expectation, "expectation is null");
        requireNonNull(drawnFrom, "drawnFrom is null");
        requireNonNull(expectedError, "expectedError is null");
        requireNonNull(targetSchema, "targetSchema is null");
        setup = ImmutableList.copyOf(setup);
        requireNonNull(effect, "effect is null");
        teardown = ImmutableList.copyOf(teardown);
        sessionProperties = ImmutableMap.copyOf(sessionProperties);
    }

    public static Builder statement(String name, OperatorFamily family, @Language("SQL") String sql)
    {
        return new Builder(name, Optional.of(family), sql);
    }

    /**
     * A statement that exercises many routes, such as a benchmark query.
     */
    public static Builder statement(String name, @Language("SQL") String sql)
    {
        return new Builder(name, Optional.empty(), sql);
    }

    @Override
    public String toString()
    {
        return name;
    }

    public static final class Builder
    {
        private final String name;
        private final Optional<OperatorFamily> family;
        private final String sql;
        private Set<String> operators = ImmutableSet.of();
        private Set<String> runsOnV2 = ImmutableSet.of();
        private Expectation expectation = fromInventory();
        private boolean ordered;
        private boolean comparableResult = true;
        private Optional<String> drawnFrom = Optional.empty();
        private Optional<String> expectedError = Optional.empty();
        private Optional<String> targetSchema = Optional.empty();
        private List<String> setup = ImmutableList.of();
        private Optional<String> effect = Optional.empty();
        private List<String> teardown = ImmutableList.of();
        private boolean statistics;
        private final ImmutableMap.Builder<String, String> sessionProperties = ImmutableMap.builder();
        private boolean stableParallelism = true;
        private boolean stopsEarly;

        private Builder(String name, Optional<OperatorFamily> family, String sql)
        {
            this.name = requireNonNull(name, "name is null");
            this.family = requireNonNull(family, "family is null");
            this.sql = requireNonNull(sql, "sql is null");
        }

        public Builder operators(String... operators)
        {
            this.operators = ImmutableSet.copyOf(operators);
            return this;
        }

        public Builder runsOnV2(String... operators)
        {
            this.runsOnV2 = ImmutableSet.copyOf(operators);
            return this;
        }

        public Builder expect(Expectation expectation)
        {
            this.expectation = requireNonNull(expectation, "expectation is null");
            return this;
        }

        public Builder ordered()
        {
            this.ordered = true;
            return this;
        }

        public Builder incomparableResult()
        {
            this.comparableResult = false;
            return this;
        }

        /**
         * The result may be any rows of the given query, in the number stock returns, as for a LIMIT without ORDER BY.
         */
        public Builder drawnFrom(@Language("SQL") String query)
        {
            this.comparableResult = false;
            this.drawnFrom = Optional.of(query);
            return this;
        }

        public Builder fails(ErrorCodeSupplier errorCode)
        {
            this.expectedError = Optional.of(errorCode.toErrorCode().getName());
            return this;
        }

        public Builder writes(String targetSchema)
        {
            this.targetSchema = Optional.of(targetSchema);
            return this;
        }

        public Builder setup(@Language("SQL") String... setup)
        {
            this.setup = ImmutableList.copyOf(setup);
            return this;
        }

        public Builder effect(@Language("SQL") String effect)
        {
            this.effect = Optional.of(effect);
            return this;
        }

        public Builder teardown(@Language("SQL") String... teardown)
        {
            this.teardown = ImmutableList.copyOf(teardown);
            return this;
        }

        public Builder statistics()
        {
            this.statistics = true;
            return this;
        }

        public Builder session(String name, String value)
        {
            sessionProperties.put(name, value);
            return this;
        }

        public Builder unstableParallelism()
        {
            this.stableParallelism = false;
            return this;
        }

        public Builder stopsEarly()
        {
            this.stopsEarly = true;
            return this;
        }

        public QualificationCase build()
        {
            return new QualificationCase(name, family, sql, operators, runsOnV2, expectation, ordered, comparableResult, drawnFrom, expectedError, targetSchema, setup, effect, teardown, statistics, sessionProperties.buildOrThrow(), stableParallelism, stopsEarly);
        }
    }
}
