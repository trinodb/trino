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
package io.trino.sql.planner.v2.cascades;

import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;

import java.util.List;

/**
 * Finds physical operators that can run a logical operator.
 */
public non-sealed interface ImplementationRule<T extends LogicalOperator>
        extends CascadesRule<T>
{
    /**
     * Returns operators that produce the rows of the matched operator when they run on the same inputs.
     */
    List<PhysicalOperator> apply(Match<T> match, RuleContext context);
}
