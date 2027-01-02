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

import io.trino.sql.planner.optimizations.PlanOptimizer;

import java.util.List;

/**
 * Creates the V2 optimizer, which plans the queries of the sessions that enable it.
 */
public interface V2OptimizerFactory
{
    /**
     * Returns the optimizers in the order they run. {@code BeginTableWrite} must stay a top-level element of the list,
     * because {@code QueryExplainer} removes it only there. If a returned optimizer wraps it, {@code EXPLAIN} of a write
     * begins that write.
     *
     * @param defaultOptimizers the default optimizer, for the queries that the V2 optimizer cannot plan
     */
    List<PlanOptimizer> createOptimizers(List<PlanOptimizer> defaultOptimizers);
}
