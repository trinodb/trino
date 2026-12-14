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
package io.trino.sql.planner.runtimeconstraint;

import io.trino.sql.planner.plan.PlanNode;

/// Identifies plan nodes whose physical operators can originate runtime constraints.
///
/// A table scan's split enumeration waits for physical discovery only when an origin is above the scan, in its own
/// fragment or in a fragment that consumes it. Trino's joins are always origins. An integration that lowers plan nodes
/// to operators of its own, which produce constraints where Trino's operators produce none, registers an origin for
/// those nodes. A missing origin cannot produce wrong results, but the scans below it lose split pruning.
@FunctionalInterface
public interface RuntimeConstraintOrigin
{
    boolean canOriginate(PlanNode node);
}
