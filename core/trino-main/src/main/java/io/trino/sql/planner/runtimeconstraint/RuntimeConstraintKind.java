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

/// The semantics of a derived constraint, which decide its lifecycle.
public enum RuntimeConstraintKind
{
    /// The values a completed build observed; sound only once every required input contributed.
    MEMBERSHIP,
    NULL_SAFE_MEMBERSHIP,
    /// A bound that any single contribution establishes and later contributions only tighten.
    SCALAR_BOUND,
    ORDERING_BOUND;

    /// Whether every contribution alone is sound, so the constraint may be published before its producers complete.
    /// Such constraints refine through non-final versions, never block a consumer's initial wait, and freeze their last
    /// value instead of being disabled when a producer fails.
    public boolean isSoundBeforeCompletion()
    {
        return this == SCALAR_BOUND || this == ORDERING_BOUND;
    }
}
