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

public enum RuntimeConstraintPublicationState
{
    PENDING,
    /// Carries a payload that is sound now and may still tighten. Only kinds whose every contribution is sound refine.
    REFINING,
    FINAL,
    DISABLED,
    CLOSED;

    /// Whether no later version can follow.
    public boolean isTerminal()
    {
        return this != PENDING && this != REFINING;
    }

    /// Whether a snapshot in this state carries a payload.
    public boolean hasPayload()
    {
        return this == REFINING || this == FINAL;
    }
}
