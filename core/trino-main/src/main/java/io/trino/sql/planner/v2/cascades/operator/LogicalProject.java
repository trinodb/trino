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
package io.trino.sql.planner.v2.cascades.operator;

import io.trino.sql.planner.plan.Assignments;

import static java.util.Objects.requireNonNull;

/**
 * Computes new symbols from those of each row, and drops the symbols that are not mentioned.
 */
public record LogicalProject(Assignments assignments)
        implements LogicalOperator
{
    public LogicalProject
    {
        requireNonNull(assignments, "assignments is null");
    }
}
