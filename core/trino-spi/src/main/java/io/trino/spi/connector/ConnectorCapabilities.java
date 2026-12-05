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
package io.trino.spi.connector;

public enum ConnectorCapabilities
{
    /// The connector stores and compares columns of collated character string types. Wherever
    /// it compares values itself, it compares them under their collation: partitioning, bucketing,
    /// grouping, or ordering it reports for a collated column holds under the collation, and
    /// strings equal under it are in the same partition or group. Layouts computed from the bytes
    /// of collated strings are not reported as table properties.
    COLLATED_COLUMNS,
    /// The connector receives filters that compare collated character strings, as
    /// [io.trino.spi.expression.ConnectorExpression]s in which both operands of each comparison
    /// have the comparison's collated type. It must return such a filter in the remaining
    /// expression unless it evaluates it under that collation exactly, including when the
    /// filter selects the rows of a delegated `DELETE`, `UPDATE`, or `MERGE`. Statistics prune
    /// with it only when they are ordered by the comparison's collation, pad attribute included. Without this capability,
    /// filters over collated strings are evaluated by the engine only, because a connector that
    /// ignores the collation of a type would compare under other rules.
    COLLATED_PREDICATES,
    DEFAULT_COLUMN_VALUE,
    NOT_NULL_COLUMN_CONSTRAINT,
    MATERIALIZED_VIEW_GRACE_PERIOD,
    MATERIALIZED_VIEW_WHEN_STALE_BEHAVIOR,
}
