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
    /// The connector receives operations over collated character strings wherever it receives
    /// operations over other values: filters and projections as
    /// [io.trino.spi.expression.ConnectorExpression]s that compare, compute on, or cast collated
    /// strings, and joins, aggregations, TopN, and index lookups whose keys are collated strings.
    /// It must apply each string's collation, pad attribute included, wherever it compares,
    /// groups, orders, or looks up strings, or leave the operation to the engine: return a filter
    /// in the remaining expression, including when it selects the rows of a delegated `DELETE`,
    /// `UPDATE`, or `MERGE`, and decline any other operation. Statistics prune with a filter only
    /// when they are ordered by its collation. Without this capability, operations over collated
    /// strings are evaluated by the engine, and a connector receives a collated string only where
    /// it is passed: as a column or a constant, a field of a row whose other fields it reads, or
    /// the operand of `IS NULL`. Domains never contain collated strings: the type operators that
    /// value sets use have no collation comparisons.
    COLLATED_OPERATIONS,
    DEFAULT_COLUMN_VALUE,
    NOT_NULL_COLUMN_CONSTRAINT,
    MATERIALIZED_VIEW_GRACE_PERIOD,
    MATERIALIZED_VIEW_WHEN_STALE_BEHAVIOR,
}
