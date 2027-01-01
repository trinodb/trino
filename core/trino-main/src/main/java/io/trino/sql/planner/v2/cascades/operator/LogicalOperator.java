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

import io.trino.sql.planner.v2.cascades.property.OrderingSpec;

/**
 * An operator that says <i>what</i> to compute. The search never costs a logical operator. It
 * applies rules that produce equivalent logical operators, and physical operators that implement
 * them.
 * <p>
 * There is no operator for a sort. An order is a property that other operators require, see
 * {@link OrderingSpec}.
 */
public sealed interface LogicalOperator
        extends Operator
        permits LogicalAggregation,
                LogicalDistinctLimit,
                LogicalFilter,
                LogicalGroupId,
                LogicalJoin,
                LogicalLimit,
                LogicalMarkIn,
                LogicalOpaque,
                LogicalOpaqueLeaf,
                LogicalOutput,
                LogicalProject,
                LogicalSecurityBarrier,
                LogicalSpatialJoin,
                LogicalTableScan,
                LogicalTableWriter,
                LogicalTopN,
                LogicalTopNRanking,
                LogicalUnion,
                LogicalValues {}
