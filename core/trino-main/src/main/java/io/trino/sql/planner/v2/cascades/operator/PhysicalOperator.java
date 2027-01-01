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

/**
 * An operator that says <i>how</i> to compute something. A physical operator has a cost, and becomes
 * one or more plan nodes in the final plan.
 */
public sealed interface PhysicalOperator
        extends Operator
        permits EnforcerOperator,
                PhysicalAggregation,
                PhysicalDistinctLimit,
                PhysicalExchangeTableWriter,
                PhysicalFilter,
                PhysicalGroupId,
                PhysicalHashJoin,
                PhysicalLimit,
                PhysicalMarkIn,
                PhysicalOpaque,
                PhysicalOpaqueLeaf,
                PhysicalOutput,
                PhysicalProject,
                PhysicalSecurityBarrier,
                PhysicalSpatialJoin,
                PhysicalTableScan,
                PhysicalTableWriter,
                PhysicalTopN,
                PhysicalTopNRanking,
                PhysicalUnion,
                PhysicalValues,
                RemoteExchangeOperator {}
