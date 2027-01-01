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
 * A relational operator without its inputs, which the memo stores separately as groups.
 * <p>
 * Operators are plain data. What an operator means is defined by functions over the whole hierarchy,
 * such as {@code LogicalPropertyDeriver} and {@code CostModel}. They use an exhaustive {@code switch},
 * so when a new operator is added, the compiler points out every place that has to handle it.
 * <p>
 * The memo uses {@code equals} to find duplicates, so two equal operators must do the same to the same
 * inputs. The opposite is not guaranteed: an operator that wraps a plan node is only equal to itself. No
 * duplicates are missed by this, because every such node defines symbols of its own.
 */
public sealed interface Operator
        permits LogicalOperator,
                PhysicalOperator {}
