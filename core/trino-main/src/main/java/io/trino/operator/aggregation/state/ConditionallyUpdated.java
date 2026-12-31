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
package io.trino.operator.aggregation.state;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a state interface whose aggregations' input functions call a state accessor on a branch that
 * only some positions take: {@code count_if} updates the count only for true values, and
 * {@code bool_and} writes the state for false values, and once for a group's first value. For skewed
 * values, the JIT judges the branch too rare to inline that accessor into a fused loop, so the view of
 * the row escapes and every position allocates one. Such a state has no views, so hash aggregation
 * does not fuse its updates. The input functions are not rewritten to update the state for every
 * position, as checksum's and the bitwise aggregations' are, because that would write a flat row for
 * every position even when the aggregation is not fused and its rows outgrow the cache.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface ConditionallyUpdated {}
