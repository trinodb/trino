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
package io.trino.sql.planner.v2.cascades;

/**
 * How thoroughly a {@link CascadesSearchEngine} looks for the plan of a goal.
 */
enum SearchMode
{
    /**
     * Compare all plans. The winner of a goal is final when no other plan can cost less.
     */
    FULL,
    /**
     * Only complete the one plan that is needed. The first plan that is found for a goal is final.
     */
    FIRST_PLAN,
    /**
     * Do not look for plans anymore, because every goal that is needed has got one. Only finish what has started, with
     * the plans that its inputs have.
     */
    KNOWN_PLANS,
}
