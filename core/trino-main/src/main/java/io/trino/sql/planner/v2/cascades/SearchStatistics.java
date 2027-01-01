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
 * How much work a search took.
 *
 * @param groupsCreated the number of different intermediate results that were considered
 * @param expressionsCreated the number of ways to compute them
 * @param tasksExecuted the number of steps
 * @param prunedBranches the number of ways to run an operator that were discarded without knowing
 *         their cost, because it could only be higher than that of a known plan
 * @param timedOut whether the search ran out of time, so that the plan may not be the best one
 */
public record SearchStatistics(int groupsCreated, int expressionsCreated, long tasksExecuted, long prunedBranches, boolean timedOut) {}
