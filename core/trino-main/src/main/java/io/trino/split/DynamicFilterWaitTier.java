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
package io.trino.split;

/**
 * How long a table scan may wait for a lazy dynamic filter under the adaptive wait policy.
 * The tier follows from the plan path between the scan and the join that produces the filter.
 */
public enum DynamicFilterWaitTier
{
    /**
     * Only streaming operators lie between the scan and the probe input of the join,
     * so the join holds the scan back until its build finishes anyway, and the plan statistics
     * do not predict that the filter saves little work. The scan waits until the filter resolves,
     * up to the maximum wait from its first split request.
     */
    STREAMING,
    /**
     * An operator on the path could run beside the build, but the plan statistics predict
     * that the filter removes enough of the probe to be worth the delay. The scan waits until the
     * filter resolves, up to the blocking maximum wait from split source creation.
     */
    BENEFICIAL,
    /**
     * An operator on the path could run beside the build, or the plan statistics predict that the
     * filter saves little work. The scan waits only for the time its connector requests, as under
     * the fixed policy.
     */
    CONNECTOR_BUDGET,
}
