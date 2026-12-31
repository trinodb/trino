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
package io.trino.operator;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.function.Consumer;

public interface OperatorFactory
{
    Operator createOperator(DriverContext driverContext);

    /**
     * Declare that createOperator will not be called any more and release
     * any resources associated with this factory.
     * <p>
     * This method will be called only once.
     * Implementation doesn't need to worry about duplicate invocations.
     */
    void noMoreOperators();

    OperatorFactory duplicate();

    /**
     * Propagates a runtime constraint request on this operator's output to requests on its input, which it hands to
     * {@code input}. Operators are barriers, and stop the request, unless they provide a rule explicitly.
     */
    default void propagateRuntimeConstraint(RuntimeConstraintRequest request, Consumer<RuntimeConstraintRequest> input, RuntimeConstraintWiringContext context)
    {
        context.stop(request);
    }

    /**
     * Called once while the task is planned, after every pipeline of the task routed its runtime constraint requests. A
     * join's build checks here whether the probe's request for the build's constraint left the task, as only then can
     * the values the build contributes filter any row.
     */
    default void completeRuntimeConstraintWiring(RuntimeConstraintWiringContext context) {}

    /**
     * Called on the last operator of each pipeline while the task is planned, which hands {@code requests} the requests
     * that reach it as the task's other pipelines are wired, such as a local exchange sink receiving the requests of the
     * pipelines its exchange feeds.
     */
    default void registerRuntimeConstraintInput(Consumer<List<RuntimeConstraintRequest>> requests, RuntimeConstraintWiringContext context) {}

    /**
     * Returns the runtime constraint requests this operator originates, expressed on its input channels.
     */
    default List<RuntimeConstraintRequest> getInputRuntimeConstraints()
    {
        return ImmutableList.of();
    }
}
