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

import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateFactory;

/**
 * A hand-written factory for a state whose interface has only fixed-width getters and setters,
 * besides default methods, so the state can also live in a shared {@link FlatStateRows}
 * row. The state compiler generates the flat state from the interface, as it does for a
 * state without a factory, and the factory still provides the single and per-field grouped states,
 * which must start from the initial values the interface declares. Unlike a state without a
 * factory, the state stays flat even if a default method takes values, so such a method must compile
 * small enough to inline into the loops that add input even when two classes reach it, such as the
 * flat class and the single state of a global aggregation, or the flat class and its view class.
 */
public interface FlattenableStateFactory<T extends AccumulatorState>
        extends AccumulatorStateFactory<T> {}
