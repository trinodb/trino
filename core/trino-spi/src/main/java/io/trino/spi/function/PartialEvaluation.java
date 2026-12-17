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
package io.trino.spi.function;

import com.google.errorprone.annotations.Keep;
import io.trino.spi.Unstable;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a nested annotated-function implementation that is partially evaluated
 * when the SQL arguments declared by {@link ConstantArgument} constructor
 * parameters are known constants; the implementation methods accept the
 * remaining arguments.
 * <p>
 * By default, the partial evaluation state is stored in compiled class data and
 * shared across queries on a worker, so it must be immutable, thread-safe, and
 * free of adaptive or query-specific state. Set {@link #perInstance()} to
 * {@code true} if the implementation holds mutable per-instance state: planning
 * constructs and discards a validation instance, while runtime creates a fresh
 * instance per projection batch, filter, or join filter, per accumulator in
 * aggregate lambdas, and per call site in interpreted evaluation. Set
 * {@link #neverFails()} to {@code true} if the partially evaluated call cannot
 * fail on any remaining input values once its constant arguments have been
 * validated.
 */
@Unstable
@Keep
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface PartialEvaluation
{
    boolean perInstance() default false;

    boolean neverFails() default false;
}
