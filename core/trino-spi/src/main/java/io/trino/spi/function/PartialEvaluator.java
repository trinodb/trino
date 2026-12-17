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
 * Marks a {@code public static} method that partially evaluates an annotated scalar
 * function when the arguments annotated with {@link ConstantArgument} are known constants.
 * <p>
 * The method must return {@code Optional<PartialEvaluationResult>} containing
 * {@link PartialEvaluationResult.Identity} or {@link java.util.Optional#empty()}
 * (stateful partial evaluation is declared via a nested {@link PartialEvaluation} class)
 * and may also declare a {@link BoundSignature} parameter.
 */
@Unstable
@Keep
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface PartialEvaluator {}
