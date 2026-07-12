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
import java.lang.annotation.Target;

import static java.lang.annotation.RetentionPolicy.RUNTIME;

/**
 * Marks a whole-column implementation of an annotated scalar function.
 * <p>
 * The method must return a {@code Block} and accept a {@link SelectedPositions}
 * followed by a {@code Block} for each SQL argument. It may additionally accept
 * the same injected dependencies as a scalar implementation and an optional
 * {@code ConnectorSession} before {@code SelectedPositions}.
 */
@Unstable
@Keep
@Retention(RUNTIME)
@Target(ElementType.METHOD)
public @interface ColumnarScalar {}
