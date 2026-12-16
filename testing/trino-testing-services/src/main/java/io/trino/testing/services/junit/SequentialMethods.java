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
package io.trino.testing.services.junit;

import org.junit.jupiter.api.parallel.ResourceLock;

import java.lang.annotation.Inherited;
import java.lang.annotation.Retention;
import java.lang.annotation.Target;

import static java.lang.annotation.ElementType.TYPE;
import static java.lang.annotation.RetentionPolicy.RUNTIME;

/// Runs test methods in the annotated class sequentially while allowing the class
/// itself to execute concurrently with other test classes.
///
/// Unlike [@Execution(SAME_THREAD)][org.junit.jupiter.api.parallel.Execution] on a
/// class, which serializes all such classes against each other on the engine
/// thread, this annotation attaches a per-class exclusive [ResourceLock] to the
/// class via [SequentialMethodsLockProvider]. The lock is keyed on the outermost
/// class, so nested classes share it and each concrete subclass gets its own lock.
/// Methods within a class run sequentially on one thread without guaranteeing a
/// fixed execution order.
@Retention(RUNTIME)
@Target(TYPE)
@Inherited
@ResourceLock(providers = SequentialMethodsLockProvider.class)
public @interface SequentialMethods {}
