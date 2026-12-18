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

import java.lang.annotation.Retention;
import java.lang.annotation.Target;

import static java.lang.annotation.ElementType.METHOD;
import static java.lang.annotation.RetentionPolicy.RUNTIME;

/// Declares collation variables of a function's signature, written as the collation of a
/// character string type, as in `@SqlType("varchar(x) COLLATE c")`. A character string declared
/// without a collation variable has the default collation, `ucs_basic`, which compares code points.
@Retention(RUNTIME)
@Target(METHOD)
public @interface CollationParameters
{
    String[] value();

    /// Whether the function compares the strings bound to these variables, so their collations are
    /// determined and the strings compared under the result, rather than combined.
    boolean compared() default false;

    /// The collation the function compares the strings bound to these variables in, such as
    /// `ucs_basic` for a function that compares code points; empty when it compares them under
    /// their own collation. The strings must have this collation, or have it determined for them.
    String comparedIn() default "";
}
