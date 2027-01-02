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

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks the getter of a {@code long} state field that is almost always zero, such as an overflow
 * counter. A flat state keeps the field outside its row, in an array it creates when
 * the field is first set to a value other than zero. The annotation affects only flat rows,
 * not the single or per-field states, and the getter cannot also declare an initial value.
 * <p>
 * A state whose factory is a {@link FlattenableStateFactory} can add to the field through a
 * default {@code void} method that takes a {@code long}, named {@code add} followed by the field's
 * name, such as {@code addOverflow}, and leaves the field untouched for zero. The view a fused
 * update makes of a row overrides it to only sum the addends, with no branch or call, and the fused
 * loop passes a sum other than zero on to the flat state after the row, so the rarely taken update
 * can neither make the view escape nor put a call in the loop. Only one field of a state can have
 * such a method. A generated state with such a default method is kept per field.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface RarelyNonZero {}
