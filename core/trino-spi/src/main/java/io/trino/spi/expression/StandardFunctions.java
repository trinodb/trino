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
package io.trino.spi.expression;

import io.trino.spi.type.ArrayType;

public final class StandardFunctions
{
    private StandardFunctions() {}

    /**
     * $and is a vararg function accepting boolean arguments
     */
    public static final FunctionName AND_FUNCTION_NAME = new FunctionName("$and");

    /**
     * $or is a vararg function accepting boolean arguments
     */
    public static final FunctionName OR_FUNCTION_NAME = new FunctionName("$or");

    /**
     * $not is a function accepting boolean argument
     */
    public static final FunctionName NOT_FUNCTION_NAME = new FunctionName("$not");

    public static final FunctionName IS_NULL_FUNCTION_NAME = new FunctionName("$is_null");
    /**
     * $nullif is a function accepting two arguments. Returns null if both values are the same, otherwise returns the first value.
     */
    public static final FunctionName NULLIF_FUNCTION_NAME = new FunctionName("$nullif");
    /**
     * $coalesce is a vararg function accepting at least two arguments of the same type.
     * Returns the first non-null value, or null if all values are null.
     */
    public static final FunctionName COALESCE_FUNCTION_NAME = new FunctionName("$coalesce");

    /**
     * $cast function result type is determined by the {@link Call#getType()}
     */
    public static final FunctionName CAST_FUNCTION_NAME = new FunctionName("$cast");
    public static final FunctionName TRY_CAST_FUNCTION_NAME = new FunctionName("$try_cast");
    /**
     * A {@code char} to {@code varchar} cast under legacy semantics. The result type is determined by the {@link Call#getType()}.
     */
    public static final FunctionName LEGACY_CHAR_TO_VARCHAR_CAST_FUNCTION_NAME = new FunctionName("$legacy_char_to_varchar_cast");

    public static final FunctionName EQUAL_OPERATOR_FUNCTION_NAME = new FunctionName("$equal");
    public static final FunctionName NOT_EQUAL_OPERATOR_FUNCTION_NAME = new FunctionName("$not_equal");
    public static final FunctionName LESS_THAN_OPERATOR_FUNCTION_NAME = new FunctionName("$less_than");
    public static final FunctionName LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME = new FunctionName("$less_than_or_equal");
    public static final FunctionName GREATER_THAN_OPERATOR_FUNCTION_NAME = new FunctionName("$greater_than");
    public static final FunctionName GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME = new FunctionName("$greater_than_or_equal");
    /**
     * $identical function is equivalent to the SQL operator "IS NOT DISTINCT FROM".
     */
    public static final FunctionName IDENTICAL_OPERATOR_FUNCTION_NAME = new FunctionName("$identical");

    /**
     * $between is a 3-argument boolean function equivalent to the SQL `value BETWEEN min AND max`
     * predicate. The value is named once, preserving the spec's single-evaluation semantics
     * without the duplication that an explicit `$and($greater_than_or_equal(value, min),
     * $less_than_or_equal(value, max))` would carry.
     */
    public static final FunctionName BETWEEN_FUNCTION_NAME = new FunctionName("$between");

    /**
     * Arithmetic addition.
     */
    public static final FunctionName ADD_FUNCTION_NAME = new FunctionName("$add");

    /**
     * Arithmetic subtraction.
     */
    public static final FunctionName SUBTRACT_FUNCTION_NAME = new FunctionName("$subtract");

    /**
     * Arithmetic multiplication.
     */
    public static final FunctionName MULTIPLY_FUNCTION_NAME = new FunctionName("$multiply");

    /**
     * Arithmetic division.
     */
    public static final FunctionName DIVIDE_FUNCTION_NAME = new FunctionName("$divide");

    /**
     * Arithmetic modulo.
     */
    public static final FunctionName MODULO_FUNCTION_NAME = new FunctionName("$modulo");
    /**
     * @deprecated Use {@link #MODULO_FUNCTION_NAME} instead.
     */
    @Deprecated
    public static final FunctionName MODULUS_FUNCTION_NAME = new FunctionName("$modulo");

    /**
     * Arithmetic unary minus.
     */
    public static final FunctionName NEGATE_FUNCTION_NAME = new FunctionName("$negate");

    /**
     * {@code $subscript(base, key)} is equivalent to the SQL {@code base[key]}. The base is an array, a map, or a variant.
     * It fails where the SQL operator fails, such as for a missing map key, or for a variant that is not an object.
     */
    public static final FunctionName SUBSCRIPT_FUNCTION_NAME = new FunctionName("$subscript");

    public static final FunctionName LIKE_FUNCTION_NAME = new FunctionName("$like");

    /**
     * {@code $in(value, array)} returns {@code true} when value is equal to an element of the array,
     * otherwise returns {@code NULL} when comparing value to an element of the array returns an
     * indeterminate result, otherwise returns {@code false}
     */
    public static final FunctionName IN_PREDICATE_FUNCTION_NAME = new FunctionName("$in");

    /**
     * $array creates instance of {@link ArrayType}
     */
    public static final FunctionName ARRAY_CONSTRUCTOR_FUNCTION_NAME = new FunctionName("$array");
}
