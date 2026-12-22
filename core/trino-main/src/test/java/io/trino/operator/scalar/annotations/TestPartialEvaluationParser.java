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
package io.trino.operator.scalar.annotations;

import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.Convention;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.PartialEvaluator;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.Type;
import io.trino.sql.gen.lambda.UnaryFunctionInterface;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.invoke.MethodHandle;
import java.util.Optional;
import java.util.stream.Stream;

import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.type.StandardTypes.BIGINT;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;

public class TestPartialEvaluationParser
{
    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidFunctionDefinitions")
    public void testInvalidFunctionDefinitionRejected(String caseName, Class<?> functionClass, String expectedMessage)
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(functionClass))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(expectedMessage);
    }

    static Stream<Arguments> invalidFunctionDefinitions()
    {
        return Stream.of(
                arguments("empty constant arguments", EmptyArguments.class, "must declare a public constructor with at least one @ConstantArgument"),
                arguments("remaining signature mismatch", RemainingSignatureMismatch.class, "must equal canonical signature"),
                arguments("duplicate partial evaluations", DuplicateSpecializations.class, "multiple @PartialEvaluation classes"),
                arguments("out of range constant position", OutOfRangePosition.class, "is outside canonical signature"),
                arguments("duplicate constant position", DuplicatePosition.class, "is declared more than once"),
                arguments("non-static partial evaluator", NonStaticPartialEvaluator.class, "must be public and static"),
                arguments("non-optional return partial evaluator", WrongReturnTypePartialEvaluator.class, "must return Optional<PartialEvaluationResult.Identity>"),
                arguments("wrong generic optional return", WrongGenericReturnTypePartialEvaluator.class, "must return Optional<PartialEvaluationResult.Identity>"),
                arguments("broad PartialEvaluationResult return", BroadReturnTypePartialEvaluator.class, "must return Optional<PartialEvaluationResult.Identity>"),
                arguments("out of range partial evaluator", OutOfRangePartialEvaluator.class, "is outside canonical signature"),
                arguments("duplicate position partial evaluator", DuplicatePositionPartialEvaluator.class, "is declared more than once"),
                arguments("primitive nullable partial evaluator", PrimitiveNullablePartialEvaluator.class, "must not be primitive"),
                arguments("duplicate bound signature evaluator", DuplicateBoundSignaturePartialEvaluator.class, "declares BoundSignature more than once"),
                arguments("unsupported parameter evaluator", UnsupportedParameterPartialEvaluator.class, "Unsupported parameter"),
                arguments("missing constant argument evaluator", MissingConstantArgumentPartialEvaluator.class, "must declare at least one @ConstantArgument parameter"),
                arguments("type mismatch partial evaluator", TypeMismatchPartialEvaluator.class, "must accept"),
                arguments("function parameter partial evaluator", FunctionParameterPartialEvaluator.class, "cannot target a function parameter"),
                arguments("static method partial evaluation", StaticMethodPartialEvaluation.class, "must not be static"),
                arguments("primitive nullable constant argument", PrimitiveNullableConstantArg.class, "must not be primitive because canonical argument is nullable"),
                arguments("mismatched constant argument type", MismatchedConstantArgType.class, "must accept"),
                arguments("generic canonical non-Object constant arg", GenericNonObjectConstantArg.class, "must be Object for generic canonical argument"),
                arguments("partial-only literal parameter", PartialOnlyLiteralParameter.class, "not bound by canonical signature"),
                arguments("stronger type constraint", StrongerTypeConstraintPartialEvaluation.class, "declares stronger type constraint"),
                arguments("extra operator dependency", ExtraOperatorDependencyPartialEvaluation.class, "declares operator dependencies not required by canonical signature"),
                arguments("extra type dependency", ExtraTypeDependencyPartialEvaluation.class, "declares type dependencies not required by canonical signature"),
                arguments("undeclared literal parameter on constructor", UndeclaredLiteralParameterConstructor.class, "must be declared with @LiteralParameters on the method"),
                arguments("sole block position choice", SoleBlockPositionPartialEvaluation.class, "adaptable to standard value calling convention"));
    }

    @Test
    public void testFunctionSetMissingScalarAnnotationRejected()
    {
        assertTrinoExceptionThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinitions(FunctionSetMissingScalarAnnotation.class))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                .hasMessageContaining("is missing @ScalarFunction or @ScalarOperator");
    }

    @Test
    public void testFunctionSetUnmatchedPartialEvaluationRejected()
    {
        assertTrinoExceptionThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinitions(FunctionSetUnmatchedSpecialization.class))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                .hasMessageContaining("does not match a scalar overload");
    }

    @Test
    public void testFunctionSetIncompatibleOverloadIncludesReason()
    {
        assertTrinoExceptionThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinitions(FunctionSetIncompatibleSpecialization.class))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                .hasMessageContaining("does not match a scalar overload")
                .hasMessageContaining("must equal canonical signature");
    }

    @Test
    public void testFunctionSetTopLevelPartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinitions(FunctionSetTopLevelPartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must be declared inside a @PartialEvaluation class");
    }

    @ScalarFunction("invalid_empty_arguments")
    public static final class EmptyArguments
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value)
        {
            return value;
        }

        @PartialEvaluation
        public static final class Specialized
        {
            public Specialized() {}

            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                return value;
            }
        }
    }

    @ScalarFunction("invalid_remaining_signature")
    public static final class RemainingSignatureMismatch
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluation
        public static final class Specialized
        {
            public Specialized(@ConstantArgument(1) long increment) {}

            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
            {
                return value + increment;
            }
        }
    }

    @ScalarFunction("invalid_duplicate_specializations")
    public static final class DuplicateSpecializations
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluation
        public static final class First
        {
            public First(@ConstantArgument(1) long increment) {}

            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                return value;
            }
        }

        @PartialEvaluation
        public static final class Second
        {
            public Second(@ConstantArgument(1) long increment) {}

            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                return value;
            }
        }
    }

    @ScalarFunction("invalid_out_of_range_position")
    public static final class OutOfRangePosition
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value)
        {
            return value;
        }

        @PartialEvaluation
        public static final class Specialized
        {
            public Specialized(@ConstantArgument(5) long value) {}

            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                return value;
            }
        }
    }

    @ScalarFunction("invalid_duplicate_position")
    public static final class DuplicatePosition
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluation
        public static final class Specialized
        {
            public Specialized(@ConstantArgument(1) long first, @ConstantArgument(1) long second) {}

            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                return value;
            }
        }
    }

    public static final class FunctionSetMissingScalarAnnotation
    {
        @ScalarFunction("invalid_function_set_add")
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluation
        public record Specialized(@ConstantArgument(1) long increment)
        {
            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                return value;
            }
        }
    }

    public static final class FunctionSetUnmatchedSpecialization
    {
        @ScalarFunction("invalid_unmatched_add")
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @ScalarFunction("other_function")
        @PartialEvaluation
        public record Specialized(@ConstantArgument(1) long increment)
        {
            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                return value;
            }
        }
    }

    public static final class FunctionSetTopLevelPartialEvaluator
    {
        @ScalarFunction("invalid_function_set_evaluator")
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(@ConstantArgument(1) long increment)
        {
            return Optional.empty();
        }
    }

    public static final class FunctionSetIncompatibleSpecialization
    {
        @ScalarFunction("invalid_incompatible_add")
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @ScalarFunction("invalid_incompatible_add")
        @PartialEvaluation
        public record Specialized(@ConstantArgument(1) long increment)
        {
            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long extra)
            {
                return value + extra;
            }
        }
    }

    @ScalarFunction("invalid_non_static_evaluator")
    public static final class NonStaticPartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public Optional<PartialEvaluationResult.Identity> partiallyEvaluate(@ConstantArgument(1) long increment)
        {
            return Optional.empty();
        }
    }

    @ScalarFunction("invalid_return_type_evaluator")
    public static final class WrongReturnTypePartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public static PartialEvaluationResult.Identity partiallyEvaluate(@ConstantArgument(1) long increment)
        {
            return null;
        }
    }

    @ScalarFunction("invalid_generic_return_type_evaluator")
    public static final class WrongGenericReturnTypePartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public static Optional<String> partiallyEvaluate(@ConstantArgument(1) long increment)
        {
            return Optional.empty();
        }
    }

    @ScalarFunction("invalid_broad_return_type_evaluator")
    public static final class BroadReturnTypePartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult> partiallyEvaluate(@ConstantArgument(1) long increment)
        {
            return Optional.empty();
        }
    }

    @ScalarFunction("invalid_out_of_range_evaluator")
    public static final class OutOfRangePartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value)
        {
            return value;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(@ConstantArgument(5) long value)
        {
            return Optional.empty();
        }
    }

    @ScalarFunction("invalid_duplicate_position_evaluator")
    public static final class DuplicatePositionPartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(@ConstantArgument(1) long first, @ConstantArgument(1) long second)
        {
            return Optional.empty();
        }
    }

    @ScalarFunction("invalid_primitive_nullable_evaluator")
    public static final class PrimitiveNullablePartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(@SqlNullable @ConstantArgument(1) long increment)
        {
            return Optional.empty();
        }
    }

    @ScalarFunction("invalid_duplicate_bound_signature_evaluator")
    public static final class DuplicateBoundSignaturePartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(BoundSignature first, BoundSignature second, @ConstantArgument(1) long increment)
        {
            return Optional.empty();
        }
    }

    @ScalarFunction("invalid_unsupported_param_evaluator")
    public static final class UnsupportedParameterPartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(String extra, @ConstantArgument(1) long increment)
        {
            return Optional.empty();
        }
    }

    @ScalarFunction("invalid_missing_constant_evaluator")
    public static final class MissingConstantArgumentPartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value)
        {
            return value;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(BoundSignature boundSignature)
        {
            return Optional.empty();
        }
    }

    @ScalarFunction("invalid_type_mismatch_evaluator")
    public static final class TypeMismatchPartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(@ConstantArgument(1) String increment)
        {
            return Optional.empty();
        }
    }

    @ScalarFunction("invalid_function_param_evaluator")
    public static final class FunctionParameterPartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType("function(bigint, bigint)") UnaryFunctionInterface fn)
        {
            return (long) fn.apply(value);
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult.Identity> partiallyEvaluate(@ConstantArgument(1) Object fn)
        {
            return Optional.empty();
        }
    }

    @ScalarFunction("invalid_static_method_partial_evaluation")
    public static final class StaticMethodPartialEvaluation
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluation
        public static final class ConstantIncrement
        {
            public ConstantIncrement(@ConstantArgument(1) long increment) {}

            @SqlType(BIGINT)
            public static long apply(@SqlType(BIGINT) long value)
            {
                return value;
            }
        }
    }

    @ScalarFunction("invalid_primitive_nullable_constant_arg")
    public static final class PrimitiveNullableConstantArg
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlNullable @SqlType(BIGINT) Long increment)
        {
            return value;
        }

        @PartialEvaluation
        public record ConstantIncrement(@ConstantArgument(1) long increment)
        {
            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                return value + increment;
            }
        }
    }

    @ScalarFunction("invalid_mismatched_constant_arg_type")
    public static final class MismatchedConstantArgType
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluation
        public record ConstantIncrement(@ConstantArgument(1) String increment)
        {
            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                return value;
            }
        }
    }

    @ScalarFunction("invalid_stronger_type_constraint")
    public static final class StrongerTypeConstraintPartialEvaluation
    {
        @TypeParameter("T")
        @SqlType(BIGINT)
        public static long apply(@SqlType("T") Object value, @SqlType(BIGINT) long increment)
        {
            return increment;
        }

        @PartialEvaluation
        public static final class ConstantIncrement
        {
            private final long increment;

            @TypeParameter("T")
            public ConstantIncrement(@ConstantArgument(1) long increment)
            {
                this.increment = increment;
            }

            @TypeParameter("T")
            @SqlType(BIGINT)
            public long apply(
                    @OperatorDependency(
                            operator = OperatorType.LESS_THAN,
                            argumentTypes = {"T", "T"},
                            convention = @Convention(arguments = {NEVER_NULL, NEVER_NULL}, result = FAIL_ON_NULL))
                    MethodHandle lessThan,
                    @SqlType("T") Object value)
            {
                return increment;
            }
        }
    }

    @ScalarFunction("invalid_extra_operator_dependency")
    public static final class ExtraOperatorDependencyPartialEvaluation
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluation
        public record ConstantIncrement(@ConstantArgument(1) long increment)
        {
            @SqlType(BIGINT)
            public long apply(
                    @OperatorDependency(
                            operator = OperatorType.LESS_THAN,
                            argumentTypes = {BIGINT, BIGINT},
                            convention = @Convention(arguments = {NEVER_NULL, NEVER_NULL}, result = FAIL_ON_NULL))
                    MethodHandle lessThan,
                    @SqlType(BIGINT) long value)
            {
                return value + increment;
            }
        }
    }

    @ScalarFunction("invalid_extra_type_dependency")
    public static final class ExtraTypeDependencyPartialEvaluation
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluation
        public record ConstantIncrement(@ConstantArgument(1) long increment)
        {
            @SqlType(BIGINT)
            public long apply(@TypeParameter("varchar") Type extraType, @SqlType(BIGINT) long value)
            {
                return value + increment;
            }
        }
    }

    @ScalarFunction("invalid_undeclared_literal_param_constructor")
    public static final class UndeclaredLiteralParameterConstructor
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluation
        public static final class ConstantIncrement
        {
            private final long increment;

            public ConstantIncrement(@LiteralParameter("x") long x, @ConstantArgument(1) long increment)
            {
                this.increment = increment + x;
            }

            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                return value + increment;
            }
        }
    }

    @ScalarFunction("invalid_sole_block_position")
    public static final class SoleBlockPositionPartialEvaluation
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluation
        public record ConstantIncrement(@ConstantArgument(1) long increment)
        {
            @SqlType(BIGINT)
            public long apply(@BlockPosition @SqlType(value = BIGINT, nativeContainerType = long.class) ValueBlock block, @BlockIndex int position)
            {
                return increment;
            }
        }
    }

    @ScalarFunction("invalid_generic_non_object_constant_arg")
    public static final class GenericNonObjectConstantArg
    {
        @TypeParameter("T")
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType("T") Object constant)
        {
            return value;
        }

        @PartialEvaluation
        public static final class ConstantValue
        {
            private final long constant;

            public ConstantValue(@ConstantArgument(1) long constant)
            {
                this.constant = constant;
            }

            @SqlType(BIGINT)
            public long apply(@SqlType(BIGINT) long value)
            {
                return value + constant;
            }
        }
    }

    @ScalarFunction("invalid_partial_only_literal_param")
    public static final class PartialOnlyLiteralParameter
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value, @SqlType(BIGINT) long increment)
        {
            return value + increment;
        }

        @PartialEvaluation
        public static final class ConstantIncrement
        {
            private final long increment;

            public ConstantIncrement(@ConstantArgument(1) long increment)
            {
                this.increment = increment;
            }

            @LiteralParameters("x")
            @SqlType(BIGINT)
            public long apply(@LiteralParameter("x") long x, @SqlType(BIGINT) long value)
            {
                return value + increment + x;
            }
        }
    }
}
