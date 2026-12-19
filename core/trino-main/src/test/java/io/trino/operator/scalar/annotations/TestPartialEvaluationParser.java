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

import java.lang.invoke.MethodHandle;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.type.StandardTypes.BIGINT;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPartialEvaluationParser
{
    @Test
    public void testEmptyConstantArgumentsRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(EmptyArguments.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must declare a public constructor with at least one @ConstantArgument");
    }

    @Test
    public void testRemainingSignatureMismatchRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(RemainingSignatureMismatch.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must equal canonical signature");
    }

    @Test
    public void testDuplicatePartialEvaluationsRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(DuplicateSpecializations.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("multiple @PartialEvaluation classes");
    }

    @Test
    public void testOutOfRangeConstantPositionRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(OutOfRangePosition.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is outside canonical signature");
    }

    @Test
    public void testDuplicateConstantPositionRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(DuplicatePosition.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is declared more than once");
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
    public void testFunctionSetTopLevelPartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinitions(FunctionSetTopLevelPartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must be declared inside a @PartialEvaluation class");
    }

    @Test
    public void testNonStaticPartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(NonStaticPartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must be public and static");
    }

    @Test
    public void testNonOptionalReturnPartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(WrongReturnTypePartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must return Optional<PartialEvaluationResult>");
    }

    @Test
    public void testWrongGenericOptionalReturnPartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(WrongGenericReturnTypePartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must return Optional<PartialEvaluationResult>");
    }

    @Test
    public void testOutOfRangePartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(OutOfRangePartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is outside canonical signature");
    }

    @Test
    public void testDuplicatePositionPartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(DuplicatePositionPartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is declared more than once");
    }

    @Test
    public void testPrimitiveNullablePartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(PrimitiveNullablePartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be primitive");
    }

    @Test
    public void testDuplicateBoundSignaturePartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(DuplicateBoundSignaturePartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("declares BoundSignature more than once");
    }

    @Test
    public void testUnsupportedParameterPartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(UnsupportedParameterPartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported parameter");
    }

    @Test
    public void testMissingConstantArgumentPartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(MissingConstantArgumentPartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must declare at least one @ConstantArgument parameter");
    }

    @Test
    public void testTypeMismatchPartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(TypeMismatchPartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must accept");
    }

    @Test
    public void testFunctionParameterPartialEvaluatorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(FunctionParameterPartialEvaluator.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot target a function parameter");
    }

    @Test
    public void testStaticMethodPartialEvaluationRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(StaticMethodPartialEvaluation.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be static");
    }

    @Test
    public void testPrimitiveNullableConstantArgumentRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(PrimitiveNullableConstantArg.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be primitive because canonical argument is nullable");
    }

    @Test
    public void testMismatchedConstantArgumentTypeRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(MismatchedConstantArgType.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must accept");
    }

    @Test
    public void testStrongerTypeConstraintRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(StrongerTypeConstraintPartialEvaluation.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("declares stronger type constraint");
    }

    @Test
    public void testExtraOperatorDependencyRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(ExtraOperatorDependencyPartialEvaluation.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("declares operator dependencies not required by canonical signature");
    }

    @Test
    public void testExtraTypeDependencyRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(ExtraTypeDependencyPartialEvaluation.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("declares type dependencies not required by canonical signature");
    }

    @Test
    public void testUndeclaredLiteralParameterOnConstructorRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(UndeclaredLiteralParameterConstructor.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must be declared with @LiteralParameters");
    }

    @Test
    public void testSoleBlockPositionChoiceRejected()
    {
        assertThatThrownBy(() -> ScalarFromAnnotationsParser.parseFunctionDefinition(SoleBlockPositionPartialEvaluation.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("adaptable to standard value calling convention");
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
        public static Optional<PartialEvaluationResult> partiallyEvaluate(@ConstantArgument(1) long increment)
        {
            return Optional.empty();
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
        public Optional<PartialEvaluationResult> partiallyEvaluate(@ConstantArgument(1) long increment)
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
        public static PartialEvaluationResult partiallyEvaluate(@ConstantArgument(1) long increment)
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

    @ScalarFunction("invalid_out_of_range_evaluator")
    public static final class OutOfRangePartialEvaluator
    {
        @SqlType(BIGINT)
        public static long apply(@SqlType(BIGINT) long value)
        {
            return value;
        }

        @PartialEvaluator
        public static Optional<PartialEvaluationResult> partiallyEvaluate(@ConstantArgument(5) long value)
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
        public static Optional<PartialEvaluationResult> partiallyEvaluate(@ConstantArgument(1) long first, @ConstantArgument(1) long second)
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
        public static Optional<PartialEvaluationResult> partiallyEvaluate(@SqlNullable @ConstantArgument(1) long increment)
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
        public static Optional<PartialEvaluationResult> partiallyEvaluate(BoundSignature first, BoundSignature second, @ConstantArgument(1) long increment)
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
        public static Optional<PartialEvaluationResult> partiallyEvaluate(String extra, @ConstantArgument(1) long increment)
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
        public static Optional<PartialEvaluationResult> partiallyEvaluate(BoundSignature boundSignature)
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
        public static Optional<PartialEvaluationResult> partiallyEvaluate(@ConstantArgument(1) String increment)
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
        public static Optional<PartialEvaluationResult> partiallyEvaluate(@ConstantArgument(1) Object fn)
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
}
