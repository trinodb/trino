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
package io.trino.spi.type;

import com.google.common.collect.ImmutableList;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.ScalarOperator;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static com.google.common.base.Verify.verify;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NULL_FLAG;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.function.OperatorType.COMPARISON_UNORDERED_FIRST;
import static io.trino.spi.function.OperatorType.COMPARISON_UNORDERED_LAST;
import static io.trino.spi.function.OperatorType.SORT_KEY_PREFIX_UNORDERED_FIRST;
import static io.trino.spi.function.OperatorType.SORT_KEY_PREFIX_UNORDERED_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.invoke.MethodHandles.exactInvoker;
import static java.lang.invoke.MethodHandles.lookup;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestTypeOperators
{
    @Test
    void testIdenticalGenerator()
            throws Throwable
    {
        TypeOperators typeOperators = new TypeOperators();

        List<InvocationArgumentConvention> argumentConventions = ImmutableList.of(NEVER_NULL, BOXED_NULLABLE, NULL_FLAG, BLOCK_POSITION_NOT_NULL, BLOCK_POSITION, FLAT);
        List<Long> testArguments = Arrays.asList(0L, 1L, 2L, null);
        for (InvocationArgumentConvention leftConvention : argumentConventions) {
            for (InvocationArgumentConvention rightConvention : argumentConventions) {
                MethodHandle operator = typeOperators.getIdenticalOperator(BIGINT, simpleConvention(FAIL_ON_NULL, leftConvention, rightConvention));
                operator = exactInvoker(operator.type()).bindTo(operator);

                for (Long leftArgument : testArguments) {
                    for (Long rightArgument : testArguments) {
                        if ((!leftConvention.isNullable() && leftArgument == null) || (!rightConvention.isNullable() && rightArgument == null)) {
                            continue;
                        }
                        boolean expected = Objects.equals(leftArgument, rightArgument);

                        ArrayList<Object> arguments = new ArrayList<>();
                        addCallArgument(typeOperators, leftConvention, leftArgument, arguments);
                        addCallArgument(typeOperators, rightConvention, rightArgument, arguments);
                        boolean actual = (boolean) operator.invokeWithArguments(arguments);
                        assertThat(actual).isEqualTo(expected);
                    }
                }
            }
        }
    }

    private static void addCallArgument(TypeOperators typeOperators, InvocationArgumentConvention convention, Long value, List<Object> callArguments)
            throws Throwable
    {
        switch (convention) {
            case NEVER_NULL, BOXED_NULLABLE -> callArguments.add(value);
            case NULL_FLAG -> {
                callArguments.add(value == null ? 0 : value);
                callArguments.add(value == null);
            }
            case BLOCK_POSITION, BLOCK_POSITION_NOT_NULL -> {
                BlockBuilder blockBuilder = BIGINT.createFixedSizeBlockBuilder(1);
                if (value == null) {
                    verify(convention == BLOCK_POSITION);
                    blockBuilder.appendNull();
                }
                else {
                    BIGINT.writeLong(blockBuilder, value);
                }
                callArguments.add(blockBuilder.build());
                callArguments.add(0);
            }
            case FLAT -> {
                verify(value != null);

                byte[] fixedSlice = new byte[BIGINT.getFlatFixedSize()];
                MethodHandle writeFlat = typeOperators.getReadValueOperator(BIGINT, simpleConvention(FLAT_RETURN, NEVER_NULL));
                writeFlat.invoke(value, fixedSlice, 0, new byte[0], 0);

                callArguments.add(fixedSlice);
                callArguments.add(0);
                callArguments.add(new byte[0]);
                callArguments.add(0);
            }
            default -> throw new UnsupportedOperationException();
        }
    }

    @Test
    void testSortKeyPrefixDeclarationValidation()
    {
        assertThatThrownBy(() -> TypeOperatorDeclaration.builder(long.class)
                .sortKeyPrefixExact(true)
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Sort key prefixes cannot be declared exact when sort key prefix operators are not supplied");

        assertThatThrownBy(() -> TypeOperatorDeclaration.builder(long.class)
                .sortKeyPrefixBits(32)
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("A non-default bit count requires prefix operators");

        assertThatThrownBy(() -> TypeOperatorDeclaration.builder(long.class)
                .sortKeyPrefixBits(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("sortKeyPrefixBits must be between 1 and 64, but is 0");

        assertThatThrownBy(() -> TypeOperatorDeclaration.builder(long.class)
                .sortKeyPrefixBits(65))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("sortKeyPrefixBits must be between 1 and 64, but is 65");

        assertThatThrownBy(() -> TypeOperatorDeclaration.builder(long.class)
                .addOperators(OnlyLastPrefixWithoutComparisonOperators.class, lookup())
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Sort key prefix operators cannot be supplied when comparison operators are not supplied");

        assertThatThrownBy(() -> TypeOperatorDeclaration.builder(long.class)
                .addOperators(BothComparisonsOnlyLastPrefixOperators.class, lookup())
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Both sort key prefix flavors must be supplied when both comparison flavors are supplied");

        assertThatThrownBy(() -> TypeOperatorDeclaration.builder(long.class)
                .addOperators(BothComparisonsOnlyFirstPrefixOperators.class, lookup())
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Both sort key prefix flavors must be supplied when both comparison flavors are supplied");

        // explicit default bit count without prefix operators is allowed
        TypeOperatorDeclaration defaultBits = TypeOperatorDeclaration.builder(long.class)
                .sortKeyPrefixBits(64)
                .build();
        assertThat(defaultBits.getSortKeyPrefixBits()).isEqualTo(64);
        assertThat(defaultBits.isSortKeyPrefixExact()).isFalse();
    }

    @Test
    void testSortKeyPrefixSingleFlavorFallback()
            throws Throwable
    {
        TypeOperators typeOperators = new TypeOperators();
        Type onlyLastType = new AbstractLongType(new TypeDescriptor("only_last"))
        {
            private final TypeOperatorDeclaration declaration = TypeOperatorDeclaration.builder(long.class)
                    .addOperators(OnlyLastPrefixOperators.class, lookup())
                    .sortKeyPrefixExact(true)
                    .build();

            @Override
            public TypeOperatorDeclaration getTypeOperatorDeclaration(TypeOperators operators)
            {
                return declaration;
            }

            @Override
            public Object getObjectValue(Block block, int position)
            {
                return block.isNull(position) ? null : getLong(block, position);
            }
        };
        Type onlyFirstType = new AbstractLongType(new TypeDescriptor("only_first"))
        {
            private final TypeOperatorDeclaration declaration = TypeOperatorDeclaration.builder(long.class)
                    .addOperators(OnlyFirstPrefixOperators.class, lookup())
                    .sortKeyPrefixExact(true)
                    .build();

            @Override
            public TypeOperatorDeclaration getTypeOperatorDeclaration(TypeOperators operators)
            {
                return declaration;
            }

            @Override
            public Object getObjectValue(Block block, int position)
            {
                return block.isNull(position) ? null : getLong(block, position);
            }
        };

        for (Type type : List.of(onlyLastType, onlyFirstType)) {
            assertThat(typeOperators.isSortKeyPrefixSupported(type)).isTrue();
            MethodHandle last = typeOperators.getSortKeyPrefixOperator(type, ASC_NULLS_LAST, simpleConvention(FAIL_ON_NULL, NEVER_NULL));
            MethodHandle first = typeOperators.getSortKeyPrefixOperator(type, ASC_NULLS_FIRST, simpleConvention(FAIL_ON_NULL, NEVER_NULL));
            assertThat((long) last.invokeExact(42L)).isEqualTo(42L ^ Long.MIN_VALUE);
            assertThat((long) first.invokeExact(42L)).isEqualTo(42L ^ Long.MIN_VALUE);
        }
    }

    private static final class OnlyLastPrefixWithoutComparisonOperators
    {
        @ScalarOperator(SORT_KEY_PREFIX_UNORDERED_LAST)
        private static long sortKeyPrefix(long value)
        {
            return value ^ Long.MIN_VALUE;
        }
    }

    private static final class BothComparisonsOnlyLastPrefixOperators
    {
        @ScalarOperator(COMPARISON_UNORDERED_LAST)
        private static long compareLast(long left, long right)
        {
            return Long.compare(left, right);
        }

        @ScalarOperator(COMPARISON_UNORDERED_FIRST)
        private static long compareFirst(long left, long right)
        {
            return Long.compare(left, right);
        }

        @ScalarOperator(SORT_KEY_PREFIX_UNORDERED_LAST)
        private static long sortKeyPrefix(long value)
        {
            return value ^ Long.MIN_VALUE;
        }
    }

    private static final class BothComparisonsOnlyFirstPrefixOperators
    {
        @ScalarOperator(COMPARISON_UNORDERED_LAST)
        private static long compareLast(long left, long right)
        {
            return Long.compare(left, right);
        }

        @ScalarOperator(COMPARISON_UNORDERED_FIRST)
        private static long compareFirst(long left, long right)
        {
            return Long.compare(left, right);
        }

        @ScalarOperator(SORT_KEY_PREFIX_UNORDERED_FIRST)
        private static long sortKeyPrefix(long value)
        {
            return value ^ Long.MIN_VALUE;
        }
    }

    private static final class OnlyLastPrefixOperators
    {
        @ScalarOperator(COMPARISON_UNORDERED_LAST)
        private static long compare(long left, long right)
        {
            return Long.compare(left, right);
        }

        @ScalarOperator(SORT_KEY_PREFIX_UNORDERED_LAST)
        private static long sortKeyPrefix(long value)
        {
            return value ^ Long.MIN_VALUE;
        }
    }

    private static final class OnlyFirstPrefixOperators
    {
        @ScalarOperator(COMPARISON_UNORDERED_FIRST)
        private static long compare(long left, long right)
        {
            return Long.compare(left, right);
        }

        @ScalarOperator(SORT_KEY_PREFIX_UNORDERED_FIRST)
        private static long sortKeyPrefix(long value)
        {
            return value ^ Long.MIN_VALUE;
        }
    }
}
