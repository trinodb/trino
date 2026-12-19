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
package io.trino.operator.scalar;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.InternalFunctionDependencies;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.SqlScalarFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.scalar.annotations.ScalarFromAnnotationsParser;
import io.trino.spi.block.Block;
import io.trino.spi.block.BufferedArrayValueBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.expression.Constant;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.InvocationConvention.InvocationReturnConvention;
import io.trino.spi.function.PartialEvaluationContext;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeTemplate;
import io.trino.sql.gen.lambda.UnaryFunctionInterface;
import io.trino.type.LikeFunctions;
import io.trino.type.LikePattern;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.AnnotationEngineAssertions.assertHasNativeChoice;
import static io.trino.operator.scalar.RegexpFunctions.regexpFunctions;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.TypeTemplates.fromTypeDescriptor;
import static io.trino.spi.type.TypeTemplates.numericVariable;
import static io.trino.spi.type.TypeTemplates.type;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.LikeFunctions.LIKE_FUNCTION_NAME;
import static io.trino.type.LikePatternType.LIKE_PATTERN;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

final class TestBlockPositionScalarOverloads
{
    private static final TestingFunctionResolution RESOLUTION = new TestingFunctionResolution();
    private static final FunctionManager FUNCTION_MANAGER = RESOLUTION.getPlannerContext().getFunctionManager();

    @Test
    void testNativeBlockPositionChoicesRegistered()
            throws Throwable
    {
        TypeTemplate varcharX = type("varchar", numericVariable("x"));
        TypeTemplate varcharY = type("varchar", numericVariable("y"));
        TypeTemplate bigintTemplate = fromTypeDescriptor(BIGINT.getTypeDescriptor());
        TypeTemplate varbinaryTemplate = fromTypeDescriptor(VARBINARY.getTypeDescriptor());
        TypeTemplate likePatternTemplate = fromTypeDescriptor(LIKE_PATTERN.getTypeDescriptor());

        List<SqlScalarFunction> stringFunctions = ScalarFromAnnotationsParser.parseFunctionDefinitions(StringFunctions.class);
        assertHasNativeChoice(stringFunctions, "length", Optional.empty(), List.of(varcharX), List.of(VALUE_BLOCK_POSITION_NOT_NULL));
        assertHasNativeChoice(stringFunctions, "starts_with", Optional.empty(), List.of(varcharX, varcharY), List.of(VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL));
        assertHasNativeChoice(stringFunctions, "ends_with", Optional.empty(), List.of(varcharX, varcharY), List.of(VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL));
        assertHasNativeChoice(stringFunctions, "strpos", Optional.empty(), List.of(varcharX, varcharY), List.of(VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL));
        assertHasNativeChoice(stringFunctions, "strpos", Optional.empty(), List.of(varcharX, varcharY, bigintTemplate), List.of(VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL, NEVER_NULL));

        assertHasNativeChoice(
                ScalarFromAnnotationsParser.parseFunctionDefinitions(VarbinaryFunctions.class),
                "length",
                Optional.empty(),
                List.of(varbinaryTemplate),
                List.of(VALUE_BLOCK_POSITION_NOT_NULL));
        assertHasNativeChoice(
                ScalarFromAnnotationsParser.parseFunctionDefinitions(LikeFunctions.class),
                LIKE_FUNCTION_NAME,
                Optional.empty(),
                List.of(varcharX, likePatternTemplate),
                List.of(VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL));
        assertRegexpLikeUsesNativeBlockPositionChoice(VARCHAR, fromTypeDescriptor(VARCHAR.getTypeDescriptor()), utf8Slice("foo"));
        assertRegexpLikeUsesNativeBlockPositionChoice(createCharType(3), type("char", numericVariable("p")), utf8Slice("foo"));
    }

    @Test
    void testStringAndVarbinaryBlockPositionOverloadsWithNonZeroSliceAndRowOffsets()
            throws Throwable
    {
        VariableWidthBlock strings = (VariableWidthBlock) createStringsBlock("hello world", "héllo 🌍", "foo_bar_foo_baz", "aaa", "");
        VariableWidthBlock subSlicedStrings = createSubSlicedBlock("prefix_ignored", "hello world", "héllo 🌍", "foo_bar_foo_baz", "aaa", "");

        for (VariableWidthBlock block : List.of(strings, subSlicedStrings)) {
            assertStringOverloadsMatchPlain(block);
        }

        MethodHandle strpos3Block = resolveFunction("strpos", List.of(VARCHAR, VARCHAR, BIGINT), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL, NEVER_NULL);
        // Overlapping matches in both directions
        assertThat((long) strpos3Block.invokeExact((ValueBlock) subSlicedStrings, 3, utf8Slice("aa"), 2L)).isEqualTo(2L);
        assertThat((long) strpos3Block.invokeExact((ValueBlock) subSlicedStrings, 3, utf8Slice("aa"), -2L)).isEqualTo(1L);

        assertTrinoExceptionThrownBy(() -> {
            long _ = (long) strpos3Block.invokeExact((ValueBlock) subSlicedStrings, 2, utf8Slice("foo"), 0L);
        }).hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("'instance' must be a positive or negative number.");
    }

    private static void assertStringOverloadsMatchPlain(VariableWidthBlock block)
            throws Throwable
    {
        MethodHandle varcharLengthBlock = resolveFunction("length", List.of(VARCHAR), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL);
        MethodHandle varcharLengthPlain = resolveFunction("length", List.of(VARCHAR), FAIL_ON_NULL, NEVER_NULL);
        MethodHandle varbinaryLengthBlock = resolveFunction("length", List.of(VARBINARY), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL);
        MethodHandle varbinaryLengthPlain = resolveFunction("length", List.of(VARBINARY), FAIL_ON_NULL, NEVER_NULL);
        MethodHandle startsWithBlock = resolveFunction("starts_with", List.of(VARCHAR, VARCHAR), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);
        MethodHandle startsWithPlain = resolveFunction("starts_with", List.of(VARCHAR, VARCHAR), FAIL_ON_NULL, NEVER_NULL, NEVER_NULL);
        MethodHandle endsWithBlock = resolveFunction("ends_with", List.of(VARCHAR, VARCHAR), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);
        MethodHandle endsWithPlain = resolveFunction("ends_with", List.of(VARCHAR, VARCHAR), FAIL_ON_NULL, NEVER_NULL, NEVER_NULL);
        MethodHandle strpos2Block = resolveFunction("strpos", List.of(VARCHAR, VARCHAR), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);
        MethodHandle strpos2Plain = resolveFunction("strpos", List.of(VARCHAR, VARCHAR), FAIL_ON_NULL, NEVER_NULL, NEVER_NULL);
        MethodHandle strpos3Block = resolveFunction("strpos", List.of(VARCHAR, VARCHAR, BIGINT), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL, NEVER_NULL);
        MethodHandle strpos3Plain = resolveFunction("strpos", List.of(VARCHAR, VARCHAR, BIGINT), FAIL_ON_NULL, NEVER_NULL, NEVER_NULL, NEVER_NULL);
        MethodHandle likeBlock = resolveFunction(LIKE_FUNCTION_NAME, List.of(VARCHAR, LIKE_PATTERN), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);
        MethodHandle likePlain = resolveFunction(LIKE_FUNCTION_NAME, List.of(VARCHAR, LIKE_PATTERN), FAIL_ON_NULL, NEVER_NULL, NEVER_NULL);
        MethodHandle regexpLikeBlock = resolveFunction("regexp_like", List.of(VARCHAR, VARCHAR), FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL);
        MethodHandle regexpLikePlain = resolveFunction("regexp_like", List.of(VARCHAR, VARCHAR), FAIL_ON_NULL, NEVER_NULL, NEVER_NULL);

        // Anchored patterns ensure a missing byteArrayOffset() fails on the sub-sliced block
        LikePattern likePattern = LikePattern.compile("foo%baz", Optional.empty(), /* optimize */ false);
        Slice regexpPattern = utf8Slice("^foo_bar_foo_baz$");
        ResolvedFunction partialRegexpLike = RESOLUTION.resolveFunction("regexp_like", fromTypes(VARCHAR, VARCHAR))
                .withPartialEvaluation(ImmutableMap.of(1, new Constant(regexpPattern, VARCHAR)), ImmutableSet.of(), false);
        Regexp compiledRegexp = (Regexp) FUNCTION_MANAGER.requirePartialEvaluationState(partialRegexpLike);
        MethodHandle partialRegexpLikeBlock = FUNCTION_MANAGER.getScalarFunctionImplementation(
                partialRegexpLike,
                simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL)).getMethodHandle();
        MethodHandle partialRegexpLikePlain = FUNCTION_MANAGER.getScalarFunctionImplementation(
                partialRegexpLike,
                simpleConvention(FAIL_ON_NULL, NEVER_NULL)).getMethodHandle();

        for (int position = 0; position < block.getPositionCount(); position++) {
            Slice value = block.getSlice(position);

            assertThat((long) varcharLengthBlock.invokeExact((ValueBlock) block, position))
                    .isEqualTo((long) varcharLengthPlain.invokeExact(value));
            assertThat((long) varbinaryLengthBlock.invokeExact((ValueBlock) block, position))
                    .isEqualTo((long) varbinaryLengthPlain.invokeExact(value));

            for (Slice candidate : List.of(utf8Slice("hello"), utf8Slice("héllo"), utf8Slice("foo"), utf8Slice("aa"), utf8Slice("🌍"), utf8Slice("baz"), utf8Slice("missing"), utf8Slice(""))) {
                assertThat((boolean) startsWithBlock.invokeExact((ValueBlock) block, position, candidate))
                        .as("starts_with(row=%d, offset=%d, value=%s, candidate=%s)", position, value.byteArrayOffset(), value.toStringUtf8(), candidate.toStringUtf8())
                        .isEqualTo((boolean) startsWithPlain.invokeExact(value, candidate));
                assertThat((boolean) endsWithBlock.invokeExact((ValueBlock) block, position, candidate))
                        .as("ends_with(row=%d, offset=%d, value=%s, candidate=%s)", position, value.byteArrayOffset(), value.toStringUtf8(), candidate.toStringUtf8())
                        .isEqualTo((boolean) endsWithPlain.invokeExact(value, candidate));
                assertThat((long) strpos2Block.invokeExact((ValueBlock) block, position, candidate))
                        .as("strpos(row=%d, offset=%d, value=%s, candidate=%s)", position, value.byteArrayOffset(), value.toStringUtf8(), candidate.toStringUtf8())
                        .isEqualTo((long) strpos2Plain.invokeExact(value, candidate));
                for (long instance : List.of(1L, 2L, -1L, -2L, Long.MIN_VALUE)) {
                    assertThat((long) strpos3Block.invokeExact((ValueBlock) block, position, candidate, instance))
                            .as("strpos(row=%d, offset=%d, value=%s, candidate=%s, instance=%d)", position, value.byteArrayOffset(), value.toStringUtf8(), candidate.toStringUtf8(), instance)
                            .isEqualTo((long) strpos3Plain.invokeExact(value, candidate, instance));
                }
            }

            assertThat((boolean) likeBlock.invokeExact((ValueBlock) block, position, likePattern))
                    .isEqualTo((boolean) likePlain.invokeExact(value, likePattern));
            assertThat((boolean) regexpLikeBlock.invokeExact((ValueBlock) block, position, regexpPattern))
                    .isEqualTo((boolean) regexpLikePlain.invokeExact(value, regexpPattern));
            assertThat((boolean) partialRegexpLikeBlock.invokeExact(compiledRegexp, (ValueBlock) block, position))
                    .isEqualTo((boolean) partialRegexpLikePlain.invokeExact(compiledRegexp, value));
        }

        // Explicitly verify non-zero position multi-byte varbinary length (11 bytes vs 7 code points) and starts_with
        assertThat((long) varcharLengthBlock.invokeExact((ValueBlock) block, 1)).isEqualTo(7L);
        assertThat((long) varbinaryLengthBlock.invokeExact((ValueBlock) block, 1)).isEqualTo(11L);
        assertThat((boolean) startsWithBlock.invokeExact((ValueBlock) block, 2, utf8Slice("foo_bar"))).isTrue();
        assertThat((boolean) likeBlock.invokeExact((ValueBlock) block, 2, likePattern)).isTrue();
        assertThat((boolean) regexpLikeBlock.invokeExact((ValueBlock) block, 2, regexpPattern)).isTrue();
        assertThat((boolean) partialRegexpLikeBlock.invokeExact(compiledRegexp, (ValueBlock) block, 2)).isTrue();
    }

    /**
     * Builds a {@link VariableWidthBlock} whose backing {@link Slice} starts at a non-zero offset
     * into its underlying {@code byte[]} and is then sliced as a region with a non-zero row offset.
     */
    private static VariableWidthBlock createSubSlicedBlock(String skippedLeadingRow, String... values)
    {
        String[] allValues = new String[values.length + 1];
        allValues[0] = skippedLeadingRow;
        System.arraycopy(values, 0, allValues, 1, values.length);

        int[] offsets = new int[allValues.length + 1];
        int totalLength = 0;
        for (int index = 0; index < allValues.length; index++) {
            totalLength += allValues[index].getBytes(UTF_8).length;
            offsets[index + 1] = totalLength;
        }

        int backingArrayPrefix = 3;
        byte[] backingArray = new byte[backingArrayPrefix + totalLength + 3];
        int writeOffset = backingArrayPrefix;
        for (String value : allValues) {
            byte[] utf8 = value.getBytes(UTF_8);
            System.arraycopy(utf8, 0, backingArray, writeOffset, utf8.length);
            writeOffset += utf8.length;
        }

        Slice subSlice = Slices.wrappedBuffer(backingArray, backingArrayPrefix, totalLength);
        VariableWidthBlock fullBlock = new VariableWidthBlock(allValues.length, subSlice, offsets, Optional.empty());
        return fullBlock.getRegion(1, values.length);
    }

    private static MethodHandle resolveFunction(String name, List<Type> types, InvocationReturnConvention returnConvention, InvocationArgumentConvention... argumentConventions)
    {
        return FUNCTION_MANAGER.getScalarFunctionImplementation(RESOLUTION.resolveFunction(name, fromTypes(types)), simpleConvention(returnConvention, argumentConventions)).getMethodHandle();
    }

    private static void assertRegexpLikeUsesNativeBlockPositionChoice(Type patternType, TypeTemplate patternTemplate, Slice pattern)
            throws Throwable
    {
        AtomicInteger blockPositionCalls = new AtomicInteger();
        Regexp regexp = new RecordingBlockPositionRegexp(blockPositionCalls);
        BoundSignature boundSignature = new BoundSignature(builtinFunctionName("regexp_like"), BOOLEAN, ImmutableList.of(VARCHAR, patternType));
        SqlScalarFunction regexpLike = Arrays.stream(regexpFunctions(_ -> regexp, false))
                .filter(function -> function.getFunctionMetadata().getCanonicalName().equals("regexp_like"))
                .filter(function -> function.getFunctionMetadata().getSignature().getArgumentTypes().get(1).equals(patternTemplate))
                .findFirst()
                .orElseThrow();
        SpecializedSqlScalarFunction specialized = regexpLike.specialize(
                boundSignature,
                new InternalFunctionDependencies((_, _) -> {
                    throw new AssertionError("Unexpected function dependency");
                }, ImmutableMap.of(), ImmutableList.of()));

        VariableWidthBlock block = (VariableWidthBlock) createStringsBlock("foo");

        MethodHandle plainBlock = specialized.getScalarFunctionImplementation(
                simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, NEVER_NULL)).getMethodHandle();
        assertThat((boolean) plainBlock.invokeExact((ValueBlock) block, 0, pattern)).isTrue();
        assertThat(blockPositionCalls.get()).isEqualTo(1);

        PartialEvaluationResult.PartiallyEvaluated partial = (PartialEvaluationResult.PartiallyEvaluated) specialized.partiallyEvaluate(
                        new PartialEvaluationContext(ImmutableList.of(Optional.empty(), Optional.of(new Constant(pattern, patternType)))))
                .orElseThrow();
        MethodHandle partialBlock = specialized.getPartiallyEvaluatedScalarFunctionImplementation(
                partial.constantPositions(),
                simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL)).getMethodHandle();
        assertThat((boolean) partialBlock.invokeExact((Regexp) partial.state(), (ValueBlock) block, 0)).isTrue();
        assertThat(blockPositionCalls.get()).isEqualTo(2);
    }

    private static final class RecordingBlockPositionRegexp
            implements Regexp
    {
        private final AtomicInteger blockPositionCalls;

        private RecordingBlockPositionRegexp(AtomicInteger blockPositionCalls)
        {
            this.blockPositionCalls = blockPositionCalls;
        }

        @Override
        public boolean like(Slice source)
        {
            throw new AssertionError("Expected native block-position choice instead of Slice fallback");
        }

        @Override
        public boolean like(VariableWidthBlock block, int position)
        {
            blockPositionCalls.incrementAndGet();
            return true;
        }

        @Override
        public Slice replace(Slice source, Slice replacement)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Slice replace(Slice source, UnaryFunctionInterface replacer, BufferedArrayValueBuilder arrayValueBuilder)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Block extractAll(Slice source, long group)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Slice extract(Slice source, long group)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Block split(Slice source)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long position(Slice source, long start, long occurrence)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long count(Slice source)
        {
            throw new UnsupportedOperationException();
        }
    }
}
