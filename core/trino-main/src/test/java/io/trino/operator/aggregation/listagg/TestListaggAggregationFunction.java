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
package io.trino.operator.aggregation.listagg;

import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.sql.analyzer.TypeDescriptorProvider;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.aggregation.AggregationTestUtils.assertAggregation;
import static io.trino.spi.StandardErrorCode.EXCEEDED_FUNCTION_MEMORY_LIMIT;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestListaggAggregationFunction
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();

    @Test
    public void testInputEmptyState()
    {
        var state = new SingleListaggAggregationState();

        String s = "value1";
        ValueBlock value = createStringsBlock(s);
        Slice separator = utf8Slice(",");
        Slice overflowFiller = utf8Slice("...");
        ListaggAggregationFunction.input(
                state,
                value,
                0,
                separator,
                false,
                overflowFiller,
                true);

        VariableWidthBlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, 1);
        state.write(blockBuilder);
        String result = VARCHAR.getSlice(blockBuilder.build(), 0).toString(StandardCharsets.UTF_8);
        assertThat(result).isEqualTo(s);
    }

    @Test
    public void testInputOverflowOverflowFillerTooLong()
    {
        String overflowFillerTooLong = ".".repeat(65_537);

        var state = new SingleListaggAggregationState();

        assertThatThrownBy(() -> ListaggAggregationFunction.input(
                state,
                createStringsBlock("value1"),
                0,
                utf8Slice(","),
                false,
                utf8Slice(overflowFillerTooLong),
                false))
                .isInstanceOf(TrinoException.class)
                .matches(throwable -> ((TrinoException) throwable).getErrorCode() == INVALID_FUNCTION_ARGUMENT.toErrorCode());
    }

    @Test
    public void testOutputStateSingleValue()
    {
        var values = List.of("value1");
        var state = createListaggAggregationState(",", true, "...", false, values);
        assertThat(getOutputStateOnlyValue(state, 1024)).isEqualTo("value1");
    }

    @Test
    public void testOutputStateWithOverflowError()
    {
        var values = List.of("overflowvalue1", "overflowvalue2");
        var state = createListaggAggregationState("", true, "...", false, values);
        state.setMaxOutputLength(20);

        assertThatThrownBy(() -> state.write(VARCHAR.createBlockBuilder(null, 1)))
                .isInstanceOf(TrinoException.class)
                .matches(throwable -> ((TrinoException) throwable).getErrorCode() == EXCEEDED_FUNCTION_MEMORY_LIMIT.toErrorCode());
    }

    @Test
    public void testOutputStateWithEmptyValues()
    {
        var values = List.of("trino", "", "", "", "");
        var state = createListaggAggregationState(",", true, "...", false, values);
        assertThat(getOutputStateOnlyValue(state, 12)).isEqualTo("trino,,,,");
    }

    @Test
    public void testOutputStateWithEmptyDelimiter()
    {
        var values = List.of("value1", "value2");
        var state = createListaggAggregationState("", true, "...", false, values);
        assertThat(getOutputStateOnlyValue(state, 12)).isEqualTo("value1value2");
    }

    @Test
    public void testOutputStateWithSeparatorSpecialUnicodeCharacter()
    {
        var values = List.of("Trino", "SQL", "on", "everything");
        var state = createListaggAggregationState("♥", true, "...", false, values);
        assertThat(getOutputStateOnlyValue(state, 29)).isEqualTo("Trino♥SQL♥on♥everything");
    }

    @Test
    public void testOutputTruncatedStateFirstValueTooBigWithoutIndicationCount()
    {
        var values = List.of("value1", "value2");
        var state = createListaggAggregationState(",", false, "...", false, values);

        assertThat(getOutputStateOnlyValue(state, 5)).isEqualTo("...");
    }

    @Test
    public void testOutputTruncatedStateLastDelimiterOmitted()
    {
        var values = List.of("value1", "value2", "value3");
        var state = createListaggAggregationState("###", false, "...", false, values);
        assertThat(getOutputStateOnlyValue(state, 18)).isEqualTo("value1###value2###...");
        assertThat(getOutputStateOnlyValue(state, 19)).isEqualTo("value1###value2###...");
        assertThat(getOutputStateOnlyValue(state, 20)).isEqualTo("value1###value2###...");
        assertThat(getOutputStateOnlyValue(state, 21)).isEqualTo("value1###value2###...");
        assertThat(getOutputStateOnlyValue(state, 22)).isEqualTo("value1###value2###...");
    }

    @Test
    public void testOutputTruncatedStateWithoutIndicationCount()
    {
        var values = List.of("value1", "value2");
        var state = createListaggAggregationState(",", false, "...", false, values);
        assertThat(getOutputStateOnlyValue(state, 9)).isEqualTo("value1,...");
        assertThat(getOutputStateOnlyValue(state, 10)).isEqualTo("value1,...");
        assertThat(getOutputStateOnlyValue(state, 11)).isEqualTo("value1,...");
        assertThat(getOutputStateOnlyValue(state, 12)).isEqualTo("value1,...");
        assertThat(getOutputStateOnlyValue(state, 13)).isEqualTo("value1,value2");
    }

    @Test
    public void testOutputTruncatedStateWithIndicationCount()
    {
        var values = List.of("string1", "string2");
        var state = createListaggAggregationState(",", false, "...", true, values);
        assertThat(getOutputStateOnlyValue(state, 12)).isEqualTo("string1,...(1)");
        assertThat(getOutputStateOnlyValue(state, 13)).isEqualTo("string1,...(1)");
        assertThat(getOutputStateOnlyValue(state, 14)).isEqualTo("string1,...(1)");
    }

    @Test
    public void testOutputTruncatedStateWithIndicationCountAlphabet()
    {
        var values = List.of("a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r", "s", "t", "u", "v", "x", "y", "z");
        var state = createListaggAggregationState(",", false, "...", true, values);
        assertThat(getOutputStateOnlyValue(state, 13)).isEqualTo("a,b,c,d,e,f,g,...(18)");
        assertThat(getOutputStateOnlyValue(state, 14)).isEqualTo("a,b,c,d,e,f,g,...(18)");
        assertThat(getOutputStateOnlyValue(state, 15)).isEqualTo("a,b,c,d,e,f,g,h,...(17)");
        assertThat(getOutputStateOnlyValue(state, 16)).isEqualTo("a,b,c,d,e,f,g,h,...(17)");
        assertThat(getOutputStateOnlyValue(state, 17)).isEqualTo("a,b,c,d,e,f,g,h,i,...(16)");
        assertThat(getOutputStateOnlyValue(state, 18)).isEqualTo("a,b,c,d,e,f,g,h,i,...(16)");
        assertThat(getOutputStateOnlyValue(state, 19)).isEqualTo("a,b,c,d,e,f,g,h,i,j,...(15)");
        assertThat(getOutputStateOnlyValue(state, 20)).isEqualTo("a,b,c,d,e,f,g,h,i,j,...(15)");
        assertThat(getOutputStateOnlyValue(state, 21)).isEqualTo("a,b,c,d,e,f,g,h,i,j,k,...(14)");
    }

    @Test
    public void testOutputTruncatedStateWithIndicationCountComplexSeparator()
    {
        var values = List.of("a", "b", "c", "dd", "e", "f", "g", "h", "i", "j", "k", "l");
        var state = createListaggAggregationState("###", false, "...", true, values);

        assertThat(getOutputStateOnlyValue(state, 100)).isEqualTo("a###b###c###dd###e###f###g###h###i###j###k###l");
        assertThat(getOutputStateOnlyValue(state, 15)).isEqualTo("a###b###c###dd###...(8)");
        assertThat(getOutputStateOnlyValue(state, 16)).isEqualTo("a###b###c###dd###...(8)");
        assertThat(getOutputStateOnlyValue(state, 17)).isEqualTo("a###b###c###dd###...(8)");
        assertThat(getOutputStateOnlyValue(state, 18)).isEqualTo("a###b###c###dd###e###...(7)");
        assertThat(getOutputStateOnlyValue(state, 19)).isEqualTo("a###b###c###dd###e###...(7)");
        assertThat(getOutputStateOnlyValue(state, 20)).isEqualTo("a###b###c###dd###e###...(7)");
        assertThat(getOutputStateOnlyValue(state, 21)).isEqualTo("a###b###c###dd###e###...(7)");
    }

    @Test
    public void testCopyIsIndependent()
    {
        String value = "x".repeat(128);
        ValueBlock valueBlock = createStringsBlock(value);
        int maxOutputLength = 16 * 1024;

        // an ordered window copies its empty initial state and replays the frame into the copy
        var empty = createListaggAggregationState(",", true, "...", false, List.of());
        long emptySize = empty.getEstimatedSize();
        var emptyCopy = (SingleListaggAggregationState) empty.copy();
        emptyCopy.add(valueBlock, 0);
        assertThat(empty.getEstimatedSize()).isEqualTo(emptySize);

        var original = createListaggAggregationState(",", true, "...", false, List.of(value));
        long originalSize = original.getEstimatedSize();
        var copy = (SingleListaggAggregationState) original.copy();
        // 100 values of 128 bytes overflow the first storage chunk, which is sized for 32 values
        for (int i = 0; i < 100; i++) {
            copy.add(valueBlock, 0);
        }

        assertThat(original.getEstimatedSize()).isEqualTo(originalSize);
        assertThat(getOutputStateOnlyValue(original, maxOutputLength)).isEqualTo(value);
        assertThat(getOutputStateOnlyValue(copy, maxOutputLength)).isEqualTo(String.join(",", nCopies(101, value)));
    }

    @Test
    public void testExecute()
    {
        List<TypeDescriptorProvider> parameterTypes = fromTypes(VARCHAR, VARCHAR, BOOLEAN, VARCHAR, BOOLEAN);
        assertAggregation(
                FUNCTION_RESOLUTION,
                "listagg",
                parameterTypes,
                null,
                createStringsBlock(null, null, null),
                createStringsBlock(",", ",", ","),
                createBooleansBlock(false, false, false),
                createStringsBlock("", "", ""),
                createBooleansBlock(false, false, false));
        assertAggregation(
                FUNCTION_RESOLUTION,
                "listagg",
                parameterTypes,
                "a,c",
                createStringsBlock("a", null, "c"),
                createStringsBlock(",", ",", ","),
                createBooleansBlock(false, false, false),
                createStringsBlock("", "", ""),
                createBooleansBlock(false, false, false));
    }

    @Test
    public void testOutputBufferMemory()
    {
        String largeValue = "x".repeat(100_000);
        var state = new GroupListaggAggregationState();
        state.ensureCapacity(2);
        state.initialize(utf8Slice(","), true, utf8Slice("..."), false);
        state.setGroupId(0);
        state.add(createStringsBlock(largeValue), 0);
        state.setGroupId(1);
        state.add(createStringsBlock("y"), 0);

        // the buffer that assembles a group's result stays allocated for the next group
        DynamicSliceOutput expectedBuffer = new DynamicSliceOutput(0);
        long emptyBufferSize = expectedBuffer.getRetainedSize();
        expectedBuffer.writeBytes(utf8Slice(largeValue));
        long sizeBeforeOutput = state.getEstimatedSize();
        state.setGroupId(0);
        state.write(VARCHAR.createBlockBuilder(null, 1, largeValue.length()));
        assertThat(state.getEstimatedSize()).isEqualTo(sizeBeforeOutput + expectedBuffer.getRetainedSize() - emptyBufferSize);

        // a smaller result reuses the buffer, so it is charged once
        long sizeAfterLargeOutput = state.getEstimatedSize();
        state.setGroupId(1);
        state.write(VARCHAR.createBlockBuilder(null, 1, 1));
        assertThat(state.getEstimatedSize()).isEqualTo(sizeAfterLargeOutput);
    }

    private static String getOutputStateOnlyValue(SingleListaggAggregationState state, int maxOutputLengthInBytes)
    {
        VariableWidthBlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, 1, maxOutputLengthInBytes + 20);
        state.setMaxOutputLength(maxOutputLengthInBytes);
        state.write(blockBuilder);
        return VARCHAR.getSlice(blockBuilder.build(), 0).toStringUtf8();
    }

    private static SingleListaggAggregationState createListaggAggregationState(String separator, boolean overflowError, String overflowFiller, boolean showOverflowEntryCount, List<String> values)
    {
        var state = new SingleListaggAggregationState();
        state.initialize(utf8Slice(separator), overflowError, utf8Slice(overflowFiller), showOverflowEntryCount);
        for (String value : values) {
            state.add(createStringsBlock(value), 0);
        }
        return state;
    }
}
