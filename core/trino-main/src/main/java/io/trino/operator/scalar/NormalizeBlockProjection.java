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

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthBuffer;
import io.trino.operator.scalar.BlockProjectionUtil.VariableWidthInput;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.SelectedPositions;

import java.text.Normalizer;

import static io.airlift.slice.SliceUtf8.isAscii;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.scalar.BlockProjectionUtil.constantSlice;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.operator.scalar.StringFunctions.parseNormalizationForm;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.type.VarcharType.VARCHAR;

final class NormalizeBlockProjection
{
    private NormalizeBlockProjection() {}

    public static Block project(SelectedPositions selectedPositions, Block column, Block forms)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column) || isNullRun(forms)) {
            return RunLengthEncodedBlock.create(VARCHAR, null, positionCount);
        }

        VariableWidthInput input = VariableWidthInput.from(column);
        byte[] bytes = input.bytes();

        Slice constantFormSlice = constantSlice(forms);
        // Parse the constant form lazily on the first non-null selected row so all-null selections do not fail
        Normalizer.Form parsedConstantForm = null;
        Normalizer.Form[] rowForms = null;

        int[] valuePositions = new int[positionCount];
        boolean[] nonAsciiValues = null;
        long[] resultIsValid = input.valueIsValid() == null ? null : allocateWords(positionCount, true);
        boolean nullified = false;
        long inputLength = 0;

        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = input.valuePosition(column, position);
            valuePositions[index] = valuePosition;
            if (input.isNull(valuePosition)) {
                clear(resultIsValid, 0, index);
                continue;
            }
            if (constantFormSlice == null && forms.isNull(position)) {
                if (resultIsValid == null) {
                    resultIsValid = allocateWords(positionCount, true);
                }
                clear(resultIsValid, 0, index);
                nullified = true;
                continue;
            }

            if (constantFormSlice != null) {
                if (parsedConstantForm == null) {
                    parsedConstantForm = parseNormalizationForm(constantFormSlice);
                }
            }
            else {
                Normalizer.Form rowForm = parseNormalizationForm(VARCHAR.getSlice(forms, position));
                if (rowForms == null) {
                    rowForms = new Normalizer.Form[positionCount];
                }
                rowForms[index] = rowForm;
            }

            int start = input.start(valuePosition);
            int length = input.length(valuePosition);
            inputLength += length;
            if (!isAscii(bytes, start, length)) {
                if (nonAsciiValues == null) {
                    nonAsciiValues = new boolean[positionCount];
                }
                nonAsciiValues[index] = true;
            }
        }

        // Pure ASCII values are already normalized in all Unicode normalization forms
        if (nonAsciiValues == null && !nullified) {
            return selectedPositions.select(column);
        }

        VariableWidthBuffer buffer = new VariableWidthBuffer(positionCount, inputLength);
        for (int index = 0; index < positionCount; index++) {
            if (resultIsValid == null || isSet(resultIsValid, 0, index)) {
                int valuePosition = valuePositions[index];
                int valueStart = input.start(valuePosition);
                int valueLength = input.length(valuePosition);
                if (nonAsciiValues != null && nonAsciiValues[index]) {
                    Normalizer.Form targetForm = parsedConstantForm != null ? parsedConstantForm : rowForms[index];
                    buffer.appendSlice(utf8Slice(Normalizer.normalize(Slices.wrappedBuffer(bytes, valueStart, valueLength).toStringUtf8(), targetForm)));
                }
                else {
                    buffer.appendBytes(bytes, valueStart, valueLength);
                }
            }
            buffer.finishEntry();
        }
        return buffer.build(resultIsValid);
    }
}
