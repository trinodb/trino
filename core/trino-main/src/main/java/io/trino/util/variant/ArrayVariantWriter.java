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
package io.trino.util.variant;

import io.trino.spi.block.Block;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Metadata;

import static io.trino.spi.type.TypeUtils.readNativeValue;

record ArrayVariantWriter(ArrayType type, VariantWriter elementWriter)
        implements VariantWriter
{
    @Override
    public PlannedValue plan(Metadata.Builder metadataBuilder, Object value, int depth)
    {
        if (value == null) {
            return NullPlannedValue.NULL_PLANNED_VALUE;
        }

        Type elementType = type.getElementType();
        Block array = (Block) value;
        PlannedValue[] planned = new PlannedValue[array.getPositionCount()];
        for (int position = 0; position < array.getPositionCount(); position++) {
            planned[position] = elementWriter.plan(metadataBuilder, readNativeValue(elementType, array, position), depth + 1);
        }
        return new PlannedArrayValue(planned);
    }
}
