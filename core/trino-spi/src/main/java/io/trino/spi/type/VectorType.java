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

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.TypeParameter.numericParameter;
import static io.trino.spi.type.TypeParameter.typeParameter;
import static java.lang.Double.doubleToRawLongBits;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/// SQL:202y `vector(dimension, coordinate_type)`.
///
/// Stack representation is a [Slice] of `dimension` packed little-endian coordinates.
/// A coordinate is never null. Floating point coordinates are finite and `-0.0` is
/// stored as `0.0`, so equal vectors have identical bytes.
public final class VectorType
        extends AbstractVariableWidthType
{
    public static final String NAME = "vector";

    private static final TypeOperatorDeclaration TYPE_OPERATOR_DECLARATION = TypeOperatorDeclaration.builder(Slice.class)
            .addOperators(DEFAULT_READ_OPERATORS)
            .addOperators(DEFAULT_COMPARABLE_OPERATORS)
            .build();

    private final int dimension;
    private final Type coordinateType;
    private final int coordinateWidth;
    private final int byteSize;

    public VectorType(int dimension, Type coordinateType)
    {
        super(new TypeDescriptor(NAME, numericParameter(dimension), typeParameter(coordinateType.getTypeDescriptor())), Slice.class);
        if (dimension < 1) {
            throw new IllegalArgumentException("Vector dimension must be positive: " + dimension);
        }
        this.dimension = dimension;
        this.coordinateType = requireNonNull(coordinateType, "coordinateType is null");
        this.coordinateWidth = coordinateWidth(coordinateType);
        if (dimension > Integer.MAX_VALUE / coordinateWidth) {
            throw new IllegalArgumentException("Vector is too large: " + dimension + " coordinates of " + coordinateType);
        }
        this.byteSize = dimension * coordinateWidth;
    }

    private static int coordinateWidth(Type type)
    {
        return switch (type) {
            case TinyintType _ -> Byte.BYTES;
            case SmallintType _ -> Short.BYTES;
            case IntegerType _, RealType _ -> Integer.BYTES;
            case BigintType _, DoubleType _ -> Long.BYTES;
            case DecimalType decimalType -> decimalType.isShort() ? Long.BYTES : Int128.SIZE;
            default -> throw new IllegalArgumentException("Vector coordinate type must be numeric: " + type);
        };
    }

    public int getDimension()
    {
        return dimension;
    }

    public Type getCoordinateType()
    {
        return coordinateType;
    }

    /// Size in bytes of one coordinate.
    public int getCoordinateWidth()
    {
        return coordinateWidth;
    }

    @Override
    public String getDisplayName()
    {
        return NAME + "(" + dimension + ", " + coordinateType.getDisplayName() + ")";
    }

    @Override
    public List<Type> getTypeParameters()
    {
        return List.of(coordinateType);
    }

    @Override
    public boolean isComparable()
    {
        return true;
    }

    @Override
    public TypeOperatorDeclaration getTypeOperatorDeclaration(TypeOperators typeOperators)
    {
        return TYPE_OPERATOR_DECLARATION;
    }

    @Override
    public Object getObjectValue(Block block, int position)
    {
        if (block.isNull(position)) {
            return null;
        }
        Slice slice = getSlice(block, position);
        List<Object> coordinates = new ArrayList<>(dimension);
        for (int i = 0; i < dimension; i++) {
            coordinates.add(getCoordinateObject(slice, i));
        }
        return Collections.unmodifiableList(coordinates);
    }

    private Object getCoordinateObject(Slice slice, int index)
    {
        int offset = index * coordinateWidth;
        return switch (coordinateType) {
            case TinyintType _ -> slice.getByte(offset);
            case SmallintType _ -> slice.getShort(offset);
            case IntegerType _ -> slice.getInt(offset);
            case BigintType _ -> slice.getLong(offset);
            case RealType _ -> slice.getFloat(offset);
            case DoubleType _ -> slice.getDouble(offset);
            case DecimalType decimalType when decimalType.isShort() -> SqlDecimal.of(slice.getLong(offset), decimalType.getPrecision(), decimalType.getScale());
            case DecimalType decimalType -> new SqlDecimal(
                    Int128.valueOf(slice.getLong(offset + Long.BYTES), slice.getLong(offset)).toBigInteger(),
                    decimalType.getPrecision(),
                    decimalType.getScale());
            default -> throw new IllegalStateException("Unexpected coordinate type: " + coordinateType);
        };
    }

    /// Packs a block of `dimension` non-null coordinates into the vector representation.
    public Slice pack(Block coordinates)
    {
        if (coordinates.getPositionCount() != dimension) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Expected %s coordinates for %s, got %s", dimension, getDisplayName(), coordinates.getPositionCount()));
        }
        Slice slice = Slices.allocate(byteSize);
        for (int i = 0; i < dimension; i++) {
            if (coordinates.isNull(i)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Vector coordinate must not be null: %s", getDisplayName()));
            }
            int offset = i * coordinateWidth;
            switch (coordinateType) {
                case TinyintType type -> slice.setByte(offset, type.getByte(coordinates, i));
                case SmallintType type -> slice.setShort(offset, type.getShort(coordinates, i));
                case IntegerType type -> slice.setInt(offset, type.getInt(coordinates, i));
                case BigintType type -> slice.setLong(offset, type.getLong(coordinates, i));
                case RealType type -> slice.setFloat(offset, type.getFloat(coordinates, i));
                case DoubleType type -> slice.setDouble(offset, type.getDouble(coordinates, i));
                case DecimalType type when type.isShort() -> slice.setLong(offset, type.getLong(coordinates, i));
                case DecimalType type -> {
                    Int128 value = (Int128) type.getObject(coordinates, i);
                    slice.setLong(offset, value.getLow());
                    slice.setLong(offset + Long.BYTES, value.getHigh());
                }
                default -> throw new IllegalStateException("Unexpected coordinate type: " + coordinateType);
            }
        }
        return normalize(slice);
    }

    @Override
    public Slice getSlice(Block block, int position)
    {
        VariableWidthBlock valueBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
        return valueBlock.getSlice(block.getUnderlyingValuePosition(position));
    }

    @Override
    public void writeSlice(BlockBuilder blockBuilder, Slice value)
    {
        writeSlice(blockBuilder, value, 0, value.length());
    }

    @Override
    public void writeSlice(BlockBuilder blockBuilder, Slice value, int offset, int length)
    {
        if (length != byteSize) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Expected %s bytes for %s, got %s", byteSize, getDisplayName(), length));
        }
        Slice normalized = normalize(value.slice(offset, length));
        ((VariableWidthBlockBuilder) blockBuilder).writeEntry(normalized, 0, normalized.length());
    }

    // reject non-finite values and replace -0.0 with 0.0
    private Slice normalize(Slice slice)
    {
        Slice result = slice;
        if (coordinateType instanceof RealType) {
            for (int offset = 0; offset < byteSize; offset += Float.BYTES) {
                float value = result.getFloat(offset);
                checkFinite(Float.isFinite(value));
                if (floatToRawIntBits(value) == floatToRawIntBits(-0.0f)) {
                    result = copyOnce(result, slice);
                    result.setFloat(offset, 0.0f);
                }
            }
        }
        else if (coordinateType instanceof DoubleType) {
            for (int offset = 0; offset < byteSize; offset += Double.BYTES) {
                double value = result.getDouble(offset);
                checkFinite(Double.isFinite(value));
                if (doubleToRawLongBits(value) == doubleToRawLongBits(-0.0)) {
                    result = copyOnce(result, slice);
                    result.setDouble(offset, 0.0);
                }
            }
        }
        return result;
    }

    private static Slice copyOnce(Slice current, Slice original)
    {
        return current == original ? original.copy() : current;
    }

    private void checkFinite(boolean finite)
    {
        if (!finite) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Vector coordinate must be finite: %s", getDisplayName()));
        }
    }
}
