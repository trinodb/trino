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
package io.trino.plugin.iceberg.aggregation;

import com.google.common.math.LongMath;
import io.airlift.slice.Slice;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.Fixed12Block;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.StandardTypes;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.hll.HllUnion;
import org.apache.datasketches.hll.TgtHllType;

import static io.trino.plugin.iceberg.util.Timestamps.timestampToNanos;
import static io.trino.plugin.iceberg.util.Timestamps.timestampTzToMicros;
import static io.trino.plugin.iceberg.util.Timestamps.timestampTzToNanos;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static java.lang.Double.doubleToRawLongBits;
import static java.lang.Math.toIntExact;
import static java.math.RoundingMode.UNNECESSARY;

/**
 * HLL counterpart of {@link IcebergThetaSketchForStats}, fed with the same Iceberg single-value serialization.
 */
@AggregationFunction(value = IcebergHllSketchForStats.NAME, hidden = true)
public final class IcebergHllSketchForStats
{
    private IcebergHllSketchForStats() {}

    public static final String NAME = "$iceberg_hll_stat";

    static final int LG_K = HllSketch.DEFAULT_LG_K;
    // Faster to update than the default HLL_4
    static final TgtHllType HLL_TYPE = TgtHllType.HLL_8;

    private static final byte[] TRUE_BYTES = {1};
    private static final byte[] FALSE_BYTES = {0};

    @InputFunction
    public static void inputUnknown(@AggregationState HllSketchState state, @BlockPosition @SqlType("unknown") ValueBlock block, @BlockIndex int position)
    {
        // unknown type is always NULL
    }

    @InputFunction
    public static void inputBigint(@AggregationState HllSketchState state, @SqlType(StandardTypes.BIGINT) long value)
    {
        getOrCreateSketch(state).update(value);
    }

    @InputFunction
    public static void inputInteger(@AggregationState HllSketchState state, @SqlType(StandardTypes.INTEGER) long value)
    {
        getOrCreateSketch(state).update(new int[] {toIntExact(value)});
    }

    @InputFunction
    public static void inputDate(@AggregationState HllSketchState state, @SqlType(StandardTypes.DATE) long value)
    {
        getOrCreateSketch(state).update(new int[] {toIntExact(value)});
    }

    @InputFunction
    public static void inputReal(@AggregationState HllSketchState state, @SqlType(StandardTypes.REAL) long value)
    {
        getOrCreateSketch(state).update(new int[] {toIntExact(value)});
    }

    @InputFunction
    public static void inputDouble(@AggregationState HllSketchState state, @SqlType(StandardTypes.DOUBLE) double value)
    {
        getOrCreateSketch(state).update(doubleToRawLongBits(value));
    }

    @InputFunction
    public static void inputBoolean(@AggregationState HllSketchState state, @SqlType(StandardTypes.BOOLEAN) boolean value)
    {
        getOrCreateSketch(state).update(value ? TRUE_BYTES : FALSE_BYTES);
    }

    @InputFunction
    @LiteralParameters("x")
    public static void inputVarchar(
            @AggregationState HllSketchState state,
            @BlockPosition @SqlType(value = "varchar(x)", nativeContainerType = Slice.class) VariableWidthBlock block,
            @BlockIndex int position)
    {
        getOrCreateSketch(state).update(block.getRawSlice().toByteBuffer(block.getRawSliceOffset(position), block.getSliceLength(position)));
    }

    @InputFunction
    public static void inputVarbinary(
            @AggregationState HllSketchState state,
            @BlockPosition @SqlType(value = StandardTypes.VARBINARY, nativeContainerType = Slice.class) VariableWidthBlock block,
            @BlockIndex int position)
    {
        getOrCreateSketch(state).update(block.getRawSlice().toByteBuffer(block.getRawSliceOffset(position), block.getSliceLength(position)));
    }

    @InputFunction
    public static void inputUuid(@AggregationState HllSketchState state, @SqlType(StandardTypes.UUID) Slice value)
    {
        getOrCreateSketch(state).update(value.toByteBuffer());
    }

    @InputFunction
    public static void inputTime(@AggregationState HllSketchState state, @SqlType("time(6)") long value)
    {
        getOrCreateSketch(state).update(LongMath.divide(value, PICOSECONDS_PER_MICROSECOND, UNNECESSARY));
    }

    @InputFunction
    public static void inputTimestamp(@AggregationState HllSketchState state, @SqlType("timestamp(6)") long value)
    {
        getOrCreateSketch(state).update(value);
    }

    @InputFunction
    public static void inputTimestampWithTimeZone(
            @AggregationState HllSketchState state,
            @BlockPosition @SqlType(value = "timestamp(6) with time zone", nativeContainerType = LongTimestampWithTimeZone.class) Fixed12Block block,
            @BlockIndex int position)
    {
        getOrCreateSketch(state).update(timestampTzToMicros(unpackMillisUtc(block.getFixed12First(position)), block.getFixed12Second(position)));
    }

    @InputFunction
    public static void inputTimestampNanos(
            @AggregationState HllSketchState state,
            @BlockPosition @SqlType(value = "timestamp(9)", nativeContainerType = LongTimestamp.class) Fixed12Block block,
            @BlockIndex int position)
    {
        getOrCreateSketch(state).update(timestampToNanos(block.getFixed12First(position), block.getFixed12Second(position)));
    }

    @InputFunction
    public static void inputTimestampWithTimeZoneNanos(
            @AggregationState HllSketchState state,
            @BlockPosition @SqlType(value = "timestamp(9) with time zone", nativeContainerType = LongTimestampWithTimeZone.class) Fixed12Block block,
            @BlockIndex int position)
    {
        getOrCreateSketch(state).update(timestampTzToNanos(unpackMillisUtc(block.getFixed12First(position)), block.getFixed12Second(position)));
    }

    @CombineFunction
    public static void combine(@AggregationState HllSketchState state, @AggregationState HllSketchState otherState)
    {
        if (otherState.getSketch() == null) {
            return;
        }
        if (state.getSketch() == null) {
            state.setSketch(otherState.getSketch());
            return;
        }
        state.setSketch(union(state.getSketch(), otherState.getSketch()));
    }

    public static HllSketch union(HllSketch first, HllSketch second)
    {
        HllUnion union = new HllUnion(LG_K);
        union.update(first);
        union.update(second);
        return union.getResult(HLL_TYPE);
    }

    @OutputFunction(StandardTypes.VARBINARY)
    public static void output(@AggregationState HllSketchState state, BlockBuilder out)
    {
        getOrCreateSketch(state);
        HllSketchStateSerializer.serializeToVarbinary(state, out);
    }

    static HllSketch getOrCreateSketch(HllSketchState state)
    {
        HllSketch sketch = state.getSketch();
        if (sketch == null) {
            sketch = new HllSketch(LG_K, HLL_TYPE);
            state.setSketch(sketch);
        }
        return sketch;
    }
}
