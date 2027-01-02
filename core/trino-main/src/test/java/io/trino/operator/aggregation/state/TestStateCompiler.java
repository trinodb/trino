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
package io.trino.operator.aggregation.state;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.StandardClassDefiner;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.trino.array.BooleanBigArray;
import io.trino.array.DoubleBigArray;
import io.trino.array.LongBigArray;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.aggregation.state.FlatAggregationStateLayout.StatePlacement;
import io.trino.operator.aggregation.state.FlatStateFactory.PendingAdd;
import io.trino.operator.aggregation.state.FlatStateFactory.ViewClass;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BlockBuilderStatus;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.Int128ArrayBlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateFactory;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.function.InOut;
import io.trino.spi.function.InternalDataAccessor;
import io.trino.spi.type.AbstractType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.UuidType;
import io.trino.sql.gen.IsolatedClass;
import org.junit.jupiter.api.Test;

import java.lang.constant.ClassDesc;
import java.lang.invoke.MethodHandle;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.UnaryOperator;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.classfile.Parameter.arg;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.FixedSizeRecords.MAX_SLAB_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.UnknownType.UNKNOWN;
import static io.trino.util.Reflection.methodHandle;
import static io.trino.util.StructuralTestUtil.mapType;
import static io.trino.util.StructuralTestUtil.sqlMapOf;
import static io.trino.util.StructuralTestUtil.sqlRowOf;
import static java.lang.invoke.MethodHandles.identity;
import static java.lang.reflect.AccessFlag.ABSTRACT;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestStateCompiler
{
    @Test
    public void testPrimitiveNullableLongSerialization()
    {
        AccumulatorStateFactory<NullableLongState> factory = StateCompiler.generateStateFactory(NullableLongState.class);
        AccumulatorStateSerializer<NullableLongState> serializer = StateCompiler.generateStateSerializer(NullableLongState.class);
        NullableLongState state = factory.createSingleState();
        NullableLongState deserializedState = factory.createSingleState();

        state.setValue(2);
        state.setNull(false);

        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(2);
        serializer.serialize(state, builder);
        state.setNull(true);
        serializer.serialize(state, builder);

        Block block = builder.build();

        assertThat(block.isNull(0)).isFalse();
        assertThat(BIGINT.getLong(block, 0)).isEqualTo(state.getValue());
        serializer.deserialize(block, 0, deserializedState);
        assertThat(deserializedState.getValue()).isEqualTo(state.getValue());

        assertThat(block.isNull(1)).isTrue();
    }

    @Test
    public void testPrimitiveLongSerialization()
    {
        AccumulatorStateFactory<LongState> factory = StateCompiler.generateStateFactory(LongState.class);
        AccumulatorStateSerializer<LongState> serializer = StateCompiler.generateStateSerializer(LongState.class);
        LongState state = factory.createSingleState();
        LongState deserializedState = factory.createSingleState();

        state.setValue(2);

        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(1);
        serializer.serialize(state, builder);

        Block block = builder.build();

        assertThat(BIGINT.getLong(block, 0)).isEqualTo(state.getValue());
        serializer.deserialize(block, 0, deserializedState);
        assertThat(deserializedState.getValue()).isEqualTo(state.getValue());
    }

    @Test
    public void testGetSerializedType()
    {
        AccumulatorStateSerializer<LongState> serializer = StateCompiler.generateStateSerializer(LongState.class);
        assertThat(serializer.getSerializedType()).isEqualTo(BIGINT);
    }

    @Test
    public void testPrimitiveBooleanSerialization()
    {
        AccumulatorStateFactory<BooleanState> factory = StateCompiler.generateStateFactory(BooleanState.class);
        AccumulatorStateSerializer<BooleanState> serializer = StateCompiler.generateStateSerializer(BooleanState.class);
        BooleanState state = factory.createSingleState();
        BooleanState deserializedState = factory.createSingleState();

        state.setBoolean(true);

        BlockBuilder builder = BOOLEAN.createFixedSizeBlockBuilder(1);
        serializer.serialize(state, builder);

        Block block = builder.build();
        serializer.deserialize(block, 0, deserializedState);
        assertThat(deserializedState.isBoolean()).isEqualTo(state.isBoolean());
    }

    @Test
    public void testPrimitiveByteSerialization()
    {
        AccumulatorStateFactory<ByteState> factory = StateCompiler.generateStateFactory(ByteState.class);
        AccumulatorStateSerializer<ByteState> serializer = StateCompiler.generateStateSerializer(ByteState.class);
        ByteState state = factory.createSingleState();
        ByteState deserializedState = factory.createSingleState();

        state.setByte((byte) 3);

        BlockBuilder builder = TINYINT.createFixedSizeBlockBuilder(1);
        serializer.serialize(state, builder);

        Block block = builder.build();
        serializer.deserialize(block, 0, deserializedState);
        assertThat(deserializedState.getByte()).isEqualTo(state.getByte());
    }

    @Test
    public void testNonPrimitiveSerialization()
    {
        AccumulatorStateFactory<SliceState> factory = StateCompiler.generateStateFactory(SliceState.class);
        AccumulatorStateSerializer<SliceState> serializer = StateCompiler.generateStateSerializer(SliceState.class);
        SliceState state = factory.createSingleState();
        SliceState deserializedState = factory.createSingleState();

        state.setSlice(null);
        BlockBuilder nullBlockBuilder = VARCHAR.createBlockBuilder(null, 1);
        serializer.serialize(state, nullBlockBuilder);
        Block nullBlock = nullBlockBuilder.build();
        serializer.deserialize(nullBlock, 0, deserializedState);
        assertThat(deserializedState.getSlice()).isEqualTo(state.getSlice());

        state.setSlice(utf8Slice("test"));
        BlockBuilder builder = VARCHAR.createBlockBuilder(null, 1);
        serializer.serialize(state, builder);
        Block block = builder.build();
        serializer.deserialize(block, 0, deserializedState);
        assertThat(deserializedState.getSlice()).isEqualTo(state.getSlice());
    }

    @Test
    public void testVarianceStateSerialization()
    {
        AccumulatorStateFactory<VarianceState> factory = StateCompiler.generateStateFactory(VarianceState.class);
        AccumulatorStateSerializer<VarianceState> serializer = StateCompiler.generateStateSerializer(VarianceState.class);
        VarianceState singleState = factory.createSingleState();
        VarianceState deserializedState = factory.createSingleState();

        singleState.setMean(1);
        singleState.setCount(2);
        singleState.setM2(3);

        BlockBuilder builder = RowType.anonymous(ImmutableList.of(BIGINT, DOUBLE, DOUBLE)).createBlockBuilder(null, 1);
        serializer.serialize(singleState, builder);

        Block block = builder.build();
        serializer.deserialize(block, 0, deserializedState);

        assertThat(deserializedState.getCount()).isEqualTo(singleState.getCount());
        assertThat(deserializedState.getMean()).isEqualTo(singleState.getMean());
        assertThat(deserializedState.getM2()).isEqualTo(singleState.getM2());
    }

    @Test
    public void testComplexSerialization()
    {
        Type arrayType = new ArrayType(BIGINT);
        Type mapType = mapType(BIGINT, VARCHAR);
        Type rowType = RowType.anonymousRow(VARCHAR, BIGINT, VARCHAR);
        Map<String, Type> fieldMap = ImmutableMap.of("Block", arrayType, "SqlMap", mapType, "SqlRow", rowType);
        AccumulatorStateFactory<TestComplexState> factory = StateCompiler.generateStateFactory(TestComplexState.class, fieldMap);
        AccumulatorStateSerializer<TestComplexState> serializer = StateCompiler.generateStateSerializer(TestComplexState.class, fieldMap);
        TestComplexState singleState = factory.createSingleState();
        TestComplexState deserializedState = factory.createSingleState();

        singleState.setBoolean(true);
        singleState.setLong(1);
        singleState.setDouble(2.0);
        singleState.setByte((byte) 3);
        singleState.setInt(4);
        singleState.setSlice(utf8Slice("test"));
        singleState.setAnotherSlice(toSlice(1.0, 2.0, 3.0));
        singleState.setYetAnotherSlice(null);
        Block array = createLongsBlock(45);
        singleState.setBlock(array);
        singleState.setSqlMap(sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of(123L, "testBlock")));
        singleState.setSqlRow(sqlRowOf(RowType.anonymousRow(VARCHAR, BIGINT, VARCHAR), "a", 777, "b"));

        BlockBuilder builder = serializer.getSerializedType().createBlockBuilder(null, 1);
        serializer.serialize(singleState, builder);

        Block block = builder.build();
        serializer.deserialize(block, 0, deserializedState);

        assertThat(deserializedState.getBoolean()).isEqualTo(singleState.getBoolean());
        assertThat(deserializedState.getLong()).isEqualTo(singleState.getLong());
        assertThat(deserializedState.getDouble()).isEqualTo(singleState.getDouble());
        assertThat(deserializedState.getByte()).isEqualTo(singleState.getByte());
        assertThat(deserializedState.getInt()).isEqualTo(singleState.getInt());
        assertThat(deserializedState.getSlice()).isEqualTo(singleState.getSlice());
        assertThat(deserializedState.getAnotherSlice()).isEqualTo(singleState.getAnotherSlice());
        assertThat(deserializedState.getYetAnotherSlice()).isEqualTo(singleState.getYetAnotherSlice());
        assertThat(BIGINT.getLong(deserializedState.getBlock(), 0)).isEqualTo(BIGINT.getLong(singleState.getBlock(), 0));

        SqlMap deserializedMap = deserializedState.getSqlMap();
        SqlMap expectedMap = singleState.getSqlMap();
        assertThat(BIGINT.getLong(deserializedMap.getRawKeyBlock(), deserializedMap.getRawOffset())).isEqualTo(BIGINT.getLong(expectedMap.getRawKeyBlock(), expectedMap.getRawOffset()));
        assertThat(VARCHAR.getSlice(deserializedMap.getRawValueBlock(), deserializedMap.getRawOffset())).isEqualTo(VARCHAR.getSlice(expectedMap.getRawValueBlock(), expectedMap.getRawOffset()));

        SqlRow sqlRow = deserializedState.getSqlRow();
        SqlRow expectedSqlRow = singleState.getSqlRow();
        assertThat(VARCHAR.getSlice(sqlRow.getRawFieldBlock(0), sqlRow.getRawIndex())).isEqualTo(VARCHAR.getSlice(expectedSqlRow.getRawFieldBlock(0), expectedSqlRow.getRawIndex()));
        assertThat(BIGINT.getLong(sqlRow.getRawFieldBlock(1), sqlRow.getRawIndex())).isEqualTo(BIGINT.getLong(expectedSqlRow.getRawFieldBlock(1), expectedSqlRow.getRawIndex()));
        assertThat(VARCHAR.getSlice(sqlRow.getRawFieldBlock(2), sqlRow.getRawIndex())).isEqualTo(VARCHAR.getSlice(expectedSqlRow.getRawFieldBlock(2), expectedSqlRow.getRawIndex()));
    }

    @Test
    public void testCompactableGroupedStateSelection()
    {
        assertThat(StateCompiler.generateInOutStateFactory(BIGINT).createGroupedState())
                .isNotInstanceOf(CompactableGroupedState.class);
        assertThat(StateCompiler.generateInOutStateFactory(VARCHAR).createGroupedState())
                .isInstanceOf(CompactableGroupedState.class);
        assertThat(StateCompiler.generateInOutStateFactory(new ArrayType(BIGINT)).createGroupedState())
                .isInstanceOf(CompactableGroupedState.class);
        assertThat(StateCompiler.generateInOutStateFactory(mapType(BIGINT, VARCHAR)).createGroupedState())
                .isInstanceOf(CompactableGroupedState.class);
        assertThat(StateCompiler.generateInOutStateFactory(RowType.anonymousRow(BIGINT, VARCHAR)).createGroupedState())
                .isInstanceOf(CompactableGroupedState.class);
        assertThat(StateCompiler.generateStateFactory(TestSimpleState.class).createGroupedState())
                .isNotInstanceOf(CompactableGroupedState.class);
    }

    @Test
    public void testCompactGroupedStateWithMultipleFields()
    {
        Map<String, Type> fieldTypes = ImmutableMap.of(
                "Block", new ArrayType(BIGINT),
                "SqlMap", mapType(BIGINT, VARCHAR),
                "SqlRow", RowType.anonymousRow(VARCHAR, BIGINT, VARCHAR));
        TestComplexState state = StateCompiler.generateStateFactory(TestComplexState.class, fieldTypes).createGroupedState();
        CompactableGroupedState grouped = (CompactableGroupedState) state;
        grouped.ensureCapacity(2);
        for (int group = 0; group < 2; group++) {
            grouped.setGroupId(group);
            state.setSlice(Slices.allocate(3 * 1024 * 1024).slice(0, 10));
            state.setAnotherSlice(Slices.allocate(3 * 1024 * 1024).slice(0, 20));
            state.setLong(group);
        }

        grouped.setGroupId(0);
        long[] values = new long[1 << 20];
        values[1] = 7;
        state.setBlock(new LongArrayBlock(2, Optional.empty(), values).getRegion(1, 1));

        long[] rowLongs = new long[1 << 20];
        rowLongs[1] = 19;
        RowBlock sparseRowBlock = RowBlock.fromFieldBlocks(
                rowLongs.length,
                new Block[] {
                        new LongArrayBlock(rowLongs.length, Optional.empty(), rowLongs),
                });
        state.setSqlRow(sparseRowBlock.getRow(1));

        long[] mapKeys = new long[1 << 20];
        mapKeys[0] = 3;
        long[] mapValues = new long[1 << 20];
        mapValues[0] = 33;
        MapBlock sparseMapBlock = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                new int[] {0, 1, mapKeys.length},
                new LongArrayBlock(mapKeys.length, Optional.empty(), mapKeys),
                new LongArrayBlock(mapValues.length, Optional.empty(), mapValues),
                mapType(BIGINT, BIGINT));
        state.setSqlMap(sparseMapBlock.getMap(0));

        grouped.setGroupId(1);
        state.setBlock(null);
        state.setSqlRow(null);
        state.setSqlMap(null);

        LocalMemoryContext memory = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        grouped.compactIfNecessary(memory);
        assertThat(memory.getBytes()).isZero();
        memory.close();

        grouped.setGroupId(0);
        assertThat(state.getSlice().byteArray()).hasSize(10);
        assertThat(state.getAnotherSlice().byteArray()).hasSize(20);
        assertThat(state.getYetAnotherSlice()).isNull();
        assertThat(state.getBlock().getRetainedSizeInBytes()).isLessThan(1024);
        assertThat(BIGINT.getLong(state.getBlock(), 0)).isEqualTo(7);
        assertThat(state.getSqlRow().getRetainedSizeInBytes()).isLessThan(1024);
        assertThat(BIGINT.getLong(state.getSqlRow().getRawFieldBlock(0), state.getSqlRow().getRawIndex())).isEqualTo(19);
        assertThat(state.getSqlMap().getRetainedSizeInBytes()).isLessThan(1024);
        assertThat(state.getSqlMap().seekKeyExact(3L)).isZero();
        assertThat(BIGINT.getLong(state.getSqlMap().getRawValueBlock(), state.getSqlMap().getRawOffset())).isEqualTo(33);
        grouped.setGroupId(1);
        assertThat(state.getLong()).isEqualTo(1);
    }

    @Test
    public void testEstimatedInOutStatesInstanceSizes()
    {
        AccumulatorStateFactory<InOut> factory = StateCompiler.generateInOutStateFactory(BIGINT);
        InOut groupedState = factory.createGroupedState();
        InOut singleState = factory.createSingleState();

        long expectedGroupedSize =
                instanceSize(groupedState.getClass()) +
                        new LongBigArray().sizeOf() + // values, 1024 longs
                        new BooleanBigArray().sizeOf(); // isNull, 1024 booleans

        assertThat(groupedState.getEstimatedSize())
                .isEqualTo(expectedGroupedSize)
                .isEqualTo(17568);

        assertThat(singleState.getEstimatedSize())
                .isEqualTo(instanceSize(singleState.getClass()))
                .isEqualTo(24);
    }

    @Test
    public void testEstimatedStateInstanceSizes()
    {
        AccumulatorStateFactory<TestSimpleState> stateFactory = StateCompiler.generateStateFactory(TestSimpleState.class);
        TestSimpleState groupedState = stateFactory.createGroupedState();
        TestSimpleState singleState = stateFactory.createSingleState();

        long expectedGroupedSize = instanceSize(groupedState.getClass()) +
                new LongBigArray().sizeOf() +
                new DoubleBigArray().sizeOf();

        assertThat(groupedState.getEstimatedSize())
                .isEqualTo(expectedGroupedSize)
                .isEqualTo(24744);

        assertThat(singleState.getEstimatedSize())
                .isEqualTo(instanceSize(singleState.getClass()))
                .isEqualTo(32);
    }

    @Test
    public void testGroupedStateDefaultsCapacityAndIsolation()
    {
        AccumulatorStateFactory<InitialValueState> factory = StateCompiler.generateStateFactory(InitialValueState.class);

        InitialValueState single = factory.createSingleState();
        assertThat(single.getLong()).isEqualTo(42L);
        assertThat(single.getDouble()).isEqualTo(1.5);
        assertThat(single.isFlag()).isTrue();
        assertThat(single.getByte()).isEqualTo((byte) 0);
        assertThat(single.getInt()).isZero();
        assertThat(single.getSlice()).isNull();
        assertThat(single.getObject()).isNull();

        InitialValueState grouped = factory.createGroupedState();
        GroupedAccumulatorState groupedState = (GroupedAccumulatorState) grouped;
        long initialSize = grouped.getEstimatedSize();
        groupedState.ensureCapacity(2_500);
        assertThat(grouped.getEstimatedSize()).isGreaterThan(initialSize);

        groupedState.setGroupId(0);
        assertThat(grouped.getLong()).isEqualTo(42L);
        assertThat(grouped.getDouble()).isEqualTo(1.5);
        assertThat(grouped.isFlag()).isTrue();
        assertThat(grouped.getSlice()).isNull();
        assertThat(grouped.getObject()).isNull();

        groupedState.setGroupId(2_000);
        assertThat(grouped.getLong()).isEqualTo(42L);
        assertThat(grouped.getDouble()).isEqualTo(1.5);
        assertThat(grouped.isFlag()).isTrue();
        assertThat(grouped.getSlice()).isNull();
        assertThat(grouped.getObject()).isNull();

        Object objectZero = new Object();
        Object objectHigh = new Object();

        groupedState.setGroupId(0);
        grouped.setLong(100L);
        grouped.setDouble(-2.5);
        grouped.setFlag(false);
        grouped.setByte((byte) 7);
        grouped.setInt(11);
        grouped.setSlice(utf8Slice("zero"));
        grouped.setObject(objectZero);

        groupedState.setGroupId(2_000);
        grouped.setLong(200L);
        grouped.setDouble(9.25);
        grouped.setFlag(false);
        grouped.setByte((byte) 9);
        grouped.setInt(22);
        grouped.setSlice(utf8Slice("two-thousand"));
        grouped.setObject(objectHigh);

        groupedState.setGroupId(0);
        assertThat(grouped.getLong()).isEqualTo(100L);
        assertThat(grouped.getDouble()).isEqualTo(-2.5);
        assertThat(grouped.isFlag()).isFalse();
        assertThat(grouped.getByte()).isEqualTo((byte) 7);
        assertThat(grouped.getInt()).isEqualTo(11);
        assertThat(grouped.getSlice()).isEqualTo(utf8Slice("zero"));
        assertThat(grouped.getObject()).isSameAs(objectZero);

        groupedState.setGroupId(1);
        assertThat(grouped.getLong()).isEqualTo(42L);
        assertThat(grouped.getDouble()).isEqualTo(1.5);
        assertThat(grouped.isFlag()).isTrue();
        assertThat(grouped.getByte()).isEqualTo((byte) 0);
        assertThat(grouped.getInt()).isZero();
        assertThat(grouped.getSlice()).isNull();
        assertThat(grouped.getObject()).isNull();

        groupedState.setGroupId(2_000);
        assertThat(grouped.getLong()).isEqualTo(200L);
        assertThat(grouped.getDouble()).isEqualTo(9.25);
        assertThat(grouped.isFlag()).isFalse();
        assertThat(grouped.getByte()).isEqualTo((byte) 9);
        assertThat(grouped.getInt()).isEqualTo(22);
        assertThat(grouped.getSlice()).isEqualTo(utf8Slice("two-thousand"));
        assertThat(grouped.getObject()).isSameAs(objectHigh);
    }

    @Test
    public void testSingleStateCopy()
    {
        AccumulatorStateFactory<CopyableState> factory = StateCompiler.generateStateFactory(CopyableState.class);
        CopyableState state = factory.createSingleState();
        state.setLong(17L);
        state.setDouble(3.25);
        state.setFlag(true);
        state.setByte((byte) 5);
        state.setInt(9);
        Block block = createLongsBlock(10, 20, 30);
        state.setBlock(block);

        CopyableState copy = (CopyableState) state.copy();
        assertThat(copy).isNotSameAs(state);
        assertThat(copy.getLong()).isEqualTo(17L);
        assertThat(copy.getDouble()).isEqualTo(3.25);
        assertThat(copy.isFlag()).isTrue();
        assertThat(copy.getByte()).isEqualTo((byte) 5);
        assertThat(copy.getInt()).isEqualTo(9);
        assertThat(copy.getBlock()).isNotSameAs(block);
        assertThat(copy.getBlock().getPositionCount()).isEqualTo(3);
        assertThat(BIGINT.getLong(copy.getBlock(), 0)).isEqualTo(10L);
        assertThat(BIGINT.getLong(copy.getBlock(), 1)).isEqualTo(20L);
        assertThat(BIGINT.getLong(copy.getBlock(), 2)).isEqualTo(30L);

        // Mutating original state does not affect the copy, and copying with a null Block preserves null
        state.setLong(99L);
        state.setBlock(null);
        assertThat(copy.getLong()).isEqualTo(17L);
        assertThat(copy.getBlock()).isNotNull();

        CopyableState nullBlockCopy = (CopyableState) state.copy();
        assertThat(nullBlockCopy).isNotSameAs(state);
        assertThat(nullBlockCopy.getLong()).isEqualTo(99L);
        assertThat(nullBlockCopy.getBlock()).isNull();
    }

    @Test
    public void testUnsupportedReferenceCopy()
    {
        SliceState state = StateCompiler.generateStateFactory(SliceState.class).createSingleState();
        assertThatThrownBy(state::copy)
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("copy not supported")
                .hasMessageContaining(Slice.class.toString());
    }

    @Test
    public void testEmptyState()
    {
        AccumulatorStateFactory<EmptyState> factory = StateCompiler.generateStateFactory(EmptyState.class);
        AccumulatorStateSerializer<EmptyState> serializer = StateCompiler.generateStateSerializer(EmptyState.class);
        assertThat(serializer.getSerializedType()).isEqualTo(UNKNOWN);

        EmptyState single = factory.createSingleState();
        assertThat(single.getEstimatedSize()).isEqualTo(instanceSize(single.getClass()));
        assertThat(single.copy()).isNotSameAs(single);

        EmptyState grouped = factory.createGroupedState();
        GroupedAccumulatorState groupedState = (GroupedAccumulatorState) grouped;
        groupedState.ensureCapacity(10);
        groupedState.setGroupId(5);
        assertThat(grouped.getEstimatedSize()).isEqualTo(instanceSize(grouped.getClass()));

        BlockBuilder builder = UNKNOWN.createBlockBuilder(null, 1);
        serializer.serialize(single, builder);
        Block block = builder.build();
        assertThat(block.getPositionCount()).isEqualTo(1);
        assertThat(block.isNull(0)).isTrue();
        serializer.deserialize(block, 0, factory.createSingleState());
    }

    @Test
    public void testSerializedFieldOrdering()
    {
        AccumulatorStateFactory<OrderedFieldsState> factory = StateCompiler.generateStateFactory(OrderedFieldsState.class);
        AccumulatorStateSerializer<OrderedFieldsState> serializer = StateCompiler.generateStateSerializer(OrderedFieldsState.class);

        RowType expectedType = RowType.anonymous(ImmutableList.of(BIGINT, DOUBLE, VARBINARY));
        assertThat(serializer.getSerializedType()).isEqualTo(expectedType);

        OrderedFieldsState state = factory.createSingleState();
        state.setAlpha(77L);
        state.setMiddle(2.5);
        state.setZebra(utf8Slice("last"));

        BlockBuilder builder = expectedType.createBlockBuilder(null, 1);
        serializer.serialize(state, builder);
        Block block = builder.build();

        SqlRow row = expectedType.getObject(block, 0);
        int rawIndex = row.getRawIndex();
        assertThat(BIGINT.getLong(row.getRawFieldBlock(0), rawIndex)).isEqualTo(77L);
        assertThat(DOUBLE.getDouble(row.getRawFieldBlock(1), rawIndex)).isEqualTo(2.5);
        assertThat(VARBINARY.getSlice(row.getRawFieldBlock(2), rawIndex)).isEqualTo(utf8Slice("last"));

        OrderedFieldsState deserialized = factory.createSingleState();
        serializer.deserialize(block, 0, deserialized);
        assertThat(deserialized.getAlpha()).isEqualTo(77L);
        assertThat(deserialized.getMiddle()).isEqualTo(2.5);
        assertThat(deserialized.getZebra()).isEqualTo(utf8Slice("last"));
    }

    @Test
    public void testPrimitiveInOutBehavior()
    {
        AccumulatorStateFactory<InOut> bigintFactory = StateCompiler.generateInOutStateFactory(BIGINT);
        InOut singleBigint = bigintFactory.createSingleState();
        assertThat(singleBigint.getType()).isEqualTo(BIGINT);
        assertThat(singleBigint.isNull()).isTrue();

        Block bigintInput = createLongsBlock(10L, null, 20L);
        BlockBuilder bigintOut = BIGINT.createFixedSizeBlockBuilder(4);
        singleBigint.get(bigintOut);
        singleBigint.set(bigintInput, 0);
        assertThat(singleBigint.isNull()).isFalse();
        singleBigint.get(bigintOut);

        InOut singleBigintCopy = (InOut) singleBigint.copy();
        singleBigint.set(bigintInput, 1);
        assertThat(singleBigint.isNull()).isTrue();
        assertThat(singleBigintCopy.isNull()).isFalse();
        singleBigintCopy.get(bigintOut);

        singleBigint.set(singleBigintCopy);
        assertThat(singleBigint.isNull()).isFalse();
        singleBigint.get(bigintOut);
        Block bigintResult = bigintOut.build();
        assertThat(bigintResult.isNull(0)).isTrue();
        assertThat(BIGINT.getLong(bigintResult, 1)).isEqualTo(10L);
        assertThat(BIGINT.getLong(bigintResult, 2)).isEqualTo(10L);
        assertThat(BIGINT.getLong(bigintResult, 3)).isEqualTo(10L);

        InOut groupedBigint = bigintFactory.createGroupedState();
        GroupedAccumulatorState groupedBigintState = (GroupedAccumulatorState) groupedBigint;
        groupedBigintState.ensureCapacity(2_000);
        groupedBigintState.setGroupId(0);
        assertThat(groupedBigint.isNull()).isTrue();
        groupedBigint.set(bigintInput, 0);
        groupedBigintState.setGroupId(1_500);
        assertThat(groupedBigint.isNull()).isTrue();
        groupedBigint.set(bigintInput, 2);

        InOut groupedBigintCopy = (InOut) groupedBigint.copy();
        groupedBigintState.setGroupId(0);
        groupedBigint.set(bigintInput, 1);
        assertThat(groupedBigint.isNull()).isTrue();

        GroupedAccumulatorState groupedBigintCopyState = (GroupedAccumulatorState) groupedBigintCopy;
        BlockBuilder groupedBigintOut = BIGINT.createFixedSizeBlockBuilder(2);
        groupedBigintCopyState.setGroupId(0);
        groupedBigintCopy.get(groupedBigintOut);
        groupedBigintCopyState.setGroupId(1_500);
        groupedBigintCopy.get(groupedBigintOut);
        Block groupedBigintResult = groupedBigintOut.build();
        assertThat(BIGINT.getLong(groupedBigintResult, 0)).isEqualTo(10L);
        assertThat(BIGINT.getLong(groupedBigintResult, 1)).isEqualTo(20L);
    }

    @Test
    public void testSliceInOutBehavior()
    {
        AccumulatorStateFactory<InOut> varcharFactory = StateCompiler.generateInOutStateFactory(VARCHAR);
        BlockBuilder varcharInputBuilder = VARCHAR.createBlockBuilder(null, 3);
        VARCHAR.writeSlice(varcharInputBuilder, utf8Slice("alpha"));
        varcharInputBuilder.appendNull();
        VARCHAR.writeSlice(varcharInputBuilder, utf8Slice("beta"));
        Block varcharInput = varcharInputBuilder.build();

        InOut singleVarchar = varcharFactory.createSingleState();
        assertThat(singleVarchar.getType()).isEqualTo(VARCHAR);
        assertThat(singleVarchar.isNull()).isTrue();
        singleVarchar.set(varcharInput, 0);
        assertThat(singleVarchar.isNull()).isFalse();
        InOut singleVarcharCopy = (InOut) singleVarchar.copy();
        singleVarchar.set(varcharInput, 1);
        assertThat(singleVarchar.isNull()).isTrue();
        assertThat(singleVarcharCopy.isNull()).isFalse();

        InOut groupedVarchar = varcharFactory.createGroupedState();
        GroupedAccumulatorState groupedVarcharState = (GroupedAccumulatorState) groupedVarchar;
        groupedVarcharState.ensureCapacity(2_000);
        groupedVarcharState.setGroupId(0);
        groupedVarchar.set(singleVarcharCopy);
        groupedVarcharState.setGroupId(1_500);
        groupedVarchar.set(varcharInput, 2);
        groupedVarcharState.setGroupId(1);
        assertThat(groupedVarchar.isNull()).isTrue();

        BlockBuilder varcharOut = VARCHAR.createBlockBuilder(null, 3);
        groupedVarcharState.setGroupId(0);
        groupedVarchar.get(varcharOut);
        groupedVarcharState.setGroupId(1);
        groupedVarchar.get(varcharOut);
        groupedVarcharState.setGroupId(1_500);
        groupedVarchar.get(varcharOut);
        Block varcharResult = varcharOut.build();
        assertThat(VARCHAR.getSlice(varcharResult, 0)).isEqualTo(utf8Slice("alpha"));
        assertThat(varcharResult.isNull(1)).isTrue();
        assertThat(VARCHAR.getSlice(varcharResult, 2)).isEqualTo(utf8Slice("beta"));
    }

    @Test
    public void testObjectInOutBehavior()
    {
        AccumulatorStateFactory<InOut> timestampFactory = StateCompiler.generateInOutStateFactory(TIMESTAMP_NANOS);
        LongTimestamp timestampZero = new LongTimestamp(123_456L, 789);
        LongTimestamp timestampOne = new LongTimestamp(654_321L, 123);
        BlockBuilder timestampInputBuilder = TIMESTAMP_NANOS.createFixedSizeBlockBuilder(3);
        TIMESTAMP_NANOS.writeObject(timestampInputBuilder, timestampZero);
        timestampInputBuilder.appendNull();
        TIMESTAMP_NANOS.writeObject(timestampInputBuilder, timestampOne);
        Block timestampInput = timestampInputBuilder.build();

        InOut singleTimestamp = timestampFactory.createSingleState();
        singleTimestamp.set(timestampInput, 0);
        assertThat(singleTimestamp.isNull()).isFalse();

        InOut groupedTimestamp = timestampFactory.createGroupedState();
        GroupedAccumulatorState groupedTimestampState = (GroupedAccumulatorState) groupedTimestamp;
        groupedTimestampState.ensureCapacity(2_000);
        groupedTimestampState.setGroupId(0);
        groupedTimestamp.set(singleTimestamp);
        groupedTimestampState.setGroupId(1_500);
        groupedTimestamp.set(timestampInput, 2);
        InOut groupedTimestampCopy = (InOut) groupedTimestamp.copy();
        groupedTimestampState.setGroupId(0);
        groupedTimestamp.set(timestampInput, 1);
        assertThat(groupedTimestamp.isNull()).isTrue();

        BlockBuilder timestampOut = TIMESTAMP_NANOS.createFixedSizeBlockBuilder(2);
        GroupedAccumulatorState groupedTimestampCopyState = (GroupedAccumulatorState) groupedTimestampCopy;
        groupedTimestampCopyState.setGroupId(0);
        groupedTimestampCopy.get(timestampOut);
        groupedTimestampCopyState.setGroupId(1_500);
        groupedTimestampCopy.get(timestampOut);
        Block timestampResult = timestampOut.build();
        assertThat(TIMESTAMP_NANOS.getObject(timestampResult, 0)).isEqualTo(timestampZero);
        assertThat(TIMESTAMP_NANOS.getObject(timestampResult, 1)).isEqualTo(timestampOne);
    }

    @Test
    public void testBlockInOutBehavior()
    {
        ArrayType arrayType = new ArrayType(BIGINT);
        AccumulatorStateFactory<InOut> arrayFactory = StateCompiler.generateInOutStateFactory(arrayType);
        BlockBuilder arrayInputBuilder = arrayType.createBlockBuilder(null, 2);
        arrayType.writeObject(arrayInputBuilder, createLongsBlock(5L, 6L));
        arrayInputBuilder.appendNull();
        Block arrayInput = arrayInputBuilder.build();

        InOut groupedArray = arrayFactory.createGroupedState();
        groupedArray.set(arrayInput, 0);
        InOut singleArray = arrayFactory.createSingleState();
        singleArray.set(groupedArray);
        BlockBuilder arrayOut = arrayType.createBlockBuilder(null, 1);
        singleArray.get(arrayOut);
        Block arrayValue = arrayType.getObject(arrayOut.build(), 0);
        assertThat(arrayValue.getPositionCount()).isEqualTo(2);
        assertThat(BIGINT.getLong(arrayValue, 0)).isEqualTo(5L);
        assertThat(BIGINT.getLong(arrayValue, 1)).isEqualTo(6L);
    }

    @Test
    public void testIsolatedClassLoaderStateInterface()
            throws ReflectiveOperationException
    {
        Class<? extends AccumulatorState> isolatedState = IsolatedClass.isolateClass(
                TestStateCompiler.class.getClassLoader(),
                AccumulatorState.class,
                LongState.class);
        assertThat(isolatedState.getClassLoader()).isNotSameAs(LongState.class.getClassLoader());
        verifyIsolatedLongState(isolatedState);

        // Also test a plugin-defined state interface referencing a plugin-only value type via ObjectBigArray
        StandardClassDefiner pluginDefiner = StandardClassDefiner.builder(TestStateCompiler.class.getClassLoader()).build();
        ClassDefinition valueDefinition = ClassDefinition.define(ClassDesc.of("io.trino.test.plugin.PluginStateValue"))
                .access(PUBLIC, FINAL);
        valueDefinition.defaultConstructor().access(PUBLIC);
        Class<?> pluginValueClass = pluginDefiner.defineClass(valueDefinition.build());

        ClassDefinition stateDefinition = ClassDefinition.defineInterface(ClassDesc.of("io.trino.test.plugin.PluginObjectState"))
                .access(PUBLIC)
                .addInterface(AccumulatorState.class);
        stateDefinition.method("getValue", pluginValueClass).access(PUBLIC, ABSTRACT);
        stateDefinition.method("setValue", void.class, arg("value", pluginValueClass)).access(PUBLIC, ABSTRACT);
        stateDefinition.method("getCount", long.class).access(PUBLIC, ABSTRACT);
        stateDefinition.method("setCount", void.class, arg("value", long.class)).access(PUBLIC, ABSTRACT);
        Class<? extends AccumulatorState> pluginStateInterface = pluginDefiner.defineClass(stateDefinition.build(), AccumulatorState.class);
        verifyPluginObjectState(pluginStateInterface, pluginValueClass);
    }

    private static <T extends AccumulatorState> void verifyIsolatedLongState(Class<T> stateInterface)
            throws ReflectiveOperationException
    {
        AccumulatorStateFactory<T> factory = StateCompiler.generateStateFactory(stateInterface);
        AccumulatorStateSerializer<T> serializer = StateCompiler.generateStateSerializer(stateInterface);

        T single = factory.createSingleState();
        T grouped = factory.createGroupedState();

        Method getValue = stateInterface.getMethod("getValue");
        Method setValue = stateInterface.getMethod("setValue", long.class);

        setValue.invoke(single, 123L);
        assertThat(getValue.invoke(single)).isEqualTo(123L);

        BlockBuilder out = serializer.getSerializedType().createBlockBuilder(null, 1);
        serializer.serialize(single, out);
        T roundTripped = factory.createSingleState();
        serializer.deserialize(out.build(), 0, roundTripped);
        assertThat(getValue.invoke(roundTripped)).isEqualTo(123L);

        GroupedAccumulatorState groupedState = (GroupedAccumulatorState) grouped;
        groupedState.ensureCapacity(10);
        groupedState.setGroupId(2);
        setValue.invoke(grouped, 456L);
        assertThat(getValue.invoke(grouped)).isEqualTo(456L);

        // the flat class implements the interface from the plugin's class loader too
        FlatAggregationStateLayout layout = FlatAggregationStateLayout.create(ImmutableList.of((FlatStateFactory<?>) factory)).orElseThrow();
        GroupedAccumulatorState flatState = getOnlyElement(layout.createStates(layout.createRows()));
        assertThat(flatState).isInstanceOf(stateInterface);
        flatState.ensureCapacity(10);
        flatState.setGroupId(2);
        setValue.invoke(flatState, 789L);
        assertThat(getValue.invoke(flatState)).isEqualTo(789L);
    }

    private static <T extends AccumulatorState> void verifyPluginObjectState(Class<T> stateInterface, Class<?> pluginValueClass)
            throws ReflectiveOperationException
    {
        AccumulatorStateFactory<T> factory = StateCompiler.generateStateFactory(stateInterface);
        Method getValue = stateInterface.getMethod("getValue");
        Method setValue = stateInterface.getMethod("setValue", pluginValueClass);
        Method getCount = stateInterface.getMethod("getCount");
        Method setCount = stateInterface.getMethod("setCount", long.class);

        Object valueOne = pluginValueClass.getDeclaredConstructor().newInstance();
        Object valueTwo = pluginValueClass.getDeclaredConstructor().newInstance();

        T single = factory.createSingleState();
        assertThat(getValue.invoke(single)).isNull();
        setValue.invoke(single, valueOne);
        setCount.invoke(single, 7L);
        assertThat(getValue.invoke(single)).isSameAs(valueOne);
        assertThat(getCount.invoke(single)).isEqualTo(7L);

        T grouped = factory.createGroupedState();
        GroupedAccumulatorState groupedState = (GroupedAccumulatorState) grouped;
        groupedState.ensureCapacity(2_000);
        groupedState.setGroupId(0);
        assertThat(getValue.invoke(grouped)).isNull();
        setValue.invoke(grouped, valueOne);
        setCount.invoke(grouped, 1L);

        groupedState.setGroupId(1_500);
        setValue.invoke(grouped, valueTwo);
        setCount.invoke(grouped, 2L);

        groupedState.setGroupId(0);
        assertThat(getValue.invoke(grouped)).isSameAs(valueOne);
        assertThat(getCount.invoke(grouped)).isEqualTo(1L);
        groupedState.setGroupId(1);
        assertThat(getValue.invoke(grouped)).isNull();
        assertThat(getCount.invoke(grouped)).isEqualTo(0L);
        groupedState.setGroupId(1_500);
        assertThat(getValue.invoke(grouped)).isSameAs(valueTwo);
        assertThat(getCount.invoke(grouped)).isEqualTo(2L);
    }

    @Test
    public void testWideState()
            throws ReflectiveOperationException
    {
        verifyWideState(defineWideStateInterface(512), 512);
    }

    private static Class<? extends AccumulatorState> defineWideStateInterface(int fieldCount)
    {
        ClassDefinition definition = ClassDefinition.defineInterface(ClassDesc.of("io.trino.operator.aggregation.state.WideState" + fieldCount))
                .access(PUBLIC)
                .addInterface(AccumulatorState.class);
        for (int i = 0; i < fieldCount; i++) {
            String fieldName = "Field%05d".formatted(i);
            definition.method("get" + fieldName, long.class).access(PUBLIC, ABSTRACT);
            definition.method("set" + fieldName, void.class, arg("value", long.class)).access(PUBLIC, ABSTRACT);
        }
        return StandardClassDefiner.builder(TestStateCompiler.class.getClassLoader())
                .build()
                .defineClass(definition.build(), AccumulatorState.class);
    }

    private static <T extends AccumulatorState> void verifyWideState(Class<T> stateInterface, int fieldCount)
            throws ReflectiveOperationException
    {
        AccumulatorStateFactory<T> factory = StateCompiler.generateStateFactory(stateInterface);
        AccumulatorStateSerializer<T> serializer = StateCompiler.generateStateSerializer(stateInterface);
        assertThat(serializer.getSerializedType()).isEqualTo(RowType.anonymous(nCopies(fieldCount, BIGINT)));

        String firstFieldName = "Field00000";
        String lastFieldName = "Field%05d".formatted(fieldCount - 1);
        Method getFirst = stateInterface.getMethod("get" + firstFieldName);
        Method setFirst = stateInterface.getMethod("set" + firstFieldName, long.class);
        Method getLast = stateInterface.getMethod("get" + lastFieldName);
        Method setLast = stateInterface.getMethod("set" + lastFieldName, long.class);

        T single = factory.createSingleState();
        assertThat(single.getEstimatedSize()).isEqualTo(instanceSize(single.getClass()));
        assertThat(getFirst.invoke(single)).isEqualTo(0L);
        assertThat(getLast.invoke(single)).isEqualTo(0L);

        setFirst.invoke(single, 11L);
        setLast.invoke(single, 99L);

        T copied = stateInterface.cast(single.copy());
        assertThat(copied).isNotSameAs(single);
        assertThat(getFirst.invoke(copied)).isEqualTo(11L);
        assertThat(getLast.invoke(copied)).isEqualTo(99L);

        setFirst.invoke(single, 123L);
        setLast.invoke(single, 456L);
        assertThat(getFirst.invoke(copied)).isEqualTo(11L);
        assertThat(getLast.invoke(copied)).isEqualTo(99L);

        BlockBuilder singleBuilder = serializer.getSerializedType().createBlockBuilder(null, 1);
        serializer.serialize(single, singleBuilder);
        T deserialized = factory.createSingleState();
        serializer.deserialize(singleBuilder.build(), 0, deserialized);
        assertThat(getFirst.invoke(deserialized)).isEqualTo(123L);
        assertThat(getLast.invoke(deserialized)).isEqualTo(456L);

        T grouped = factory.createGroupedState();
        GroupedAccumulatorState groupedState = (GroupedAccumulatorState) grouped;
        long initialSize = grouped.getEstimatedSize();
        assertThat(initialSize).isEqualTo(instanceSize(grouped.getClass()) + fieldCount * new LongBigArray().sizeOf());

        groupedState.ensureCapacity(2_000);
        assertThat(grouped.getEstimatedSize()).isGreaterThan(initialSize);

        groupedState.setGroupId(0);
        setFirst.invoke(grouped, 101L);
        setLast.invoke(grouped, 202L);
        groupedState.setGroupId(1_500);
        setFirst.invoke(grouped, 303L);
        setLast.invoke(grouped, 404L);

        groupedState.setGroupId(0);
        assertThat(getFirst.invoke(grouped)).isEqualTo(101L);
        assertThat(getLast.invoke(grouped)).isEqualTo(202L);
        groupedState.setGroupId(1);
        assertThat(getFirst.invoke(grouped)).isEqualTo(0L);
        assertThat(getLast.invoke(grouped)).isEqualTo(0L);
        groupedState.setGroupId(1_500);
        assertThat(getFirst.invoke(grouped)).isEqualTo(303L);
        assertThat(getLast.invoke(grouped)).isEqualTo(404L);

        BlockBuilder groupedBuilder = serializer.getSerializedType().createBlockBuilder(null, 1);
        serializer.serialize(grouped, groupedBuilder);
        groupedState.setGroupId(7);
        serializer.deserialize(groupedBuilder.build(), 0, grouped);
        assertThat(getFirst.invoke(grouped)).isEqualTo(303L);
        assertThat(getLast.invoke(grouped)).isEqualTo(404L);
    }

    @Test
    public void testFlatState()
    {
        AccumulatorStateFactory<TestFlatState> factory = StateCompiler.generateStateFactory(TestFlatState.class);
        assertThat(factory).isInstanceOf(FlatStateFactory.class);
        FlatStateFactory<?> flatFactory = (FlatStateFactory<?>) factory;
        // long and double in the wide part; int, byte, and boolean in the narrow part; the rarely
        // non-zero long outside the row
        assertThat(flatFactory.wideWidth()).isEqualTo(16);
        assertThat(flatFactory.narrowWidth()).isEqualTo(6);

        // two placements of the same state in one row must not overlap, and factories built
        // separately for one state interface share one flat class
        FlatStateFactory<?> otherFlatFactory = (FlatStateFactory<?>) StateCompiler.generateStateFactory(TestFlatState.class);
        FlatAggregationStateLayout layout = FlatAggregationStateLayout.create(ImmutableList.of(flatFactory, otherFlatFactory)).orElseThrow();
        assertThat(layout.rowSize()).isEqualTo(44);
        FlatStateRows rows = layout.createRows();
        List<TestFlatState> flatStates = layout.createStates(rows).stream()
                .map(TestFlatState.class::cast)
                .collect(toImmutableList());
        assertThat(flatStates.get(1).getClass()).isSameAs(flatStates.get(0).getClass());
        // a view class that unloads takes the call counts of the input functions with it, and the JIT then stops
        // inlining its accessors, so there is one for the lifetime of the state interface
        ViewClass viewClass = flatFactory.viewClass();
        assertThat(otherFlatFactory.viewClass()).isSameAs(viewClass);
        List<TestFlatState> bigArrayStates = ImmutableList.of(factory.createGroupedState(), factory.createGroupedState());
        List<StatePlacement> placements = layout.placements();

        // cross the first slab's growth steps and two slab boundaries, growing as groups appear
        int groupCount = 2 * (rows.records().mask() + 1) + 7;
        for (int groupId = 0; groupId < groupCount; groupId++) {
            for (int state = 0; state < 2; state++) {
                for (TestFlatState groupedState : ImmutableList.of(flatStates.get(state), bigArrayStates.get(state))) {
                    GroupedAccumulatorState grouped = (GroupedAccumulatorState) groupedState;
                    grouped.ensureCapacity(groupId + 1);
                    TestFlatState written = groupedState;
                    // every other group's flat row is written through a view, created while the
                    // flat state is still on another group
                    if (groupedState == flatStates.get(state) && groupId % 2 == 1) {
                        written = (TestFlatState) view(viewClass, placements.get(state), rows, groupId, grouped);
                    }
                    else {
                        grouped.setGroupId(groupId);
                    }
                    if (groupId % 3 != state) {
                        written.setLong(groupId * 3L + state);
                        written.setDouble(groupId / 2.0 - state);
                        written.setFlag(groupId % 2 == state);
                        written.setByte((byte) (groupId + state));
                        written.setInt(-groupId - state);
                        // only the first state sets the rarely non-zero field, once some groups
                        // exist, in a group written directly and in one written through a view,
                        // and every other time sets it back to zero
                        if (state == 0 && (groupId % 1000 == 500 || groupId % 1000 == 501)) {
                            written.setRare(groupId);
                            if (groupId % 2000 >= 1500) {
                                written.setRare(0);
                            }
                        }
                        else {
                            written.setRare(0);
                        }
                    }
                }
            }
        }

        for (int groupId = 0; groupId < groupCount; groupId++) {
            for (int state = 0; state < 2; state++) {
                TestFlatState flatState = flatStates.get(state);
                TestFlatState bigArrayState = bigArrayStates.get(state);
                ((GroupedAccumulatorState) bigArrayState).setGroupId(groupId);
                // the view is created and read while the flat state is still on another group
                TestFlatState view = (TestFlatState) view(viewClass, placements.get(state), rows, groupId, (GroupedAccumulatorState) flatState);
                assertThat(view.getLong()).isEqualTo(bigArrayState.getLong());
                assertThat(view.getDouble()).isEqualTo(bigArrayState.getDouble());
                assertThat(view.isFlag()).isEqualTo(bigArrayState.isFlag());
                assertThat(view.getByte()).isEqualTo(bigArrayState.getByte());
                assertThat(view.getInt()).isEqualTo(bigArrayState.getInt());
                assertThat(view.getRare()).isEqualTo(bigArrayState.getRare());
                ((GroupedAccumulatorState) flatState).setGroupId(groupId);
                assertThat(flatState.getLong()).isEqualTo(bigArrayState.getLong());
                assertThat(flatState.getDouble()).isEqualTo(bigArrayState.getDouble());
                assertThat(flatState.isFlag()).isEqualTo(bigArrayState.isFlag());
                assertThat(flatState.getByte()).isEqualTo(bigArrayState.getByte());
                assertThat(flatState.getInt()).isEqualTo(bigArrayState.getInt());
                assertThat(flatState.getRare()).isEqualTo(bigArrayState.getRare());
                if (groupId % 3 == state) {
                    assertThat(flatState.getLong()).isEqualTo(7);
                    assertThat(flatState.getDouble()).isEqualTo(1.5);
                    assertThat(flatState.isFlag()).isTrue();
                }
            }
        }

        // the rows are accounted by their owner, and the array of the rarely non-zero field by the
        // state, which creates it only once the field is set to a value other than zero
        LongBigArray rareValues = new LongBigArray();
        rareValues.ensureCapacity(groupCount);
        assertThat(flatStates.get(0).getEstimatedSize()).isEqualTo(instanceSize(flatStates.get(0).getClass()) + rareValues.sizeOf());
        assertThat(flatStates.get(1).getEstimatedSize()).isEqualTo(instanceSize(flatStates.get(1).getClass()));

        // a smaller capacity after a larger one does not shrink the array the rarely non-zero
        // field creates on its first non-zero value
        FlatAggregationStateLayout rareLayout = FlatAggregationStateLayout.create(ImmutableList.of(flatFactory)).orElseThrow();
        GroupedAccumulatorState rareGroupedState = getOnlyElement(rareLayout.createStates(rareLayout.createRows()));
        TestFlatState rareState = (TestFlatState) rareGroupedState;
        rareGroupedState.ensureCapacity(5_000);
        rareGroupedState.ensureCapacity(10);
        rareGroupedState.setGroupId(4_999);
        rareState.setRare(3);
        assertThat(rareState.getRare()).isEqualTo(3);

        // the overflow counters of decimal sum and average stay out of the row, so a group's row
        // costs the bytes of their per-field states: a null flag and a 128-bit sum, and a count
        // and a 128-bit sum
        List<FlatStateFactory<?>> decimalFactories = ImmutableList.of(
                (FlatStateFactory<?>) StateCompiler.generateStateFactory(LongDecimalWithOverflowState.class),
                (FlatStateFactory<?>) StateCompiler.generateStateFactory(LongDecimalWithOverflowAndLongState.class));
        assertThat(FlatAggregationStateLayout.create(decimalFactories).orElseThrow().rowSize()).isEqualTo(17 + 24);

        // the view only sums its adds to the overflow, which its getter includes and its setter replaces, and the
        // sum passed on to the flat state while it is on another group lands on the group passed with it
        FlatAggregationStateLayout decimalLayout = FlatAggregationStateLayout.create(ImmutableList.of(decimalFactories.getFirst())).orElseThrow();
        FlatStateRows decimalRows = decimalLayout.createRows();
        GroupedAccumulatorState decimalGroupedState = getOnlyElement(decimalLayout.createStates(decimalRows));
        LongDecimalWithOverflowState decimalState = (LongDecimalWithOverflowState) decimalGroupedState;
        decimalGroupedState.ensureCapacity(10);
        decimalGroupedState.setGroupId(2);
        ViewClass decimalViewClass = decimalFactories.getFirst().viewClass();
        PendingAdd pendingOverflow = getOnlyElement(decimalViewClass.pendingAdds());
        LongDecimalWithOverflowState decimalView = (LongDecimalWithOverflowState) view(decimalViewClass, getOnlyElement(decimalLayout.placements()), decimalRows, 7, decimalGroupedState);
        decimalView.addOverflow(3);
        decimalView.addOverflow(4);
        assertThat(decimalView.getOverflow()).isEqualTo(7);
        decimalGroupedState.setGroupId(7);
        assertThat(decimalState.getOverflow()).isZero();
        decimalGroupedState.setGroupId(2);
        long pending = pending(pendingOverflow, decimalView);
        assertThat(pending).isEqualTo(7);
        addToOwner(pendingOverflow, decimalGroupedState, 7, pending);
        assertThat(decimalState.getOverflow()).isEqualTo(7);
        decimalGroupedState.setGroupId(2);
        assertThat(decimalState.getOverflow()).isZero();
        decimalView.setOverflow(5);
        assertThat(pending(pendingOverflow, decimalView)).isZero();
        assertThat(decimalView.getOverflow()).isEqualTo(5);

        // a row larger than a slab would make every slab a humongous allocation, so the states stay per field
        int statesPastSlab = MAX_SLAB_BYTES / (flatFactory.wideWidth() + flatFactory.narrowWidth()) + 1;
        assertThat(FlatAggregationStateLayout.create(nCopies(statesPastSlab, flatFactory))).isEmpty();

        // states with no fields in the row still get rows, of the one byte the records require
        FlatAggregationStateLayout emptyLayout = FlatAggregationStateLayout.create(nCopies(2, (FlatStateFactory<?>) StateCompiler.generateStateFactory(EmptyState.class))).orElseThrow();
        assertThat(emptyLayout.rowSize()).isEqualTo(1);

        assertThat(StateCompiler.generateStateFactory(TestComplexState.class)).isNotInstanceOf(FlatStateFactory.class);
        // a state that updates in a default method taking values stays per field, while one whose default
        // method takes only another state, to combine, can be flat
        assertThat(StateCompiler.generateStateFactory(VarianceState.class)).isNotInstanceOf(FlatStateFactory.class);
        assertThat(StateCompiler.generateStateFactory(NullableLongState.class)).isInstanceOf(FlatStateFactory.class);
    }

    // a row input function does to a view what the input function does to a state, for every type of field, and a function
    // that passes its state on, where the view would escape, has none
    @Test
    public void testRowInputFunction()
            throws Throwable
    {
        FlatStateFactory<?> factory = (FlatStateFactory<?>) StateCompiler.generateStateFactory(TestFlatState.class);
        MethodHandle inputFunction = methodHandle(TestStateCompiler.class, "updateEveryField", TestFlatState.class, long.class);
        MethodHandle rowInputFunction = factory.withInputFunction(inputFunction, UnaryOperator.identity()).rowInputFunction().orElseThrow();
        assertThat(rowInputFunction.type()).isEqualTo(inputFunction.type());

        // the second placement is at offsets other than zero
        FlatAggregationStateLayout layout = FlatAggregationStateLayout.create(nCopies(2, factory)).orElseThrow();
        FlatStateRows rows = layout.createRows();
        GroupedAccumulatorState flatState = layout.createStates(rows).getLast();
        flatState.ensureCapacity(3);
        TestFlatState view = (TestFlatState) view(factory.viewClass(), layout.placements().getLast(), rows, 1, flatState);
        TestFlatState expected = (TestFlatState) factory.createSingleState();
        for (long value : new long[] {5, -300, Long.MAX_VALUE}) {
            rowInputFunction.invokeExact(view, value);
            inputFunction.invokeExact(expected, value);
            assertThat(view.getLong()).isEqualTo(expected.getLong());
            assertThat(view.getDouble()).isEqualTo(expected.getDouble());
            assertThat(view.getInt()).isEqualTo(expected.getInt());
            assertThat(view.getByte()).isEqualTo(expected.getByte());
            assertThat(view.isFlag()).isEqualTo(expected.isFlag());
        }

        // every aggregation with the input function shares the copy
        assertThat(factory.withInputFunction(inputFunction, UnaryOperator.identity()).rowInputFunction()).containsSame(rowInputFunction);

        MethodHandle escaping = methodHandle(TestStateCompiler.class, "passState", TestFlatState.class, long.class);
        assertThat(factory.withInputFunction(escaping, UnaryOperator.identity()).rowInputFunction()).isEmpty();
        // a failure to copy is not an error, as the function still works with a view
        assertThat(factory.withInputFunction(identity(long.class), UnaryOperator.identity()).rowInputFunction()).isEmpty();
    }

    // a function with anything that a copy could do differently has no row input function
    @Test
    public void testUnsupportedRowInputFunctions()
            throws Throwable
    {
        FlatStateFactory<?> factory = (FlatStateFactory<?>) StateCompiler.withFlatStates(TestDefaultMethodState.class, FlattenableStateFactory.class)
                .apply(StateCompiler.generateStateFactory(TestDefaultMethodState.class));

        // a default method named as a setter is not the setter
        MethodHandle overload = factory.withInputFunction(methodHandle(RowInputFunctions.class, "overload", TestDefaultMethodState.class, long.class), UnaryOperator.identity()).rowInputFunction().orElseThrow();
        FlatAggregationStateLayout layout = FlatAggregationStateLayout.create(ImmutableList.of(factory)).orElseThrow();
        FlatStateRows rows = layout.createRows();
        GroupedAccumulatorState flatState = getOnlyElement(layout.createStates(rows));
        flatState.ensureCapacity(1);
        TestDefaultMethodState view = (TestDefaultMethodState) view(factory.viewClass(), getOnlyElement(layout.placements()), rows, 0, flatState);
        overload.invokeExact(view, 5L);
        assertThat(view.getValue()).isEqualTo(6);

        for (String name : ImmutableList.of("otherState", "synchronizedFunction", "synchronizedBlock", "recursion", "nonPublicCheck", "nonPublicLiteral")) {
            MethodHandle inputFunction = methodHandle(RowInputFunctions.class, name, TestDefaultMethodState.class, long.class);
            assertThat(factory.withInputFunction(inputFunction, UnaryOperator.identity()).rowInputFunction()).as(name).isEmpty();
        }
    }

    public static final class RowInputFunctions
    {
        private RowInputFunctions() {}

        public static void overload(TestDefaultMethodState state, long value)
        {
            state.setValue((byte) value);
        }

        public static void otherState(TestDefaultMethodState state, long value)
        {
            TestDefaultMethodState temporary = new OtherState();
            temporary.setValue((int) value);
            state.setValue(temporary.getValue());
        }

        public static synchronized void synchronizedFunction(TestDefaultMethodState state, long value)
        {
            state.setValue((int) value);
        }

        public static void synchronizedBlock(TestDefaultMethodState state, long value)
        {
            synchronized (RowInputFunctions.class) {
                state.setValue((int) value);
            }
        }

        public static void recursion(TestDefaultMethodState state, long value)
        {
            state.countDown(value);
        }

        public static void nonPublicCheck(TestDefaultMethodState state, long value)
        {
            state.setIfNonPublic(value);
        }

        public static void nonPublicLiteral(TestDefaultMethodState state, long value)
        {
            state.setNonPublicHash();
        }
    }

    public interface TestDefaultMethodState
            extends AccumulatorState
    {
        int getValue();

        void setValue(int value);

        default void setValue(byte value)
        {
            setValue(value + 1);
        }

        default void countDown(long value)
        {
            if (value > 0) {
                countDown(value - 1);
            }
        }

        default void setIfNonPublic(Object value)
        {
            if (value instanceof NonPublic) {
                setValue(1);
            }
        }

        default void setNonPublicHash()
        {
            setValue(NonPublic.class.hashCode());
        }
    }

    static final class NonPublic {}

    private static final class OtherState
            implements TestDefaultMethodState
    {
        private int value;

        @Override
        public int getValue()
        {
            return value;
        }

        @Override
        public void setValue(int value)
        {
            this.value = value;
        }

        @Override
        public long getEstimatedSize()
        {
            return 0;
        }
    }

    public static void updateEveryField(TestFlatState state, long value)
    {
        state.setLong(state.getLong() + value);
        state.setDouble(state.getDouble() - value);
        for (int i = 0; i < 3; i++) {
            state.setInt(state.getInt() * 31 + (int) value);
        }
        state.setByte((byte) (state.getByte() + value));
        state.setFlag(!state.isFlag() || value < 0);
        switch ((int) value) {
            case 5 -> state.setInt(state.getInt() + 1);
            case -300 -> state.setInt(state.getInt() - 1);
            default -> state.setInt(0);
        }
        switch ((int) (value & 3)) {
            case 0 -> state.setLong(state.getLong() + 10);
            case 1 -> state.setLong(state.getLong() + 20);
            case 2 -> state.setLong(state.getLong() + 30);
            default -> {}
        }
        try {
            state.setLong(Math.addExact(state.getLong(), value));
        }
        catch (ArithmeticException _) {
            state.setLong(-state.getLong());
        }
        // the value and the array are on the stack while the default methods run
        state.setDouble(value + new long[] {1, state.longPlusTwiceInt()}[1] * 0.5);
    }

    public static void passState(TestFlatState state, long value)
    {
        updateEveryField(state, value);
    }

    @Test
    public void testInvalidFlatStateDeclarations()
    {
        assertThatThrownBy(() -> StateCompiler.generateStateFactory(RarelyNonZeroDoubleState.class))
                .hasMessage("getValue does not return a long, but is annotated with @RarelyNonZero");
        assertThatThrownBy(() -> StateCompiler.generateStateFactory(RarelyNonZeroInitialValueState.class))
                .hasMessage("getValue is annotated with @RarelyNonZero, so it cannot have an initial value");
        assertThatThrownBy(() -> StateCompiler.generateStateFactory(RarelyNonZeroSetterState.class))
                .hasMessage("@RarelyNonZero not allowed on setter");
        // a hand-written factory can declare its states flattenable only if every field is fixed-width
        assertThatThrownBy(() -> StateCompiler.withFlatStates(SliceState.class, FlattenableStateFactory.class))
                .hasMessageContaining("field Slice is not fixed-width");
        assertThatThrownBy(() -> StateCompiler.withFlatStates(RarelyNonZeroTwoAddersState.class, FlattenableStateFactory.class))
                .hasMessageContaining("has more than one method that adds to a @RarelyNonZero field: [addFirst, addSecond]");
    }

    @Test
    public void testInOutFlatState()
    {
        // values of the last three types are objects kept in their flat form
        List<Type> types = ImmutableList.of(BIGINT, DOUBLE, BOOLEAN, createDecimalType(38, 2), TIMESTAMP_TZ_NANOS, UuidType.UUID);
        List<Block> values = ImmutableList.of(
                createLongsBlock(null, 5L, -3L),
                createDoublesBlock(null, 2.5, -0.5),
                createBooleansBlock(null, true, false),
                nativeValuesBlock(types.get(3), null, Int128.valueOf(5), Int128.valueOf("-1234567890123456789012345678901234567")),
                nativeValuesBlock(types.get(4), null, LongTimestampWithTimeZone.fromEpochMillisAndFraction(1_000, 123_000, UTC_KEY), LongTimestampWithTimeZone.fromEpochMillisAndFraction(-5, 999_000, getTimeZoneKey("Asia/Kathmandu"))),
                nativeValuesBlock(types.get(5), null, javaUuidToTrinoUuid(new UUID(1, 2)), javaUuidToTrinoUuid(new UUID(-3, 4))));

        List<AccumulatorStateFactory<InOut>> factories = types.stream()
                .map(StateCompiler::generateInOutStateFactory)
                .collect(toImmutableList());
        List<FlatStateFactory<?>> flatFactories = factories.stream()
                .map(factory -> (FlatStateFactory<?>) factory)
                .collect(toImmutableList());
        FlatAggregationStateLayout layout = FlatAggregationStateLayout.create(flatFactories).orElseThrow();
        // 8-byte bigint and double values, three 16-byte flat slots (one holds timestamp with time
        // zone's 12-byte flat form), then the six null flags and the boolean value, with no unused
        // bytes after them
        assertThat(layout.rowSize()).isEqualTo(71);
        FlatStateRows rows = layout.createRows();

        List<InOut> flatStates = layout.createStates(rows).stream()
                .map(InOut.class::cast)
                .collect(toImmutableList());
        List<InOut> bigArrayStates = new ArrayList<>();
        List<InOut> otherStates = new ArrayList<>();
        List<InOut> nullStates = new ArrayList<>();
        for (int i = 0; i < types.size(); i++) {
            bigArrayStates.add(factories.get(i).createGroupedState());
            InOut otherState = factories.get(i).createSingleState();
            otherState.set(values.get(i), 2);
            otherStates.add(otherState);
            nullStates.add(factories.get(i).createSingleState());
        }

        // cross the first slab's growth steps and a slab boundary
        int groupCount = rows.records().mask() + 1 + 3;
        for (int groupId = 0; groupId < groupCount; groupId++) {
            for (int i = 0; i < types.size(); i++) {
                for (InOut state : ImmutableList.of(flatStates.get(i), bigArrayStates.get(i))) {
                    GroupedAccumulatorState grouped = (GroupedAccumulatorState) state;
                    grouped.ensureCapacity(groupId + 1);
                    grouped.setGroupId(groupId);
                    switch ((groupId + i) % 5) {
                        case 0 -> {}
                        case 1 -> state.set(values.get(i), 1);
                        case 2 -> {
                            state.set(values.get(i), 2);
                            state.set(values.get(i), 0);
                        }
                        case 3 -> state.set(otherStates.get(i));
                        default -> {
                            state.set(values.get(i), 1);
                            state.set(nullStates.get(i));
                        }
                    }
                }
            }
        }

        for (int i = 0; i < types.size(); i++) {
            Type type = types.get(i);
            BlockBuilder flatOutput = type.createBlockBuilder(null, groupCount);
            BlockBuilder bigArrayOutput = type.createBlockBuilder(null, groupCount);
            for (int groupId = 0; groupId < groupCount; groupId++) {
                InOut flatState = flatStates.get(i);
                InOut bigArrayState = bigArrayStates.get(i);
                ((GroupedAccumulatorState) flatState).setGroupId(groupId);
                ((GroupedAccumulatorState) bigArrayState).setGroupId(groupId);
                assertThat(flatState.isNull()).isEqualTo(bigArrayState.isNull());
                assertThat(inOutValue(flatState)).isEqualTo(inOutValue(bigArrayState));
                flatState.get(flatOutput);
                bigArrayState.get(bigArrayOutput);
            }
            assertBlockEquals(type, flatOutput.build(), bigArrayOutput.build());
            assertThat(flatStates.get(i).getType()).isEqualTo(type);
        }

        assertThat(StateCompiler.generateInOutStateFactory(VARCHAR)).isNotInstanceOf(FlatStateFactory.class);
        // a row is rebuilt from its flat form on every read, so it keeps its own state
        assertThat(StateCompiler.generateInOutStateFactory(RowType.anonymousRow(BIGINT, DOUBLE))).isNotInstanceOf(FlatStateFactory.class);
        assertThat(StateCompiler.generateInOutStateFactory(new FixedWidthTypeWithoutFlatOperators())).isNotInstanceOf(FlatStateFactory.class);
    }

    // a view of the group's row at a state's placement, reading fields kept outside the row from the state
    private static AccumulatorState view(ViewClass viewClass, StatePlacement placement, FlatStateRows rows, int groupId, GroupedAccumulatorState state)
    {
        int base = rows.records().offset(groupId);
        try {
            return (AccumulatorState) viewClass.constructor().invokeExact(rows.records().slab(groupId), base + placement.wideOffset(), base + placement.narrowOffset(), groupId, state);
        }
        catch (Throwable e) {
            throwIfUnchecked(e);
            throw new RuntimeException(e);
        }
    }

    // the sum of a view's adds to a field kept outside the row, which the view's owner does not have yet
    private static long pending(PendingAdd pendingAdd, AccumulatorState view)
    {
        try {
            return (long) pendingAdd.pending().invokeExact(view);
        }
        catch (Throwable e) {
            throwIfUnchecked(e);
            throw new RuntimeException(e);
        }
    }

    // adds a view's pending sum to the field of the group through the owner, moving the owner to that group
    private static void addToOwner(PendingAdd pendingAdd, GroupedAccumulatorState owner, int groupId, long addend)
    {
        try {
            pendingAdd.addToOwner().invokeExact(owner, groupId, addend);
        }
        catch (Throwable e) {
            throwIfUnchecked(e);
            throw new RuntimeException(e);
        }
    }

    // the value through the typed getter that min, max, and copying from another state use
    private static Object inOutValue(InOut state)
    {
        InternalDataAccessor accessor = (InternalDataAccessor) state;
        Class<?> javaType = state.getType().getJavaType();
        if (javaType == long.class) {
            return accessor.getLongValue();
        }
        if (javaType == double.class) {
            return accessor.getDoubleValue();
        }
        if (javaType == boolean.class) {
            return accessor.getBooleanValue();
        }
        return accessor.getObjectValue();
    }

    private static Block nativeValuesBlock(Type type, Object... values)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, values.length);
        for (Object value : values) {
            writeNativeValue(type, blockBuilder, value);
        }
        return blockBuilder.build();
    }

    private static Slice toSlice(double... values)
    {
        Slice slice = Slices.allocate(values.length * Double.BYTES);
        SliceOutput output = slice.getOutput();
        for (double value : values) {
            output.writeDouble(value);
        }
        return slice;
    }

    public interface TestSimpleState
            extends AccumulatorState
    {
        long getLong();

        void setLong(long value);

        double getDouble();

        void setDouble(double value);
    }

    public interface TestFlatState
            extends AccumulatorState
    {
        @InitialLongValue(7)
        long getLong();

        void setLong(long value);

        @InitialDoubleValue(1.5)
        double getDouble();

        void setDouble(double value);

        @InitialBooleanValue(true)
        boolean isFlag();

        void setFlag(boolean value);

        byte getByte();

        void setByte(byte value);

        int getInt();

        void setInt(int value);

        @RarelyNonZero
        long getRare();

        void setRare(long value);

        default long twiceInt()
        {
            return getInt() * 2L;
        }

        default long longPlusTwiceInt()
        {
            long value = getLong();
            return value + twiceInt();
        }
    }

    public interface RarelyNonZeroTwoAddersState
            extends AccumulatorState
    {
        @RarelyNonZero
        long getFirst();

        void setFirst(long value);

        default void addFirst(long value)
        {
            setFirst(getFirst() + value);
        }

        @RarelyNonZero
        long getSecond();

        void setSecond(long value);

        default void addSecond(long value)
        {
            setSecond(getSecond() + value);
        }
    }

    public interface RarelyNonZeroDoubleState
            extends AccumulatorState
    {
        @RarelyNonZero
        double getValue();

        void setValue(double value);
    }

    public interface RarelyNonZeroInitialValueState
            extends AccumulatorState
    {
        @RarelyNonZero
        @InitialLongValue(1)
        long getValue();

        void setValue(long value);
    }

    public interface RarelyNonZeroSetterState
            extends AccumulatorState
    {
        long getValue();

        @RarelyNonZero
        void setValue(long value);
    }

    public interface TestComplexState
            extends AccumulatorState
    {
        double getDouble();

        void setDouble(double value);

        boolean getBoolean();

        void setBoolean(boolean value);

        long getLong();

        void setLong(long value);

        byte getByte();

        void setByte(byte value);

        int getInt();

        void setInt(int value);

        Slice getSlice();

        void setSlice(Slice slice);

        Slice getAnotherSlice();

        void setAnotherSlice(Slice slice);

        Slice getYetAnotherSlice();

        void setYetAnotherSlice(Slice slice);

        Block getBlock();

        void setBlock(Block block);

        SqlMap getSqlMap();

        void setSqlMap(SqlMap sqlMap);

        SqlRow getSqlRow();

        void setSqlRow(SqlRow sqlRow);
    }

    public interface BooleanState
            extends AccumulatorState
    {
        boolean isBoolean();

        void setBoolean(boolean value);
    }

    public interface ByteState
            extends AccumulatorState
    {
        byte getByte();

        void setByte(byte value);
    }

    public interface SliceState
            extends AccumulatorState
    {
        Slice getSlice();

        void setSlice(Slice slice);
    }

    public interface InitialValueState
            extends AccumulatorState
    {
        @InitialLongValue(42)
        long getLong();

        void setLong(long value);

        @InitialDoubleValue(1.5)
        double getDouble();

        void setDouble(double value);

        @InitialBooleanValue(true)
        boolean isFlag();

        void setFlag(boolean value);

        byte getByte();

        void setByte(byte value);

        int getInt();

        void setInt(int value);

        Slice getSlice();

        void setSlice(Slice value);

        Object getObject();

        void setObject(Object value);
    }

    public interface CopyableState
            extends AccumulatorState
    {
        long getLong();

        void setLong(long value);

        double getDouble();

        void setDouble(double value);

        boolean isFlag();

        void setFlag(boolean value);

        byte getByte();

        void setByte(byte value);

        int getInt();

        void setInt(int value);

        Block getBlock();

        void setBlock(Block block);
    }

    public interface EmptyState
            extends AccumulatorState {}

    public interface OrderedFieldsState
            extends AccumulatorState
    {
        Slice getZebra();

        void setZebra(Slice value);

        long getAlpha();

        void setAlpha(long value);

        double getMiddle();

        void setMiddle(double value);
    }

    /**
     * A plugin type that declares a fixed-size flat form but no flat read and write operators.
     */
    private static final class FixedWidthTypeWithoutFlatOperators
            extends AbstractType
            implements FixedWidthType
    {
        private FixedWidthTypeWithoutFlatOperators()
        {
            super(new TypeDescriptor("fixed_width_without_flat_operators"), Object.class, Int128ArrayBlock.class);
        }

        @Override
        public int getFixedSize()
        {
            return Int128.SIZE;
        }

        @Override
        public int getFlatFixedSize()
        {
            return Int128.SIZE;
        }

        @Override
        public BlockBuilder createBlockBuilder(BlockBuilderStatus blockBuilderStatus, int expectedEntries)
        {
            return new Int128ArrayBlockBuilder(blockBuilderStatus, expectedEntries);
        }

        @Override
        public BlockBuilder createFixedSizeBlockBuilder(int positionCount)
        {
            return new Int128ArrayBlockBuilder(null, positionCount);
        }

        @Override
        public Object getObjectValue(Block block, int position)
        {
            throw new UnsupportedOperationException();
        }
    }
}
