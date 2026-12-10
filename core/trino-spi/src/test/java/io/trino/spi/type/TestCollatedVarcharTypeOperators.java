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
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.SqlMap;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.predicate.ValueSet;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestCollatedVarcharTypeOperators
{
    // compares ASCII strings ignoring case
    private static final CollationComparison CASE_INSENSITIVE = new CollationComparison()
    {
        @Override
        public int compare(Slice left, Slice right)
        {
            return collationKey(left).compareTo(collationKey(right));
        }

        @Override
        public boolean equal(Slice left, Slice right)
        {
            return collationKey(left).equals(collationKey(right));
        }

        @Override
        public Slice collationKey(Slice value)
        {
            return utf8Slice(value.toStringUtf8().toLowerCase(ENGLISH));
        }
    };

    @Test
    void testOperatorsResolveTheCollation()
            throws Throwable
    {
        // a collated type names its collation; its operators compare as the type operators
        // resolve the collation
        VarcharType type = createVarcharType(10, Collation.of("ascii_ci"));
        TypeOperators typeOperators = new TypeOperators(_ -> CASE_INSENSITIVE);
        MethodHandle equal = typeOperators.getEqualOperator(type, simpleConvention(NULLABLE_RETURN, NEVER_NULL, NEVER_NULL));
        MethodHandle hash = typeOperators.getXxHash64Operator(type, simpleConvention(FAIL_ON_NULL, NEVER_NULL));
        MethodHandle comparison = typeOperators.getComparisonUnorderedLastOperator(type, simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL));
        assertThat((Boolean) equal.invokeExact(utf8Slice("Alice"), utf8Slice("ALICE"))).isTrue();
        assertThat((long) hash.invokeExact(utf8Slice("Alice"))).isEqualTo((long) hash.invokeExact(utf8Slice("ALICE")));
        assertThat((long) comparison.invokeExact(utf8Slice("alice"), utf8Slice("BOB"))).isNegative();

        assertThat(type.getCollation()).isEqualTo(Collation.of("ascii_ci"));
        assertThat(type.getDisplayName()).isEqualTo("varchar(10) COLLATE \"ascii_ci\"");
    }

    @Test
    void testWithoutCollationComparisons()
            throws Throwable
    {
        // type operators created without collation comparisons can read collated values, but
        // comparing them fails rather than comparing bytes
        VarcharType type = createVarcharType(10, Collation.of("ascii_ci"));
        TypeOperators typeOperators = new TypeOperators();
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 1);
        type.writeSlice(blockBuilder, utf8Slice("Alice"));
        MethodHandle read = typeOperators.getReadValueOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL));
        assertThat((Slice) read.invokeExact(blockBuilder.build(), 0)).isEqualTo(utf8Slice("Alice"));

        MethodHandle equal = typeOperators.getEqualOperator(type, simpleConvention(NULLABLE_RETURN, NEVER_NULL, NEVER_NULL));
        assertThatThrownBy(() -> {
            Boolean _ = (Boolean) equal.invokeExact(utf8Slice("Alice"), utf8Slice("ALICE"));
        })
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("created without collation comparisons");
    }

    @Test
    void testSharedCacheKeepsCollationsApart()
            throws Throwable
    {
        // type operators that share a cache but resolve collations differently each get their own
        // operators: the first to build one does not decide what the other gets
        ConcurrentHashMap<Object, Object> shared = new ConcurrentHashMap<>();
        BiFunction<Object, Supplier<Object>, Object> cache = (key, supplier) -> shared.computeIfAbsent(key, _ -> supplier.get());
        VarcharType type = createVarcharType(10, Collation.of("ascii_ci"));
        InvocationConvention convention = simpleConvention(NULLABLE_RETURN, NEVER_NULL, NEVER_NULL);

        MethodHandle unavailable = new TypeOperators(cache).getEqualOperator(type, convention);
        assertThatThrownBy(() -> {
            Boolean _ = (Boolean) unavailable.invokeExact(utf8Slice("Alice"), utf8Slice("ALICE"));
        }).isInstanceOf(IllegalStateException.class);

        MethodHandle equal = new TypeOperators(cache, _ -> CASE_INSENSITIVE).getEqualOperator(type, convention);
        assertThat((Boolean) equal.invokeExact(utf8Slice("Alice"), utf8Slice("ALICE"))).isTrue();
    }

    @Test
    void testCompositeTypesDoNotShareCollatedOperators()
            throws Throwable
    {
        // a composite type containing a collated string compares its elements as the type
        // operators asking resolve the collation, whichever type operators asked first
        for (boolean collatedFirst : new boolean[] {false, true}) {
            VarcharType element = createVarcharType(10, Collation.of("ascii_ci"));
            for (Type type : new Type[] {new ArrayType(element), RowType.anonymous(List.of(element)), new MapType(BigintType.BIGINT, element, new TypeOperators())}) {
                Block block = twoCaseVariants(type);
                InvocationConvention convention = simpleConvention(NULLABLE_RETURN, BLOCK_POSITION_NOT_NULL, BLOCK_POSITION_NOT_NULL);
                TypeOperators collated = new TypeOperators(_ -> CASE_INSENSITIVE);
                TypeOperators uncollated = new TypeOperators();
                if (collatedFirst) {
                    MethodHandle equal = collated.getEqualOperator(type, convention);
                    assertThat((Boolean) equal.invokeExact(block, 0, block, 1)).as(type.getDisplayName()).isTrue();
                    MethodHandle unavailable = uncollated.getEqualOperator(type, convention);
                    assertThatThrownBy(() -> {
                        Boolean _ = (Boolean) unavailable.invokeExact(block, 0, block, 1);
                    }).as(type.getDisplayName()).isInstanceOf(IllegalStateException.class);
                }
                else {
                    uncollated.getReadValueOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL));
                    MethodHandle equal = collated.getEqualOperator(type, convention);
                    assertThat((Boolean) equal.invokeExact(block, 0, block, 1)).as(type.getDisplayName()).isTrue();
                }
            }
        }
    }

    // two values of the type whose strings differ only in case: "Alice" and "ALICE"
    private static Block twoCaseVariants(Type type)
    {
        BlockBuilder builder = type.createBlockBuilder(null, 2);
        for (String value : new String[] {"Alice", "ALICE"}) {
            switch (builder) {
                case ArrayBlockBuilder array -> array.buildEntry(elements -> VarcharType.VARCHAR.writeSlice(elements, utf8Slice(value)));
                case RowBlockBuilder row -> row.buildEntry(fields -> VarcharType.VARCHAR.writeSlice(fields.getFirst(), utf8Slice(value)));
                case MapBlockBuilder map -> map.buildEntry((keys, values) -> {
                    BigintType.BIGINT.writeLong(keys, 1);
                    VarcharType.VARCHAR.writeSlice(values, utf8Slice(value));
                });
                default -> throw new IllegalArgumentException(type.getDisplayName());
            }
        }
        return builder.build();
    }

    @Test
    void testFlatMapsWithCollatedKeys()
            throws Throwable
    {
        // a map value hashes its keys when it is built, so reading one with collated keys from its
        // flat representation needs type operators with collation comparisons
        VarcharType key = createVarcharType(10, Collation.of("ascii_ci"));
        TypeOperators collated = new TypeOperators(_ -> CASE_INSENSITIVE);
        MapType type = new MapType(key, BigintType.BIGINT, collated);
        MapBlockBuilder builder = type.createBlockBuilder(null, 1);
        builder.buildEntry((keys, values) -> {
            key.writeSlice(keys, utf8Slice("Alice"));
            BigintType.BIGINT.writeLong(values, 1);
        });
        Block block = builder.build();
        byte[] fixed = new byte[type.getFlatFixedSize()];
        byte[] variable = new byte[type.getFlatVariableWidthSize(block, 0)];
        collated.getReadValueOperator(type, simpleConvention(FLAT_RETURN, BLOCK_POSITION)).invoke(block, 0, fixed, 0, variable, 0);

        SqlMap map = (SqlMap) collated.getReadValueOperator(type, simpleConvention(FAIL_ON_NULL, FLAT)).invoke(fixed, 0, variable, 0);
        assertThat(map.getSize()).isEqualTo(1);

        TypeOperators uncollated = new TypeOperators();
        MapType uncollatedType = new MapType(key, BigintType.BIGINT, uncollated);
        MethodHandle readFlat = uncollated.getReadValueOperator(uncollatedType, simpleConvention(FAIL_ON_NULL, FLAT));
        assertThatThrownBy(() -> readFlat.invoke(fixed, 0, variable, 0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("created without collation comparisons");
    }

    @Test
    void testValueSetsRejectCollatedStrings()
    {
        // value sets compare with type operators that have no collation comparisons, so a value set
        // of collated strings fails rather than ordering the strings by their bytes
        VarcharType type = createVarcharType(10, Collation.of("ascii_ci"));
        assertThatThrownBy(() -> ValueSet.of(type, utf8Slice("b"), utf8Slice("a")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("created without collation comparisons");
    }

    @Test
    void testDefaultCollation()
    {
        // the default collation is the existing type
        assertThat(createVarcharType(10, Collation.UCS_BASIC)).isEqualTo(createVarcharType(10));
        assertThat(createVarcharType(VarcharType.UNBOUNDED_LENGTH, Collation.UCS_BASIC)).isSameAs(VarcharType.VARCHAR);
        assertThat(createVarcharType(10, Collation.of("ascii_ci")).withCollation(Collation.UCS_BASIC)).isEqualTo(createVarcharType(10));
    }
}
