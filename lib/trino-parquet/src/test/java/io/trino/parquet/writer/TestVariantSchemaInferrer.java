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
package io.trino.parquet.writer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Variant;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.ShreddedVariantTesting.createVariantBlock;
import static io.trino.parquet.writer.VariantSchemaInferrer.MAX_SAMPLE_ROWS;
import static io.trino.parquet.writer.VariantSchemaInferrer.inferSchema;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;

class TestVariantSchemaInferrer
{
    private static final Variant BYTE = Variant.ofByte((byte) 1);
    private static final Variant INT = Variant.ofInt(1);
    private static final Variant LONG = Variant.ofLong(1);
    private static final Variant STRING = Variant.ofString("x");
    private static final UntypedSchema UNTYPED = UntypedSchema.INSTANCE;

    @Test
    void testCommonType()
    {
        assertNotShredded(ImmutableList.of());
        assertNotShredded(Arrays.asList(null, null, Variant.NULL_VALUE));

        assertSchema(repeat(3, BYTE), primitive(TINYINT));
        // Nulls do not have a type
        assertSchema(Arrays.asList(null, Variant.NULL_VALUE, Variant.NULL_VALUE, BYTE), primitive(TINYINT));

        // The other values stay in the untyped column
        assertSchema(concat(repeat(8, STRING), repeat(2, INT)), primitive(VARCHAR));
        assertNotShredded(concat(repeat(7, STRING), repeat(3, INT)));

        // All integers fit the widest type, which can be rare
        assertSchema(concat(repeat(50, BYTE), repeat(50, INT)), primitive(INTEGER));
        assertSchema(concat(ImmutableList.of(LONG), repeat(99, BYTE)), primitive(BIGINT));
        // The conversion of an integer to floating point can lose digits
        assertNotShredded(concat(repeat(5, INT), repeat(5, Variant.ofDouble(1))));
        assertSchema(concat(repeat(1, INT), repeat(9, Variant.ofDouble(1))), primitive(DOUBLE));

        // Decimals need the same scale, and leave room for more digits
        assertSchema(ImmutableList.of(decimal("1.25"), decimal("1234567.89")), primitive(createDecimalType(9, 2)));
        assertSchema(ImmutableList.of(decimal("1.25"), decimal("12345678.90")), primitive(createDecimalType(18, 2)));
        assertSchema(ImmutableList.of(decimal("12345678901234567890.1")), primitive(createDecimalType(38, 1)));
        // The precision of the value is 1, but the type needs at least as many digits as its scale
        assertSchema(ImmutableList.of(decimal("0.0000000001")), primitive(createDecimalType(18, 10)));
        assertNotShredded(concat(repeat(5, decimal("1.2")), repeat(5, decimal("1.25"))));
    }

    @Test
    void testNestedValues()
    {
        Variant event = object(ImmutableMap.of(
                "id", LONG,
                "user", object(ImmutableMap.of("name", STRING, "active", Variant.ofBoolean(true))),
                "items", Variant.ofArray(ImmutableList.of(object(ImmutableMap.of("price", decimal("1.25")))))));
        assertSchema(ImmutableList.of(event), objectSchema(ImmutableMap.of(
                "id", primitive(BIGINT),
                "items", new ArraySchema(objectSchema(ImmutableMap.of("price", primitive(createDecimalType(9, 2)))), true),
                "user", objectSchema(ImmutableMap.of("active", primitive(BOOLEAN), "name", primitive(VARCHAR))))));

        // Nothing is known about the content of these containers
        assertNotShredded(ImmutableList.of(object(ImmutableMap.of())));
        assertNotShredded(ImmutableList.of(Variant.ofArray(ImmutableList.of())));
        // Splitting an array only helps if the elements have a type
        assertNotShredded(ImmutableList.of(Variant.ofArray(ImmutableList.of(STRING, INT))));
    }

    @Test
    void testFieldPresence()
    {
        // A rare field stays with the other rare fields. A common field without a common type gets an untyped column,
        // so it can be read without them.
        Variant common = object(ImmutableMap.of("a", INT, "mixed", STRING));
        Variant rare = object(ImmutableMap.of("a", INT, "mixed", INT, "rare", INT));
        VariantShreddingSchema schemaWithoutRare = objectSchema(ImmutableMap.of("a", primitive(INTEGER), "mixed", UNTYPED));
        assertSchema(concat(repeat(60, common), repeat(31, object(ImmutableMap.of("a", INT, "mixed", INT))), repeat(9, rare)), schemaWithoutRare);
        assertSchema(concat(repeat(60, common), repeat(30, object(ImmutableMap.of("a", INT, "mixed", INT))), repeat(10, rare)), objectSchema(ImmutableMap.of(
                "a", primitive(INTEGER),
                "mixed", UNTYPED,
                "rare", primitive(INTEGER))));

        // A Parquet column cannot have a name that is not valid UTF-8
        Variant invalidName = Variant.ofObject(ImmutableMap.of(utf8Slice("a"), INT, Slices.wrappedBuffer((byte) 0xFF), INT));
        assertSchema(ImmutableList.of(invalidName), objectSchema(ImmutableMap.of("a", primitive(INTEGER))));

        // The presence is relative to the objects that could have the field
        assertSchema(concat(ImmutableList.of(object(ImmutableMap.of("b", INT))), repeat(9, object(ImmutableMap.of("a", INT, "o", object(ImmutableMap.of("n", INT))))), repeat(1, Variant.NULL_VALUE)), objectSchema(ImmutableMap.of(
                "a", primitive(INTEGER),
                "b", primitive(INTEGER),
                "o", objectSchema(ImmutableMap.of("n", primitive(INTEGER))))));
    }

    @Test
    void testRareFields()
    {
        // The keys of a map are data, and different in every object
        assertSchema(
                IntStream.range(0, 100)
                        .mapToObj(row -> object(ImmutableMap.of("id", LONG, "scores", object(ImmutableMap.of("user" + row, INT)))))
                        .toList(),
                objectSchema(ImmutableMap.of("id", primitive(BIGINT), "scores", UNTYPED)));

        // Any number of rare fields does not affect the common ones
        Map<String, Variant> common = IntStream.range(0, 40).boxed().collect(toImmutableMap("common%02d"::formatted, _ -> INT));
        assertSchema(
                IntStream.range(0, 60)
                        .mapToObj(row -> object(ImmutableMap.<String, Variant>builder().putAll(common).put("rare" + row, INT).buildOrThrow()))
                        .toList(),
                objectSchema(ImmutableMap.copyOf(Maps.transformValues(common, _ -> primitive(INTEGER)))));
    }

    @Test
    void testLimits()
    {
        // Five levels of containers, because deeper fields are rarely used alone
        Variant deep = INT;
        VariantShreddingSchema expected = UNTYPED;
        for (int level = 7; level > 0; level--) {
            deep = object(ImmutableMap.of("level" + level, deep));
            if (level <= 5) {
                expected = objectSchema(ImmutableMap.of("level" + level, expected));
            }
        }
        assertSchema(ImmutableList.of(deep), expected);

        // The root and the 255 most common fields, where the name decides between fields that are equally common
        Map<String, Variant> first = IntStream.range(0, 300).boxed().collect(toImmutableMap("field%03d"::formatted, _ -> INT));
        Map<String, Variant> second = IntStream.range(200, 300).boxed().collect(toImmutableMap("field%03d"::formatted, _ -> INT));
        Map<String, VariantShreddingSchema> fields = Stream.concat(IntStream.range(0, 155).boxed(), IntStream.range(200, 300).boxed())
                .collect(toImmutableMap("field%03d"::formatted, _ -> primitive(INTEGER)));
        List<Variant> values = new ArrayList<>(ImmutableList.of(object(first), object(second)));
        assertSchema(values, objectSchema(fields));
        Collections.reverse(values);
        assertSchema(values, objectSchema(fields));

        // An object with too many names is a map
        Variant keys = object(IntStream.rangeClosed(0, 4096).boxed().collect(toImmutableMap("key%04d"::formatted, _ -> INT)));
        assertSchema(ImmutableList.of(object(ImmutableMap.of("keys", keys, "id", LONG))), objectSchema(ImmutableMap.of("id", primitive(BIGINT), "keys", UNTYPED)));

        // The rows can repeat a large array, and together have more elements than an integer can count
        Block largeArray = createVariantBlock(ImmutableList.of(Variant.ofArray(nCopies(600_000, BYTE))));
        assertThat(inferSchema(ImmutableList.of(RunLengthEncodedBlock.create(largeArray, MAX_SAMPLE_ROWS)))).contains(new ArraySchema(primitive(TINYINT), true));

        // The elements can be wide objects, and all of their fields count
        Map<String, Variant> wideObject = IntStream.range(0, 200).boxed().collect(toImmutableMap("field%03d"::formatted, _ -> INT));
        largeArray = createVariantBlock(ImmutableList.of(Variant.ofArray(nCopies(1000, object(wideObject)))));
        assertThat(inferSchema(ImmutableList.of(RunLengthEncodedBlock.create(largeArray, MAX_SAMPLE_ROWS))))
                .contains(new ArraySchema(objectSchema(ImmutableMap.copyOf(Maps.transformValues(wideObject, _ -> primitive(INTEGER)))), true));

        // An array whose elements do not have a common type does not use up the limit
        Variant mixedArray = Variant.ofArray(ImmutableList.of(STRING, INT));
        Map<String, Variant> arrays = IntStream.range(0, 255).boxed().collect(toImmutableMap("field%03d"::formatted, _ -> mixedArray));
        assertSchema(ImmutableList.of(object(arrays)), objectSchema(ImmutableMap.copyOf(Maps.transformValues(arrays, _ -> UNTYPED))));

        // The memory for a row with many different names is limited, and the other fields still get their columns
        Map<String, Variant> maps = IntStream.range(0, 40).boxed().collect(toImmutableMap("map%02d"::formatted, map -> object(
                IntStream.range(0, 1000).boxed().collect(toImmutableMap(key -> "key%02d_%03d".formatted(map, key), _ -> object(ImmutableMap.of("n", INT)))))));
        Map<String, Variant> user = ImmutableMap.of("user", object(ImmutableMap.of("id", LONG, "name", STRING)));
        Variant row = object(ImmutableMap.<String, Variant>builder().putAll(maps).putAll(user).buildOrThrow());
        expected = objectSchema(ImmutableMap.of("user", objectSchema(ImmutableMap.of("id", primitive(BIGINT), "name", primitive(VARCHAR)))));
        assertSchema(concat(ImmutableList.of(row), repeat(20, object(user))), expected);

        // The keys of a map are next to the fields of the event
        List<Variant> rowsWithKeys = IntStream.range(0, 400)
                .mapToObj(index -> object(ImmutableMap.<String, Variant>builder()
                        .put("kind", STRING)
                        .putAll(IntStream.range(0, 10).boxed().collect(toImmutableMap(key -> "user%03d_%d".formatted(index, key), _ -> object(
                                IntStream.range(0, 9).boxed().collect(toImmutableMap("property%d"::formatted, _ -> LONG))))))
                        .buildOrThrow()))
                .toList();
        List<Variant> rowsWithoutKeys = repeat(600, object(ImmutableMap.of("kind", STRING, "ms", LONG)));
        expected = objectSchema(ImmutableMap.of("kind", primitive(VARCHAR), "ms", primitive(BIGINT)));
        assertSchema(concat(rowsWithKeys, rowsWithoutKeys), expected);
        assertSchema(concat(rowsWithoutKeys, rowsWithKeys), expected);

        // The names can also be spread over many small maps, next to an object with more fields than any of them
        Variant resource = object(IntStream.range(0, 15).boxed().collect(toImmutableMap("property%02d"::formatted, _ -> LONG)));
        Variant accounts = object(IntStream.range(0, 50).boxed().collect(toImmutableMap("account%02d"::formatted, account -> object(
                IntStream.range(0, 50).boxed().collect(toImmutableMap(key -> "resource%02d_%02d".formatted(account, key), _ -> resource))))));
        Map<String, Variant> event = IntStream.range(0, 60).boxed().collect(toImmutableMap("field%02d"::formatted, _ -> LONG));
        row = object(ImmutableMap.<String, Variant>builder().put("by_account", accounts).putAll(event).buildOrThrow());
        Variant rowWithoutAccounts = object(ImmutableMap.<String, Variant>builder().put("by_account", object(ImmutableMap.of())).putAll(event).buildOrThrow());
        expected = objectSchema(ImmutableMap.<String, VariantShreddingSchema>builder()
                .put("by_account", UNTYPED)
                .putAll(Maps.transformValues(event, _ -> primitive(BIGINT)))
                .buildOrThrow());
        assertSchema(concat(ImmutableList.of(row), repeat(20, rowWithoutAccounts)), expected);
        assertSchema(concat(repeat(20, rowWithoutAccounts), ImmutableList.of(row)), expected);
    }

    private static void assertNotShredded(List<Variant> values)
    {
        assertThat(inferSchema(ImmutableList.of(createVariantBlock(values)))).isEmpty();
    }

    private static void assertSchema(List<Variant> values, VariantShreddingSchema expected)
    {
        assertThat(inferSchema(ImmutableList.of(createVariantBlock(values)))).contains(expected);
    }

    private static List<Variant> repeat(int count, Variant value)
    {
        return nCopies(count, value);
    }

    @SafeVarargs
    private static List<Variant> concat(List<Variant>... values)
    {
        return Stream.of(values).flatMap(List::stream).toList();
    }

    private static Variant decimal(String value)
    {
        return Variant.ofDecimal(new BigDecimal(value));
    }

    private static Variant object(Map<String, Variant> fields)
    {
        return Variant.ofObject(fields.entrySet().stream()
                .collect(toImmutableMap(entry -> utf8Slice(entry.getKey()), Map.Entry::getValue)));
    }

    private static PrimitiveSchema primitive(Type type)
    {
        return new PrimitiveSchema(type, true);
    }

    /// The fields must be sorted by name.
    private static ObjectSchema objectSchema(Map<String, VariantShreddingSchema> fields)
    {
        return new ObjectSchema(
                fields.entrySet().stream()
                        .map(entry -> new ObjectSchema.Field(utf8Slice(entry.getKey()), entry.getValue()))
                        .toList(),
                true);
    }
}
