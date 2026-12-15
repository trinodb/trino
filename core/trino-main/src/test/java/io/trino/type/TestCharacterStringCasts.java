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
package io.trino.type;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.metadata.FunctionPreimages;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProjection;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.CharType;
import io.trino.spi.type.Type;
import io.trino.sql.InterpretedFunctionInvoker;
import io.trino.sql.gen.ColumnarProjectionAssertions;
import io.trino.sql.gen.ColumnarProjectionAssertions.Input;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Iterator;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.IntPredicate;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.LEGACY_VARCHAR_TO_CHAR_COERCION;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.scalar.CharacterStringCasts.varcharToVarcharSaturatedFloorCast;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.gen.ColumnarProjectionAssertions.varcharBlock;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.type.CharVarcharCoercion.LEGACY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestCharacterStringCasts
{
    private static final String NON_BMP_CHARACTER = new String(Character.toChars(0x1F50D));
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final ColumnarProjectionAssertions COLUMNAR = new ColumnarProjectionAssertions(FUNCTION_RESOLUTION);

    private QueryAssertions assertions;

    @BeforeAll
    public void init()
    {
        assertions = new QueryAssertions();
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testVarcharToVarcharCast()
    {
        // widening
        assertThat(assertions.expression("cast(a as varchar(20))")
                .binding("a", "'bar'"))
                .hasType(createVarcharType(20))
                .neverFails()
                .isEqualTo("bar");

        assertThat(assertions.expression("cast(cast(a as varchar(20)) as varchar(30))")
                .binding("a", "'bar'"))
                .hasType(createVarcharType(30))
                .isEqualTo("bar");

        assertThat(assertions.expression("cast(cast(a as varchar(20)) as varchar)")
                .binding("a", "'bar'"))
                .hasType(VARCHAR)
                .isEqualTo("bar");

        // narrowing (truncation)
        assertThat(assertions.expression("cast(a as varchar(3))")
                .binding("a", "'banana'"))
                .hasType(createVarcharType(3))
                .neverFails()
                .isEqualTo("ban");

        assertThat(assertions.expression("cast(cast(a as varchar(20)) as varchar(3))")
                .binding("a", "'banana'"))
                .hasType(createVarcharType(3))
                .isEqualTo("ban");
    }

    @Test
    public void testVarcharToCharCast()
    {
        // widening; VARCHAR -> CHAR is no longer an implicit coercion, but the explicit cast still pads/truncates and never fails
        assertThat(assertions.expression("cast(a as char(10))")
                .binding("a", "'bar  '"))
                .hasType(createCharType(10))
                .neverFails()
                .isEqualTo("bar       ");

        // narrowing (truncation)
        assertThat(assertions.expression("cast(a as char)")
                .binding("a", "'bar'"))
                .hasType(createCharType(1))
                .neverFails()
                .isEqualTo("b");

        assertThat(assertions.expression("cast(a as char)")
                .binding("a", "'   '"))
                .hasType(createCharType(1))
                .isEqualTo(" ");
    }

    @Test
    public void testCharToVarcharCast()
    {
        // widening; CHAR -> VARCHAR yields the unpadded value (trailing spaces are not re-introduced)
        assertThat(assertions.expression("cast(a as varchar(10))")
                .binding("a", "CAST('bar' AS char(5))"))
                .hasType(createVarcharType(10))
                .neverFails()
                .isEqualTo("bar");

        assertThat(assertions.expression("cast(cast(a as char(5)) as varchar(10))")
                .binding("a", "'bar'"))
                .hasType(createVarcharType(10))
                .isEqualTo("bar");

        assertThat(assertions.expression("cast(cast(a as char(5)) as varchar(1))")
                .binding("a", "'bar'"))
                .hasType(createVarcharType(1))
                .isEqualTo("b");

        assertThat(assertions.expression("cast(cast(a as char(5)) as varchar(2))")
                .binding("a", "'b'"))
                .hasType(createVarcharType(2))
                .isEqualTo("b");

        assertThat(assertions.expression("cast(cast(a as char(5)) as varchar(1))")
                .binding("a", "'b'"))
                .hasType(createVarcharType(1))
                .isEqualTo("b");

        assertThat(assertions.expression("cast(cast(a as char(3)) as varchar(3))")
                .binding("a", "'bar'"))
                .hasType(createVarcharType(3))
                .isEqualTo("bar");

        assertThat(assertions.expression("cast(cast(a as char(3)) as varchar(3))")
                .binding("a", "'b'"))
                .hasType(createVarcharType(3))
                .isEqualTo("b");

        // narrowing (truncation)
        assertThat(assertions.expression("cast(a as varchar(4))")
                .binding("a", "CAST('bar' AS char(5))"))
                .hasType(createVarcharType(4))
                .neverFails()
                .isEqualTo("bar");

        assertThat(assertions.expression("cast(a as varchar(2))")
                .binding("a", "CAST('bar' AS char(5))"))
                .hasType(createVarcharType(2))
                .neverFails()
                .isEqualTo("ba");
    }

    @Test
    public void testCharToCharCast()
    {
        // widening
        assertThat(assertions.expression("cast(a as char(10))")
                .binding("a", "CAST('bar' AS char(5))"))
                .hasType(createCharType(10))
                .neverFails()
                .isEqualTo("bar       ");

        // narrowing (truncation)
        assertThat(assertions.expression("cast(a as char(4))")
                .binding("a", "CAST('bar' AS char(5))"))
                .hasType(createCharType(4))
                .neverFails()
                .isEqualTo("bar ");

        assertThat(assertions.expression("cast(a as char(2))")
                .binding("a", "CAST('bar' AS char(5))"))
                .hasType(createCharType(2))
                .neverFails()
                .isEqualTo("ba");

        assertThat(assertions.expression("cast(a as char(2))")
                .binding("a", "CAST('a b' AS char(3))"))
                .hasType(createCharType(2))
                .neverFails()
                .isEqualTo("a ");
    }

    @Test
    public void testVarcharToVarcharSaturatedFloorCast()
    {
        assertVarcharToVarcharSaturatedFloorCast(4, "12345", "1234");
        assertVarcharToVarcharSaturatedFloorCast(5, "12345", "12345");
        assertVarcharToVarcharSaturatedFloorCast(6, "12345", "12345");

        assertVarcharToVarcharSaturatedFloorCast(4, "123  ", "123 ");
        assertVarcharToVarcharSaturatedFloorCast(5, "123  ", "123  ");

        assertVarcharToVarcharSaturatedFloorCast(4, "1234" + NON_BMP_CHARACTER, "1234");
        assertVarcharToVarcharSaturatedFloorCast(5, "1234" + NON_BMP_CHARACTER, "1234" + NON_BMP_CHARACTER);
        assertVarcharToVarcharSaturatedFloorCast(6, "1234" + NON_BMP_CHARACTER, "1234" + NON_BMP_CHARACTER);
    }

    private void assertVarcharToVarcharSaturatedFloorCast(int length, String baseString, String expected)
    {
        assertThat(varcharToVarcharSaturatedFloorCast(length, utf8Slice(baseString)))
                .isEqualTo(utf8Slice(expected));
    }

    @Test
    public void testLegacyCharPreimages()
    {
        String nonBmpCharacterMinusOne = new String(Character.toChars(0x1F50C));
        String maxCodePoint = new String(Character.toChars(Character.MAX_CODE_POINT));
        String codePointBeforeSpace = new String(Character.toChars(' ' - 1));

        assertLegacyCharPreimage(5, utf8Slice("123" + new String(Character.toChars(0xE000))), utf8Slice("123" + new String(Character.toChars(0xD7FF)) + maxCodePoint));

        // Truncation
        assertLegacyCharPreimage(4, utf8Slice("12345"), utf8Slice("1234"));

        // Size fits, preserved
        assertLegacyCharPreimage(4, utf8Slice("1234"), utf8Slice("1234"));
        assertLegacyCharPreimage(4, utf8Slice("123" + NON_BMP_CHARACTER), utf8Slice("123" + NON_BMP_CHARACTER));
        assertLegacyCharPreimage(4, utf8Slice("12" + NON_BMP_CHARACTER + "3"), utf8Slice("12" + NON_BMP_CHARACTER + "3"));

        // Size fits, preserved except char(4) representation has trailing spaces removed
        assertLegacyCharPreimage(4, utf8Slice("123 "), utf8Slice("123"));

        // Too short, casted back would be padded with ' ' and thus made greater (VarcharOperators.lessThan), so last character needs decrementing
        assertLegacyCharPreimage(4, utf8Slice("123"), utf8Slice("122" + maxCodePoint));
        assertLegacyCharPreimage(4, utf8Slice("12 "), utf8Slice("12" + codePointBeforeSpace + maxCodePoint));
        assertLegacyCharPreimage(4, utf8Slice("1  "), utf8Slice("1 " + codePointBeforeSpace + maxCodePoint));
        assertLegacyCharPreimage(4, utf8Slice(" "), utf8Slice(codePointBeforeSpace + maxCodePoint + maxCodePoint + maxCodePoint));
        assertLegacyCharPreimage(4, utf8Slice("12" + NON_BMP_CHARACTER), utf8Slice("12" + nonBmpCharacterMinusOne + maxCodePoint));
        assertLegacyCharPreimage(4, utf8Slice("1" + NON_BMP_CHARACTER + "3"), utf8Slice("1" + NON_BMP_CHARACTER + "2" + maxCodePoint));

        // Too short, casted back would be padded with ' ' and thus made greater (VarcharOperators.lessThan), previous to last needs decrementing since last is \0
        assertLegacyCharPreimage(4, utf8Slice("12\0"), utf8Slice("11" + maxCodePoint + maxCodePoint));
        assertLegacyCharPreimage(4, utf8Slice("1\0"), utf8Slice("0" + maxCodePoint + maxCodePoint + maxCodePoint));

        // Smaller than any char(4) casted back to varchar, so the result is lowest char(4) possible
        assertLegacyCharPreimage(4, utf8Slice("\0"), utf8Slice("\0\0\0\0"));
        assertLegacyCharPreimage(4, utf8Slice("\0\0"), utf8Slice("\0\0\0\0"));
        assertLegacyCharPreimage(4, utf8Slice(""), utf8Slice("\0\0\0\0"));
    }

    @Test
    public void testVarcharPreimages()
    {
        assertVarcharPreimage(4L, "12345", "1234");
        assertVarcharPreimage(5L, "12345", "12345");
        assertVarcharPreimage(6L, "12345", "12345");

        assertVarcharPreimage(4L, "123  ", "123 ");
        assertVarcharPreimage(5L, "123  ", "123  ");

        assertVarcharPreimage(4L, "1234" + NON_BMP_CHARACTER, "1234");
        assertVarcharPreimage(5L, "1234" + NON_BMP_CHARACTER, "1234" + NON_BMP_CHARACTER);
        assertVarcharPreimage(6L, "1234" + NON_BMP_CHARACTER, "1234" + NON_BMP_CHARACTER);
    }

    private void assertVarcharPreimage(long length, String baseString, String expected)
    {
        Domain result = Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(VARCHAR, utf8Slice(baseString))), false);
        var source = createVarcharType((int) length);
        assertThat(new FunctionPreimages(PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getTypeManager()).castPreimage(testSession(), result, source))
                .isEqualTo(Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(source, utf8Slice(expected))), false));
    }

    private void assertLegacyCharPreimage(int length, Slice value, Slice expectedBound)
    {
        Session session = Session.builder(testSession()).setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true").build();
        CharType source = createCharType(length);
        Domain result = Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(VARCHAR, value)), false);
        Slice roundTrip = (Slice) new InterpretedFunctionInvoker(PLANNER_CONTEXT.getFunctionManager()).invoke(
                PLANNER_CONTEXT.getMetadata().getCoercion(LEGACY, source, VARCHAR), session.toConnectorSession(), expectedBound);
        Domain expected = roundTrip.compareTo(value) > 0 ? Domain.none(source) : Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(source, expectedBound)), false);
        assertThat(new FunctionPreimages(PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getTypeManager()).castPreimage(session, result, source))
                .isEqualTo(expected);
    }

    @Test
    public void testColumnarCharacterStringCasts()
    {
        Type varchar4 = createVarcharType(4);
        Type varchar10 = createVarcharType(10);
        Type char4 = createCharType(4);
        Type char10 = createCharType(10);

        // Values of at most 10 code points, including trailing spaces, multibyte, non-BMP, and empty strings
        String[] varchar10Values = {
                "0123456789",
                "abc   ",
                "héllo wörl",
                "a  b  c   ",
                "",
                "   ",
                "1234" + NON_BMP_CHARACTER + "67890",
                "xy",
                "  ab  ",
                "😀😁😂😃😄",
        };
        Block varchar10Block = varcharBlock(varchar10Values.length, position -> position == 4, position -> varchar10Values[position]);
        Block shortVarcharBlock = varcharBlock(varchar10Values.length, position -> position == 4, position -> "ab" + (position % 3));
        Block char10Block = charBlock(char10, varchar10Values, position -> position == 4);
        Block char4Block = charBlock(char4, new String[] {"a", "ab", "hé", "1234", "", "xy", NON_BMP_CHARACTER + "a", "z", "cd", "😀😁"}, position -> position == 4);
        Block varchar4Block = varcharBlock(10, position -> position == 4, position -> position % 2 == 0 ? "ab  " : "hé" + (position % 3));

        // varchar(10) -> varchar(4): truncating and unchanged zero-copy cases
        COLUMNAR.assertEquivalent(
                COLUMNAR.cast(new Reference(varchar10, "x"), varchar4),
                new Input("x", varchar10, varchar10Block));
        COLUMNAR.assertEquivalent(
                COLUMNAR.cast(new Reference(varchar10, "x"), varchar4),
                new Input("x", varchar10, shortVarcharBlock));

        // varchar(4) -> varchar(10): widening REINTERPRET
        COLUMNAR.assertEquivalent(
                COLUMNAR.cast(new Reference(varchar4, "x"), varchar10),
                new Input("x", varchar4, varchar4Block));

        // char(10) -> char(4) and char(4) -> char(10)
        COLUMNAR.assertEquivalent(
                COLUMNAR.cast(new Reference(char10, "x"), char4),
                new Input("x", char10, char10Block));
        COLUMNAR.assertEquivalent(
                COLUMNAR.cast(new Reference(char4, "x"), char10),
                new Input("x", char4, char4Block));

        // varchar -> char: both narrowing and widening (trims trailing spaces)
        COLUMNAR.assertEquivalent(
                COLUMNAR.cast(new Reference(varchar10, "x"), char4),
                new Input("x", varchar10, varchar10Block));
        COLUMNAR.assertEquivalent(
                COLUMNAR.cast(new Reference(varchar4, "x"), char10),
                new Input("x", varchar4, varchar4Block));

        // char -> varchar under SQL_STANDARD
        COLUMNAR.assertEquivalent(
                COLUMNAR.cast(new Reference(char10, "x"), varchar4),
                new Input("x", char10, char10Block));
        COLUMNAR.assertEquivalent(
                COLUMNAR.cast(new Reference(char10, "x"), varchar10),
                new Input("x", char10, char10Block));
        COLUMNAR.assertEquivalent(
                COLUMNAR.cast(new Reference(char10, "x"), VARCHAR),
                new Input("x", char10, char10Block));

        // char -> varchar under LEGACY (pads with trailing spaces to min(x, y) code points)
        Session legacySession = Session.builder(testSession())
                .setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true")
                .build();
        ColumnarProjectionAssertions legacyColumnar = COLUMNAR.withSession(legacySession);
        legacyColumnar.assertEquivalent(
                legacyColumnar.cast(new Reference(char10, "x"), varchar4),
                new Input("x", char10, char10Block));
        legacyColumnar.assertEquivalent(
                legacyColumnar.cast(new Reference(char10, "x"), varchar10),
                new Input("x", char10, char10Block));
        legacyColumnar.assertEquivalent(
                legacyColumnar.cast(new Reference(char10, "x"), VARCHAR),
                new Input("x", char10, char10Block));

        // Verify legacy output is actually padded and survives null runs through one PageProcessor
        // (pages [NULL, NULL], ['x'], [NULL, NULL] trigger DictionaryAwarePageProjection fallback)
        PageProjection legacyUnbounded = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(
                        legacyColumnar.cast(new Reference(char10, "x"), VARCHAR),
                        ImmutableMap.of(new Symbol(char10, "x"), 0),
                        LEGACY,
                        Optional.empty())
                .get();
        PageProcessor processor = new PageProcessor(Optional.empty(), Optional.empty(), ImmutableList.of(legacyUnbounded), OptionalInt.empty());
        Block nullRun = RunLengthEncodedBlock.create(char10.createNullBlock(), 2);
        BlockBuilder singleValue = char10.createBlockBuilder(null, 1);
        char10.writeSlice(singleValue, utf8Slice("x"));

        Block firstResult = processSinglePage(processor, legacySession, new Page(nullRun));
        assertThat(firstResult.getPositionCount()).isEqualTo(2);
        assertThat(firstResult.isNull(0)).isTrue();
        assertThat(firstResult.isNull(1)).isTrue();

        Block secondResult = processSinglePage(processor, legacySession, new Page(singleValue.build()));
        assertThat(secondResult.getPositionCount()).isEqualTo(1);
        assertThat(VARCHAR.getSlice(secondResult, 0)).isEqualTo(utf8Slice("x         "));

        Block thirdResult = processSinglePage(processor, legacySession, new Page(nullRun));
        assertThat(thirdResult.getPositionCount()).isEqualTo(2);
        assertThat(thirdResult.isNull(0)).isTrue();
        assertThat(thirdResult.isNull(1)).isTrue();
    }

    private static Block charBlock(Type charType, String[] values, IntPredicate isNull)
    {
        BlockBuilder builder = charType.createBlockBuilder(null, values.length);
        for (int position = 0; position < values.length; position++) {
            if (isNull.test(position)) {
                builder.appendNull();
            }
            else {
                // Store canonical CHAR values without trailing spaces
                String trimmed = values[position].stripTrailing();
                charType.writeSlice(builder, utf8Slice(trimmed));
            }
        }
        return builder.build();
    }

    private static Block processSinglePage(PageProcessor processor, Session session, Page page)
    {
        Iterator<Optional<Page>> output = processor.process(
                session.toConnectorSession(),
                newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"),
                SourcePage.create(page));
        BlockBuilder builder = VARCHAR.createBlockBuilder(null, page.getPositionCount());
        while (output.hasNext()) {
            output.next().ifPresent(outputPage -> {
                Block block = outputPage.getBlock(0);
                builder.appendBlockRange(block, 0, block.getPositionCount());
            });
        }
        return builder.build();
    }
}
