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
package io.trino.sql.gen.columnar;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.SelectedPositions;
import io.trino.simd.SimdSupport;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.LikeLibrary;
import io.trino.type.LikePattern;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static io.trino.type.LikeFunctions.LIKE_FUNCTION_NAME;
import static io.trino.type.LikePatternType.LIKE_PATTERN;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

final class TestVarcharContainsColumnarFilter
{
    private static final int BLOCK_OFFSET = 37;
    private static final int POSITION_COUNT = 400;
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final ColumnarFilterCompiler COMPILER = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
    private static final ColumnarFilterCompiler VECTORIZED_COMPILER = COMPILER.withVectorizedFilters(SimdSupport.ALL);
    // Characters of 1 to 4 bytes, and a wildcard that the pattern escapes. With so few characters, values often
    // contain the literal, and a literal often starts in one value and ends in the next.
    private static final List<String> CHARACTERS = ImmutableList.of("a", "b", "%", "é", "€", "😀");

    @Test
    void testSelectsSamePositionsAsLikeMatcher()
    {
        Random random = new Random(42);
        // Short values put many values in one vector, long values match in the vector loop of a single value
        for (int maxCharacters : new int[] {3, 10, 120}) {
            List<String> values = IntStream.range(0, BLOCK_OFFSET + POSITION_COUNT)
                    .mapToObj(_ -> randomString(random, random.nextInt(maxCharacters + 1)))
                    .collect(toImmutableList());
            // Random literals, and parts of the values, which are found and can be longer than a vector
            List<String> literals = Stream.concat(
                            IntStream.range(0, 30).mapToObj(_ -> randomString(random, 1 + random.nextInt(5))),
                            IntStream.range(0, 10).mapToObj(_ -> randomPart(random, values)))
                    .collect(toImmutableList());
            assertSamePositions(random, values.stream().map(value -> value.getBytes(UTF_8)).toList(), literals);
        }
    }

    // The filter compares bytes, like the LIKE matcher does, also where the values are not valid UTF-8
    @Test
    void testSelectsSamePositionsForInvalidUtf8()
    {
        Random random = new Random(42);
        byte[] alphabet = "aé".getBytes(UTF_8);
        List<byte[]> values = IntStream.range(0, BLOCK_OFFSET + POSITION_COUNT)
                .mapToObj(_ -> {
                    byte[] value = new byte[random.nextInt(12)];
                    for (int i = 0; i < value.length; i++) {
                        value[i] = alphabet[random.nextInt(alphabet.length)];
                    }
                    return value;
                })
                .toList();
        assertSamePositions(random, values, ImmutableList.of("a", "é", "aé", "éa", "éé"));
    }

    // Text that repeats most of a long literal passes the anchor comparison at most positions
    @Test
    void testSelectsSamePositionsForRepetitiveText()
    {
        Random random = new Random(42);
        String literal = "01".repeat(100) + "e1";
        List<byte[]> values = IntStream.range(0, BLOCK_OFFSET + POSITION_COUNT)
                .mapToObj(_ -> {
                    String value = "01".repeat(random.nextInt(250));
                    if (random.nextInt(4) == 0) {
                        value += "e1" + "01".repeat(random.nextInt(10));
                    }
                    return value.getBytes(UTF_8);
                })
                .toList();
        assertSamePositions(random, values, ImmutableList.of(literal, "01".repeat(20) + "e", "1e1"));
    }

    @Test
    void testAnchorsAreRareDistinctBytes()
    {
        // 'g' and 'l' are rarer in URLs than '.', 'o' and 'e'
        assertThat(anchorBytes(".google.")).containsExactlyInAnyOrder((int) 'g', (int) 'l');
        // Continuation bytes are rarer than lead bytes, which start most characters of text in one script
        assertThat(anchorBytes("да")).containsExactlyInAnyOrder(0xB4, 0xB0);
        assertThat(anchorBytes("日本")).containsExactlyInAnyOrder(0x97, 0xAC);
        // A literal of one repeated byte has two different anchor offsets where it can
        assertThat(VarcharContainsColumnarFilter.anchorOffsets("aaaa".getBytes(UTF_8))).doesNotHaveDuplicates();
        assertThat(VarcharContainsColumnarFilter.anchorOffsets("a".getBytes(UTF_8))).containsExactly(0, 0);
    }

    @Test
    void testOnlyContainsPatternsUseFilter()
    {
        assertThat(compile(VECTORIZED_COMPILER, like(VARCHAR, "%ab%", Optional.empty()))).isInstanceOf(VarcharContainsColumnarFilter.class);
        assertThat(compile(VECTORIZED_COMPILER, like(VARCHAR, "%%a#%%%", Optional.of('#')))).isInstanceOf(VarcharContainsColumnarFilter.class);
        assertThat(compile(VECTORIZED_COMPILER, not(FUNCTION_RESOLUTION.getMetadata(), SQL_STANDARD, like(VARCHAR, "%ab%", Optional.empty())))).isInstanceOf(VarcharContainsColumnarFilter.class);
        assertThat(compile(COMPILER, like(VARCHAR, "%ab%", Optional.empty()))).isNotInstanceOf(VarcharContainsColumnarFilter.class);

        for (String pattern : ImmutableList.of("ab", "ab%", "%ab", "%a_b%", "%a%b%", "_ab%", "%")) {
            assertThat(compile(VECTORIZED_COMPILER, like(VARCHAR, pattern, Optional.empty())))
                    .as(pattern)
                    .isNotInstanceOf(VarcharContainsColumnarFilter.class);
        }
        // A char value is padded with spaces before it is matched
        assertThat(compile(VECTORIZED_COMPILER, createCharType(3), like(createCharType(3), "%ab%", Optional.empty()))).isNotInstanceOf(VarcharContainsColumnarFilter.class);
    }

    @Test
    void testFilterEvaluatorSelectsSamePositions()
    {
        Random random = new Random(42);
        List<String> values = IntStream.range(0, POSITION_COUNT)
                .mapToObj(_ -> randomString(random, random.nextInt(6)))
                .collect(toImmutableList());
        Block flat = createBlock(values.stream().map(value -> value.getBytes(UTF_8)).toList(), Optional.of(random.longs(wordsForBits(POSITION_COUNT)).toArray()));
        Block dictionary = DictionaryBlock.create(POSITION_COUNT, flat, random.ints(POSITION_COUNT, 0, POSITION_COUNT).toArray());
        Block runLength = RunLengthEncodedBlock.create(VARCHAR, utf8Slice("éa€"), POSITION_COUNT);
        int[] everyThirdPosition = IntStream.range(0, POSITION_COUNT / 3).map(index -> index * 3).toArray();
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(VARCHAR, "x"), 0);

        for (Expression filter : ImmutableList.of(like(VARCHAR, "%a€%", Optional.empty()), not(FUNCTION_RESOLUTION.getMetadata(), SQL_STANDARD, like(VARCHAR, "%a€%", Optional.empty())))) {
            for (Block block : ImmutableList.of(flat, dictionary, runLength)) {
                SourcePage page = SourcePage.create(new Page(block));
                for (SelectedPositions active : ImmutableList.of(positionsRange(5, POSITION_COUNT - 5), positionsList(everyThirdPosition, 1, everyThirdPosition.length - 1))) {
                    List<int[]> selected = ImmutableList.of(COMPILER, VECTORIZED_COMPILER).stream()
                            .map(compiler -> createColumnarFilterEvaluator(getCharVarcharCoercion(TEST_SESSION), filter, layout, compiler, false, false).orElseThrow().get())
                            .map(evaluator -> evaluator.evaluate(SESSION, active, page).selectedPositions())
                            .map(positions -> IntStream.range(0, positions.size()).map(positions::position).toArray())
                            .toList();
                    assertThat(selected.get(1))
                            .as("%s, %s, %s", filter, block, active)
                            .isEqualTo(selected.get(0));
                }
            }
        }
    }

    // The unsigned values of the anchor bytes
    private static int[] anchorBytes(String literal)
    {
        byte[] bytes = literal.getBytes(UTF_8);
        return Arrays.stream(VarcharContainsColumnarFilter.anchorOffsets(bytes))
                .map(offset -> bytes[offset] & 0xFF)
                .toArray();
    }

    private static void assertSamePositions(Random random, List<byte[]> values, List<String> literals)
    {
        for (Optional<long[]> validity : ImmutableList.of(Optional.<long[]>empty(), Optional.of(random.longs(wordsForBits(values.size())).toArray()))) {
            Block block = createBlock(values, validity).getRegion(BLOCK_OFFSET, POSITION_COUNT);
            SourcePage page = SourcePage.create(new Page(block));
            for (String literal : literals) {
                String pattern = "%" + literal.replace("#", "##").replace("%", "#%").replace("_", "#_") + "%";
                for (LikeLibrary library : LikeLibrary.values()) {
                    Expression like = like(VARCHAR, pattern, Optional.of('#'), library);
                    for (Expression filter : ImmutableList.of(like, not(FUNCTION_RESOLUTION.getMetadata(), SQL_STANDARD, like))) {
                        ColumnarFilter fallback = compile(COMPILER, filter);
                        ColumnarFilter contains = compile(VECTORIZED_COMPILER, filter);
                        assertThat(contains).isInstanceOf(VarcharContainsColumnarFilter.class);
                        for (int offset : new int[] {0, 1, 63}) {
                            for (int size : new int[] {0, 1, 2, 17, 64, POSITION_COUNT - offset}) {
                                int[] expected = new int[size];
                                int[] actual = new int[size];
                                int expectedCount = fallback.filterPositionsRange(SESSION, expected, offset, size, page);
                                int actualCount = contains.filterPositionsRange(SESSION, actual, offset, size, page);
                                assertThat(Arrays.copyOf(actual, actualCount))
                                        .as("%s, %s, offset %s, size %s", filter, library, offset, size)
                                        .isEqualTo(Arrays.copyOf(expected, expectedCount));
                            }
                        }
                    }
                }
            }
        }
    }

    // The values sit inside a larger array, between bytes that would complete a match, which the filter must not read
    private static Block createBlock(List<byte[]> values, Optional<long[]> validity)
    {
        byte[] padding = "a€%😀é".repeat(2).getBytes(UTF_8);
        int[] offsets = new int[values.size() + 1];
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bytes.writeBytes(padding);
        for (int i = 0; i < values.size(); i++) {
            bytes.writeBytes(values.get(i));
            offsets[i + 1] = bytes.size() - padding.length;
        }
        bytes.writeBytes(padding);
        Slice slice = Slices.wrappedBuffer(bytes.toByteArray(), padding.length, offsets[values.size()]);
        return new VariableWidthBlock(values.size(), slice, offsets, validity);
    }

    private static String randomPart(Random random, List<String> values)
    {
        String value = values.get(random.nextInt(values.size()));
        while (value.isEmpty()) {
            value = values.get(random.nextInt(values.size()));
        }
        int[] codePoints = value.codePoints().toArray();
        int start = random.nextInt(codePoints.length);
        int end = start + 1 + random.nextInt(codePoints.length - start);
        return new String(codePoints, start, end - start);
    }

    private static String randomString(Random random, int length)
    {
        StringBuilder value = new StringBuilder();
        for (int i = 0; i < length; i++) {
            value.append(CHARACTERS.get(random.nextInt(CHARACTERS.size())));
        }
        return value.toString();
    }

    private static Expression like(Type type, String pattern, Optional<Character> escape)
    {
        return like(type, pattern, escape, LikeLibrary.TRINO);
    }

    private static Expression like(Type type, String pattern, Optional<Character> escape, LikeLibrary library)
    {
        Constant likePattern = new Constant(LIKE_PATTERN, LikePattern.compile(pattern, escape, library));
        return call(FUNCTION_RESOLUTION.resolveFunction(LIKE_FUNCTION_NAME, fromTypes(type, LIKE_PATTERN)), new Reference(type, "x"), likePattern);
    }

    private static ColumnarFilter compile(ColumnarFilterCompiler compiler, Expression expression)
    {
        return compile(compiler, VARCHAR, expression);
    }

    private static ColumnarFilter compile(ColumnarFilterCompiler compiler, Type type, Expression expression)
    {
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(type, "x"), 0);
        return compiler.generateFilter(getCharVarcharCoercion(TEST_SESSION), expression, layout).orElseThrow().get();
    }
}
