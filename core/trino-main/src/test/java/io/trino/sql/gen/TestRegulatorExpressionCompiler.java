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
package io.trino.sql.gen;

import io.airlift.regulator.TrinoLikePattern;
import io.airlift.regulator.TrinoRegexp;
import io.airlift.slice.Slice;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.gen.columnar.ColumnarFilter;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.type.LikeLibrary;
import io.trino.type.LikePattern;
import io.trino.type.RegulatorRegexp;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.optimizer.IrExpressionOptimizer.newOptimizer;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static io.trino.type.LikeFunctions.LIKE_FUNCTION_NAME;
import static io.trino.type.LikeFunctions.likeVarchar;
import static io.trino.type.LikeLibrary.REGULATOR;
import static io.trino.type.LikeLibrary.TRINO;
import static io.trino.type.LikePatternType.LIKE_PATTERN;
import static io.trino.type.RegulatorRegexpType.REGULATOR_REGEXP;
import static java.lang.invoke.MethodType.methodType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestRegulatorExpressionCompiler
{
    private static final Reference VALUE = new Reference(VARCHAR, "value");
    private static final Map<Symbol, Integer> LAYOUT = Map.of(Symbol.from(VALUE), 0);

    private StandaloneQueryRunner queryRunner;
    private TestingFunctionResolution functionResolution;

    @BeforeAll
    public void setUp()
    {
        queryRunner = new StandaloneQueryRunner(TEST_SESSION, builder -> {
            builder.addProperty("regex-library", "REGULATOR");
            builder.addProperty("like-library", "REGULATOR");
        });
        functionResolution = new TestingFunctionResolution(queryRunner);
    }

    @AfterAll
    public void tearDown()
    {
        queryRunner.close();
        queryRunner = null;
        functionResolution = null;
    }

    @Test
    public void testBoundHandles()
            throws Throwable
    {
        Constant pattern = foldPattern(new Constant(VARCHAR, utf8Slice("^[ab]{2,3}$")));
        RegulatorRegexp regexp = (RegulatorRegexp) pattern.value();
        MethodHandle contains = bind("regexp_like", pattern);
        assertThat(regexp.regex().usesGeneratedBytecode()).isTrue();
        assertThat((boolean) contains.invokeExact(utf8Slice("aba"))).isTrue();
        assertThat((boolean) contains.invokeExact(utf8Slice("abc"))).isFalse();

        TrinoRegexp compiled = regexp.regex();
        MethodHandle count = bind("regexp_count", pattern);
        assertThat(regexp.regex()).isSameAs(compiled);
        assertThat((long) count.invokeExact(utf8Slice("aba"))).isEqualTo(1);
        assertThat((long) count.invokeExact(utf8Slice("abc"))).isZero();

        LikePattern like = LikePattern.compile("%ab_c%", Optional.empty(), REGULATOR);
        MethodHandle matches = bind(LIKE_FUNCTION_NAME, new Constant(LIKE_PATTERN, like));
        assertThat((boolean) matches.invokeExact(utf8Slice("xxabZcyy"))).isTrue();
        assertThat((boolean) matches.invokeExact(utf8Slice("xxabcyy"))).isFalse();
        TrinoLikePattern generated = like.regulatorMatcherWithGeneratedBytecode();
        assertThat(generated.usesGeneratedBytecode()).isTrue();
        assertThat(like.regulatorMatcherWithGeneratedBytecode()).isSameAs(generated);
        assertThat(likeVarchar(utf8Slice("xxabZcyy"), like)).isTrue();
        assertThat(likeVarchar(utf8Slice("xxabcyy"), like)).isFalse();
    }

    @Test
    public void testCompileFailureIsDeferredUntilEvaluation()
    {
        // This pattern parses successfully but exceeds Regulator's compilation memory limit.
        Constant pattern = foldPattern(new Constant(VARCHAR, utf8Slice("(\\p{L}\\p{N}){1000}")));
        PageFunctionCompiler compiler = functionResolution.getPageFunctionCompiler(10);
        Call call = expression("regexp_like", pattern);
        assertThat(project(compiler, call, (String) null).isNull(0)).isTrue();
        TrinoException failure = catchThrowableOfType(TrinoException.class, () -> project(compiler, call, "a1"));
        assertThat(failure.getErrorCode()).isEqualTo(INVALID_FUNCTION_ARGUMENT.toErrorCode());
        assertThat(failure).hasMessageContaining("memory limit");
        TrinoException repeated = catchThrowableOfType(TrinoException.class, () -> project(compiler, call, "b2"));
        assertThat(repeated.getCause()).isSameAs(failure.getCause());

        // The fallback must not prevent specialization of the next pattern.
        Constant valid = foldPattern(new Constant(VARCHAR, utf8Slice("^[ab]{2,3}$")));
        assertThat(BOOLEAN.getBoolean(project(compiler, expression("regexp_like", valid), "aba"), 0)).isTrue();
        assertThat(((RegulatorRegexp) valid.value()).regex().usesGeneratedBytecode()).isTrue();
    }

    @Test
    public void testConstantCharPattern()
    {
        Constant pattern = foldPattern(new Constant(createCharType(3), utf8Slice("a")));
        Block result = project(functionResolution.getPageFunctionCompiler(), expression("regexp_like", pattern), "a", "a  ");
        assertThat(BOOLEAN.getBoolean(result, 0)).isFalse();
        assertThat(BOOLEAN.getBoolean(result, 1)).isTrue();
    }

    @Test
    public void testOrdinaryCallsAreNotSpecialized()
    {
        ClassTemplateCache.Bindings bindings = ClassTemplateCache.Bindings.direct();
        ResolvedFunction regexpLike = functionResolution.resolveFunction("regexp_like", fromTypes(VARCHAR, REGULATOR_REGEXP));
        assertThat(RegulatorExpressionCompiler.bindPattern(bindings, regexpLike, List.of(VALUE, new Reference(REGULATOR_REGEXP, "pattern")))).isEmpty();
        assertThat(RegulatorExpressionCompiler.bindPattern(bindings, regexpLike, List.of(VALUE, new Constant(REGULATOR_REGEXP, null)))).isEmpty();

        ResolvedFunction like = functionResolution.resolveFunction(LIKE_FUNCTION_NAME, fromTypes(VARCHAR, LIKE_PATTERN));
        assertThat(RegulatorExpressionCompiler.bindPattern(bindings, like, List.of(VALUE, likePattern("a%", TRINO)))).isEmpty();

        ResolvedFunction charLike = functionResolution.resolveFunction(LIKE_FUNCTION_NAME, fromTypes(createCharType(3), LIKE_PATTERN));
        assertThat(RegulatorExpressionCompiler.bindPattern(bindings, charLike, List.of(new Reference(createCharType(3), "value"), likePattern("a%", REGULATOR)))).isEmpty();
        assertThat(bindings.isValueDependent()).isFalse();
    }

    @Test
    public void testProjectionBindsEachLikePattern()
    {
        PageFunctionCompiler compiler = functionResolution.getPageFunctionCompiler(10);
        Block first = project(compiler, expression(LIKE_FUNCTION_NAME, likePattern("f%b__", REGULATOR)), "foob", null);
        Block second = project(compiler, expression(LIKE_FUNCTION_NAME, likePattern("f%b", REGULATOR)), "foob", null);
        assertThat(BOOLEAN.getBoolean(first, 0)).isFalse();
        assertThat(BOOLEAN.getBoolean(second, 0)).isTrue();
        assertThat(second.isNull(1)).isTrue();
        assertThat(compiler.getProjectionTemplateCache().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getProjectionTemplateCache().size()).isZero();
    }

    @Test
    public void testDeserializedPatternReusesCompiledProjectionAndFilter()
    {
        Constant pattern = foldPattern(new Constant(VARCHAR, utf8Slice("^[ab]{2,3}$")));
        PageFunctionCompiler compiler = functionResolution.getPageFunctionCompiler(10);
        for (int task = 0; task < 2; task++) {
            Constant deserialized = new Constant(REGULATOR_REGEXP, REGULATOR_REGEXP.getObject(pattern.getValueAsBlock(), 0));
            Call call = expression("regexp_like", deserialized);
            compiler.compileProjection(call, LAYOUT, SQL_STANDARD, Optional.empty());
            compiler.compileFilter(call, LAYOUT, SQL_STANDARD, Optional.empty());
        }
        assertThat(compiler.getProjectionCache().getLoadCount()).isEqualTo(1);
        assertThat(compiler.getFilterCache().getLoadCount()).isEqualTo(1);
    }

    @Test
    public void testCountProjection()
    {
        Constant pattern = foldPattern(new Constant(VARCHAR, utf8Slice("^[ab]{2,3}$")));
        RegulatorRegexp restored = (RegulatorRegexp) REGULATOR_REGEXP.getObject(pattern.getValueAsBlock(), 0);
        Block result = project(functionResolution.getPageFunctionCompiler(), expression("regexp_count", new Constant(REGULATOR_REGEXP, restored)), "aba", "abc", null);
        assertThat(restored.regex().usesGeneratedBytecode()).isTrue();
        assertThat(BIGINT.getLong(result, 0)).isEqualTo(1);
        assertThat(BIGINT.getLong(result, 1)).isZero();
        assertThat(result.isNull(2)).isTrue();
    }

    @Test
    public void testColumnarFilterBindsEachRegexp()
    {
        ColumnarFilterCompiler compiler = functionResolution.getColumnarFilterCompiler(10);
        RegulatorRegexp first = RegulatorRegexp.parse(utf8Slice("^[ab]{2,3}$"));
        RegulatorRegexp second = RegulatorRegexp.parse(utf8Slice("^[cd]{2,3}$"));
        assertFilter(compiler, expression("regexp_like", new Constant(REGULATOR_REGEXP, first)), 0);
        assertFilter(compiler, expression("regexp_like", new Constant(REGULATOR_REGEXP, second)), 2);
        assertThat(first.regex().usesGeneratedBytecode()).isTrue();
        assertThat(second.regex().usesGeneratedBytecode()).isTrue();
        assertThat(compiler.getFilterTemplateCache().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getFilterTemplateCache().size()).isZero();
        assertFilter(compiler, expression(LIKE_FUNCTION_NAME, likePattern("c_d", REGULATOR)), 2);
    }

    @Test
    public void testNegatedColumnarFilter()
    {
        ColumnarFilterCompiler compiler = functionResolution.getColumnarFilterCompiler(10);
        RegulatorRegexp regexp = RegulatorRegexp.parse(utf8Slice("^[ab]{2,3}$"));
        assertFilter(
                compiler,
                not(functionResolution.getMetadata(), SQL_STANDARD, expression("regexp_like", new Constant(REGULATOR_REGEXP, regexp))),
                2);
        assertThat(regexp.regex().usesGeneratedBytecode()).isTrue();

        LikePattern like = LikePattern.compile("c_d", Optional.empty(), REGULATOR);
        assertFilter(
                compiler,
                not(functionResolution.getMetadata(), SQL_STANDARD, expression(LIKE_FUNCTION_NAME, new Constant(LIKE_PATTERN, like))),
                0);
        assertThat(like.regulatorMatcherWithGeneratedBytecode().usesGeneratedBytecode()).isTrue();
        assertThat(compiler.getFilterTemplateCache().size()).isZero();
    }

    private Constant foldPattern(Constant pattern)
    {
        return (Constant) newOptimizer(queryRunner.getPlannerContext())
                .process(new Cast(pattern, REGULATOR_REGEXP), TEST_SESSION, emptySymbolAllocator(), Map.of())
                .orElseThrow();
    }

    private static Constant likePattern(String pattern, LikeLibrary library)
    {
        return new Constant(LIKE_PATTERN, LikePattern.compile(pattern, Optional.empty(), library));
    }

    private Call expression(String name, Constant pattern)
    {
        return call(functionResolution.resolveFunction(name, fromTypes(VARCHAR, pattern.type())), VALUE, pattern);
    }

    private MethodHandle bind(String name, Constant pattern)
    {
        Call call = expression(name, pattern);
        ClassTemplateCache.Bindings bindings = ClassTemplateCache.Bindings.direct();
        MethodHandle handle = RegulatorExpressionCompiler.bindPattern(bindings, call.function(), call.arguments()).orElseThrow();
        assertThat(handle.type()).isEqualTo(methodType(call.type().getJavaType(), Slice.class));
        assertThat(bindings.isValueDependent()).isTrue();
        return handle;
    }

    private static Block project(PageFunctionCompiler compiler, Call expression, String... values)
    {
        PageProjection projection = compiler.compileProjection(expression, LAYOUT, SQL_STANDARD, Optional.empty()).get();
        SourcePage page = SourcePage.create(new Page(createStringsBlock(values)));
        return projection.project(SESSION, projection.getInputChannels().getInputChannels(page), SelectedPositions.positionsRange(0, values.length));
    }

    private static void assertFilter(ColumnarFilterCompiler compiler, Expression expression, int expectedPosition)
    {
        ColumnarFilter filter = compiler.generateFilter(SQL_STANDARD, expression, LAYOUT).orElseThrow().get();
        Block values = createStringsBlock("aba", null, "cdd");
        Block dictionary = DictionaryBlock.create(3, createStringsBlock("cdd", "aba", null), new int[] {1, 2, 0});
        for (Block block : List.of(values, dictionary)) {
            SourcePage input = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(block)));
            int[] positions = new int[3];
            assertThat(filter.filterPositionsRange(SESSION, positions, 0, 3, input)).isEqualTo(1);
            assertThat(positions[0]).isEqualTo(expectedPosition);
            assertThat(filter.filterPositionsList(SESSION, positions, new int[] {2, 1, 0}, 0, 3, input)).isEqualTo(1);
            assertThat(positions[0]).isEqualTo(expectedPosition);
        }
    }
}
