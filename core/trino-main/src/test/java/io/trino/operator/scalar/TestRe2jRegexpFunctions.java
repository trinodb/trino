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

import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionOptimizer;
import io.trino.sql.planner.Symbol;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.RegexLibrary.RE2J;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRe2jRegexpFunctions
        extends AbstractTestRegexpFunctions
{
    public TestRe2jRegexpFunctions()
    {
        super(RE2J);
    }

    @Test
    public void testCompiledRe2JRegexpUsesPerInstanceFactory()
            throws Throwable
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(assertions.getQueryRunner());
        FunctionManager functionManager = functions.getPlannerContext().getFunctionManager();
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        PageFunctionCompiler compiler = functions.getPageFunctionCompiler(100);

        ResolvedFunction regexpLike = functions.resolveFunction("regexp_like", fromTypes(VARCHAR, VARCHAR));
        Reference source = new Reference(VARCHAR, "s");
        Call call = new Call(regexpLike, List.of(source, new Constant(VARCHAR, utf8Slice("a.*"))));
        Call optimized = (Call) optimizer.process(call, testSession(), emptySymbolAllocator(), ImmutableMap.of()).orElseThrow();

        // RE2J stores only the prepared pattern slice in partial state and compiles a distinct Re2JRegexp per instance
        Object state = functionManager.requirePartialEvaluationState(optimized.function());
        assertThat(state).isInstanceOf(Slice.class);

        InvocationConvention convention = new InvocationConvention(List.of(NEVER_NULL), FAIL_ON_NULL, false, true);
        ScalarFunctionImplementation implementation = functionManager.getScalarFunctionImplementation(optimized.function(), convention);
        assertThat(implementation.getInstanceFactory()).isPresent();
        Object firstCompiled = implementation.getInstanceFactory().orElseThrow().invoke(state);
        Object secondCompiled = implementation.getInstanceFactory().orElseThrow().invoke(state);
        assertThat(firstCompiled).isInstanceOf(Re2JRegexp.class);
        assertThat(secondCompiled).isInstanceOf(Re2JRegexp.class);
        assertThat(firstCompiled).isNotSameAs(secondCompiled);

        Map<Symbol, Integer> layout = Map.of(new Symbol(VARCHAR, "s"), 0);
        Supplier<PageFilter> supplier = compiler.compileFilter(optimized, layout, SQL_STANDARD, Optional.empty());
        PageFilter first = supplier.get();
        PageFilter second = supplier.get();

        Block input = writeNativeValue(VARCHAR, utf8Slice("abc"));
        for (PageFilter filter : List.of(first, second)) {
            SourcePage page = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(input)));
            SelectedPositions selected = filter.filter(TestingConnectorSession.SESSION, page);
            assertThat(selected.size()).isEqualTo(1);
        }
    }
}
