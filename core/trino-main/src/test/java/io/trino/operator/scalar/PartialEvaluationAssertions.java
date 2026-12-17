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
import io.trino.Session;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionOptimizer;
import io.trino.sql.planner.Symbol;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that a function with partial evaluation returns the same result when the
 * specified arguments are compile-time constants (both compiled and interpreted) as when
 * they are runtime values, and that partial evaluation binds the expected constant positions.
 */
public final class PartialEvaluationAssertions
{
    private static final Session SESSION = testSession();

    private final TestingFunctionResolution functionResolution;
    private final IrExpressionOptimizer optimizer;
    private final PageFunctionCompiler pageFunctionCompiler;

    public PartialEvaluationAssertions(TestingFunctionResolution functionResolution)
    {
        this.functionResolution = requireNonNull(functionResolution, "functionResolution is null");
        this.optimizer = IrExpressionOptimizer.newOptimizer(functionResolution.getPlannerContext());
        this.pageFunctionCompiler = functionResolution.getPageFunctionCompiler();
    }

    public void assertParity(String functionName, Set<Integer> constantPositions, Typed... arguments)
    {
        assertParity(functionName, constantPositions, constantPositions, arguments);
    }

    public void assertParity(String functionName, Set<Integer> constantPositions, Set<Integer> expectedBoundPositions, Typed... arguments)
    {
        List<Type> types = List.of(arguments).stream().map(Typed::type).toList();
        ResolvedFunction function = functionResolution.resolveFunction(functionName, fromTypes(types));

        Expression runtimeExpression = buildCall(function, arguments, Set.of());
        Object runtimeResult = evaluateCompiled(runtimeExpression, function, arguments, Set.of(), true);

        Expression optimizedExpression = optimizeAndAssertBound(function, functionName, types, arguments, constantPositions, expectedBoundPositions);

        Object compiledColumnarResult = evaluateCompiled(optimizedExpression, function, arguments, constantPositions, true);
        assertThat(compiledColumnarResult)
                .describedAs("compiled (columnar on) %s(%s) with constant positions %s", functionName, types, constantPositions)
                .isEqualTo(runtimeResult);

        Object compiledRowResult = evaluateCompiled(optimizedExpression, function, arguments, constantPositions, false);
        assertThat(compiledRowResult)
                .describedAs("compiled (columnar off) %s(%s) with constant positions %s", functionName, types, constantPositions)
                .isEqualTo(runtimeResult);

        Object interpretedConstantResult = evaluateInterpreted(optimizedExpression, function.signature().getReturnType(), arguments, constantPositions);
        assertThat(interpretedConstantResult)
                .describedAs("interpreted %s(%s) with constant positions %s", functionName, types, constantPositions)
                .isEqualTo(runtimeResult);
    }

    public void assertMultiRowParity(String functionName, Set<Integer> constantPositions, List<Typed[]> rows)
    {
        assertThat(rows).isNotEmpty();
        Typed[] firstRow = rows.getFirst();
        List<Type> types = List.of(firstRow).stream().map(Typed::type).toList();
        ResolvedFunction function = functionResolution.resolveFunction(functionName, fromTypes(types));

        Expression runtimeExpression = buildCall(function, firstRow, Set.of());
        List<Object> runtimeResults = evaluateCompiledRows(runtimeExpression, function, rows, Set.of(), true);

        Expression optimizedExpression = optimizeAndAssertBound(function, functionName, types, firstRow, constantPositions, constantPositions);

        List<Object> compiledColumnarResults = evaluateCompiledRows(optimizedExpression, function, rows, constantPositions, true);
        assertThat(compiledColumnarResults)
                .describedAs("compiled multi-row (columnar on) %s(%s) with constant positions %s", functionName, types, constantPositions)
                .isEqualTo(runtimeResults);

        List<Object> compiledRowResults = evaluateCompiledRows(optimizedExpression, function, rows, constantPositions, false);
        assertThat(compiledRowResults)
                .describedAs("compiled multi-row (columnar off) %s(%s) with constant positions %s", functionName, types, constantPositions)
                .isEqualTo(runtimeResults);
    }

    public static Block project(PageFunctionCompiler compiler, Expression expression, Map<Symbol, Integer> layout, Page page)
    {
        return project(compiler, expression, layout, page, true);
    }

    public static Block project(PageFunctionCompiler compiler, Expression expression, Map<Symbol, Integer> layout, Page page, boolean columnarProjectionEnabled)
    {
        PageProjection projection = compiler
                .compileProjection(expression, layout, SQL_STANDARD, Optional.empty(), columnarProjectionEnabled)
                .get();
        SourcePage inputPage = projection.getInputChannels().getInputChannels(SourcePage.create(page));
        return projection.project(SESSION.toConnectorSession(), inputPage, SelectedPositions.positionsRange(0, page.getPositionCount()));
    }

    private Expression optimizeAndAssertBound(
            ResolvedFunction function,
            String functionName,
            List<Type> types,
            Typed[] arguments,
            Set<Integer> constantPositions,
            Set<Integer> expectedBoundPositions)
    {
        Expression rawConstantExpression = buildCall(function, arguments, constantPositions);
        Expression optimizedExpression = optimizer.process(rawConstantExpression, SESSION, emptySymbolAllocator(), ImmutableMap.of())
                .orElse(rawConstantExpression);

        assertThat(optimizedExpression)
                .describedAs("%s(%s) with constant positions %s should be partially evaluated", functionName, types, constantPositions)
                .isInstanceOfSatisfying(Call.class, call ->
                        assertThat(call.function().partialApplication())
                                .hasValueSatisfying(partial -> assertThat(Set.copyOf(partial.boundArguments().keySet()))
                                        .isEqualTo(expectedBoundPositions)));
        return optimizedExpression;
    }

    private static Call buildCall(ResolvedFunction function, Typed[] arguments, Set<Integer> constantPositions)
    {
        List<Expression> expressions = new ArrayList<>(arguments.length);
        for (int index = 0; index < arguments.length; index++) {
            Type argumentType = function.signature().getArgumentType(index);
            if (constantPositions.contains(index)) {
                expressions.add(new Constant(argumentType, arguments[index].value()));
            }
            else {
                expressions.add(new Reference(argumentType, "c" + index));
            }
        }
        return new Call(function, expressions);
    }

    private Object evaluateCompiled(Expression expression, ResolvedFunction function, Typed[] arguments, Set<Integer> constantPositions, boolean columnarProjectionEnabled)
    {
        return evaluateCompiledRows(expression, function, List.<Typed[]>of(arguments), constantPositions, columnarProjectionEnabled).getFirst();
    }

    private List<Object> evaluateCompiledRows(Expression expression, ResolvedFunction function, List<Typed[]> rows, Set<Integer> constantPositions, boolean columnarProjectionEnabled)
    {
        int rowCount = rows.size();
        Typed[] firstRow = rows.getFirst();
        List<Block> columns = new ArrayList<>();
        Map<Symbol, Integer> layout = new HashMap<>();
        for (int index = 0; index < firstRow.length; index++) {
            if (!constantPositions.contains(index)) {
                Type argumentType = function.signature().getArgumentType(index);
                layout.put(new Symbol(argumentType, "c" + index), columns.size());
                BlockBuilder builder = argumentType.createBlockBuilder(null, rowCount);
                for (Typed[] row : rows) {
                    writeNativeValue(argumentType, builder, row[index].value());
                }
                columns.add(builder.build());
            }
        }

        Page page = columns.isEmpty() ? new Page(rowCount) : new Page(rowCount, columns.toArray(Block[]::new));
        Block result = project(pageFunctionCompiler, expression, layout, page, columnarProjectionEnabled);
        Type returnType = function.signature().getReturnType();
        List<Object> results = new ArrayList<>(rowCount);
        for (int position = 0; position < rowCount; position++) {
            results.add(returnType.getObjectValue(result, position));
        }
        return results;
    }

    private Object evaluateInterpreted(Expression expression, Type returnType, Typed[] arguments, Set<Integer> constantPositions)
    {
        Map<String, Object> bindings = new HashMap<>();
        for (int index = 0; index < arguments.length; index++) {
            if (!constantPositions.contains(index)) {
                bindings.put("c" + index, arguments[index].value());
            }
        }
        Object rawValue = functionResolution.getPlannerContext().getExpressionEvaluator().evaluate(expression, SESSION, bindings);
        return returnType.getObjectValue(writeNativeValue(returnType, rawValue), 0);
    }

    public static Typed varchar(String value)
    {
        Slice slice = utf8Slice(value);
        return new Typed(createVarcharType(countCodePoints(slice)), slice);
    }

    public record Typed(Type type, Object value) {}
}
