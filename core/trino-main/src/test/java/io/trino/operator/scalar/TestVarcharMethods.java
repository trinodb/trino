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
import io.trino.execution.warnings.WarningCollector;
import io.trino.metadata.FunctionResolver;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.security.AllowAllAccessControl;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionOptimizer;
import io.trino.sql.query.QueryAssertions;
import io.trino.sql.tree.QualifiedName;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestVarcharMethods
{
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
    public void testLength()
    {
        assertThat(assertions.expression("'foo'.length()"))
                .matches("length('foo')");
    }

    @Test
    public void testReplace()
    {
        assertThat(assertions.expression("'abcba'.replace('b')"))
                .matches("replace('abcba', 'b')");
        assertThat(assertions.expression("'abc'.replace('b', 'xx')"))
                .matches("replace('abc', 'b', 'xx')");
    }

    @Test
    public void testReverse()
    {
        assertThat(assertions.expression("'abc'.reverse()"))
                .matches("reverse('abc')");
    }

    @Test
    public void testStrpos()
    {
        assertThat(assertions.expression("'hello'.strpos('l')"))
                .matches("strpos('hello', 'l')");
        assertThat(assertions.expression("'hello'.strpos('l', 2)"))
                .matches("strpos('hello', 'l', 2)");
    }

    @Test
    public void testSubstring()
    {
        assertThat(assertions.expression("'hello'.substring(2)"))
                .matches("substring('hello', 2)");
        assertThat(assertions.expression("'hello'.substring(2, 3)"))
                .matches("substring('hello', 2, 3)");
    }

    @Test
    public void testSplit()
    {
        assertThat(assertions.expression("'a,b,c'.split(',')"))
                .matches("split('a,b,c', ',')");
        assertThat(assertions.expression("'a,b,c'.split(',', 2)"))
                .matches("split('a,b,c', ',', 2)");
    }

    @Test
    public void testTrims()
    {
        assertThat(assertions.expression("'  x '.trim()"))
                .matches("trim('  x ')");
        assertThat(assertions.expression("'xxhixx'.trim('x')"))
                .matches("trim('xxhixx', 'x')");
        assertThat(assertions.expression("'  x '.ltrim()"))
                .matches("ltrim('  x ')");
        assertThat(assertions.expression("'  x '.rtrim()"))
                .matches("rtrim('  x ')");
        assertThat(assertions.expression("'xxhixx'.ltrim('x')"))
                .matches("ltrim('xxhixx', 'x')");
        assertThat(assertions.expression("'xxhixx'.rtrim('x')"))
                .matches("rtrim('xxhixx', 'x')");
    }

    @Test
    public void testLowerUpper()
    {
        assertThat(assertions.expression("'AbC'.lower()"))
                .matches("lower('AbC')");
        assertThat(assertions.expression("'AbC'.upper()"))
                .matches("upper('AbC')");
    }

    @Test
    public void testPad()
    {
        assertThat(assertions.expression("'hi'.lpad(5, '*')"))
                .matches("lpad('hi', 5, '*')");
        assertThat(assertions.expression("'hi'.rpad(5, '*')"))
                .matches("rpad('hi', 5, '*')");
    }

    @Test
    public void testToUtf8()
    {
        assertThat(assertions.expression("'abc'.to_utf8()"))
                .matches("to_utf8('abc')");
    }

    @Test
    public void testStartsWith()
    {
        assertThat(assertions.expression("'hello'.starts_with('he')"))
                .matches("starts_with('hello', 'he')");
    }

    @Test
    public void testEndsWith()
    {
        assertThat(assertions.expression("'hello'.ends_with('lo')"))
                .matches("ends_with('hello', 'lo')");
    }

    @Test
    public void testTranslate()
    {
        assertThat(assertions.expression("a.translate('ac', 'xy')")
                .binding("a", "'abcd'"))
                .matches("translate('abcd', 'ac', 'xy')");
        assertThat(assertions.expression("a.translate('aS', 'Ax')")
                .binding("a", "'São Paulo'"))
                .matches("translate('São Paulo', 'aS', 'Ax')");
        assertThat(assertions.expression("a.translate('', 'xy')")
                .binding("a", "'abcd'"))
                .matches("VARCHAR 'abcd'");

        TestingFunctionResolution functions = new TestingFunctionResolution(assertions.getQueryRunner());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        FunctionResolver functionResolver = new FunctionResolver(
                functions.getMetadata(),
                functions.getPlannerContext().getTypeManager(),
                functions.getPlannerContext().getLanguageFunctionManager(),
                WarningCollector.NOOP);
        ResolvedFunction translateMethod = assertions.getQueryRunner().inTransaction(transactionSession ->
                functionResolver.resolveInstanceMethod(
                        transactionSession,
                        VARCHAR.getTypeDescriptor(),
                        QualifiedName.of("translate"),
                        fromTypes(VARCHAR, VARCHAR, VARCHAR),
                        new AllowAllAccessControl()));

        Reference source = new Reference(VARCHAR, "x");
        Call specializedCall = new Call(
                translateMethod,
                List.of(source, new Constant(VARCHAR, utf8Slice("ac")), new Constant(VARCHAR, utf8Slice("xy"))));
        Optional<Expression> specialized = optimizer.process(specializedCall, testSession(), emptySymbolAllocator(), ImmutableMap.of());
        assertThat(specialized)
                .isPresent()
                .get()
                .isInstanceOfSatisfying(Call.class, call ->
                        assertThat(call.function().partialApplication())
                                .isPresent()
                                .get()
                                .satisfies(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(1, 2)));

        Call identityCall = new Call(
                translateMethod,
                List.of(source, new Constant(VARCHAR, utf8Slice("")), new Constant(VARCHAR, utf8Slice("xy"))));
        assertThat(optimizer.process(identityCall, testSession(), emptySymbolAllocator(), ImmutableMap.of()))
                .contains(source);
    }

    @Test
    public void testVarcharStatics()
    {
        assertThat(assertions.expression("varchar::chr(65)"))
                .matches("chr(65)");
        assertThat(assertions.expression("varchar::from_utf8(a)")
                .binding("a", "to_utf8('hello')"))
                .matches("from_utf8(to_utf8('hello'))");
        assertThat(assertions.expression("varchar::from_utf8(a, '#')")
                .binding("a", "X'58BF'"))
                .matches("from_utf8(X'58BF', '#')");
        assertThat(assertions.expression("varchar::from_utf8(a, 35)")
                .binding("a", "X'58BF'"))
                .matches("from_utf8(X'58BF', 35)");

        TestingFunctionResolution functions = new TestingFunctionResolution(assertions.getQueryRunner());
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());
        FunctionResolver functionResolver = new FunctionResolver(
                functions.getMetadata(),
                functions.getPlannerContext().getTypeManager(),
                functions.getPlannerContext().getLanguageFunctionManager(),
                WarningCollector.NOOP);

        Reference binary = new Reference(VARBINARY, "b");
        ResolvedFunction fromUtf8String = assertions.getQueryRunner().inTransaction(transactionSession ->
                functionResolver.resolveStaticMethod(
                        transactionSession,
                        VARCHAR.getTypeDescriptor(),
                        QualifiedName.of("from_utf8"),
                        fromTypes(VARBINARY, VARCHAR),
                        new AllowAllAccessControl()));
        assertThat(optimizer.process(
                new Call(fromUtf8String, List.of(binary, new Constant(VARCHAR, utf8Slice("#")))),
                testSession(),
                emptySymbolAllocator(),
                ImmutableMap.of()))
                .isPresent()
                .get()
                .isInstanceOfSatisfying(Call.class, call -> {
                    assertThat(call.function().neverFails()).isTrue();
                    assertThat(call.function().partialApplication())
                            .isPresent()
                            .get()
                            .satisfies(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(1));
                });

        ResolvedFunction fromUtf8CodePoint = assertions.getQueryRunner().inTransaction(transactionSession ->
                functionResolver.resolveStaticMethod(
                        transactionSession,
                        VARCHAR.getTypeDescriptor(),
                        QualifiedName.of("from_utf8"),
                        fromTypes(VARBINARY, BIGINT),
                        new AllowAllAccessControl()));
        assertThat(optimizer.process(
                new Call(fromUtf8CodePoint, List.of(binary, new Constant(BIGINT, 35L))),
                testSession(),
                emptySymbolAllocator(),
                ImmutableMap.of()))
                .isPresent()
                .get()
                .isInstanceOfSatisfying(Call.class, call -> {
                    assertThat(call.function().neverFails()).isTrue();
                    assertThat(call.function().partialApplication())
                            .isPresent()
                            .get()
                            .satisfies(partial -> assertThat(partial.boundArguments().keySet()).containsExactly(1));
                });
    }
}
