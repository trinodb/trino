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
import com.google.common.io.Resources;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrExpressionOptimizer;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.RegexLibrary.JONI;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.testing.TestingSession.testSession;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

public class TestJoniRegexpFunctions
        extends AbstractTestRegexpFunctions
{
    public TestJoniRegexpFunctions()
    {
        super(JONI);
    }

    @Test
    public void testSliceWithNonZeroOffset()
    {
        // A slice read out of a block is a view into a shared buffer, so its byteArrayOffset is not
        // zero. Joni takes the search bounds as offsets into that buffer, but reports match positions
        // relative to the start of the source, and mixing the two up silently returns wrong values.
        // A literal produces a slice at offset zero, where the two are the same and the mistake is
        // invisible, so match against slices at a non zero offset too.
        for (String value : new String[] {"", "a", "abc", "abcabc", "aXbXc", "123abc456", "über 42 straße", "aaaaaaaaaaaaaaaa"}) {
            for (String pattern : new String[] {"a", "[0-9]+", "(a)(b)", "X", "", "a+", "(?<name>b)"}) {
                assertSameAtAnyOffset(value, pattern);
            }
        }
    }

    private static void assertSameAtAnyOffset(String value, String pattern)
    {
        Slice plain = utf8Slice(value);
        Slice shifted = sliceAtNonZeroOffset(value);
        JoniRegexp regex = JoniRegexp.compile(utf8Slice(pattern));

        String context = "value='%s' pattern='%s'".formatted(value, pattern);
        if (!value.isEmpty()) {
            // an empty slice is shared and always sits at offset zero, so only assert this for the rest
            assertThat(shifted.byteArrayOffset()).describedAs(context).isPositive();
        }
        assertThat(shifted).describedAs(context).isEqualTo(plain);

        assertThat(regex.like(shifted))
                .describedAs("regexpLike %s", context)
                .isEqualTo(regex.like(plain));
        assertThat(regex.count(shifted))
                .describedAs("regexpCount %s", context)
                .isEqualTo(regex.count(plain));
        assertThat(regex.position(shifted, 1, 1))
                .describedAs("regexpPosition %s", context)
                .isEqualTo(regex.position(plain, 1, 1));
        assertThat(regex.extract(shifted, 0))
                .describedAs("regexpExtract %s", context)
                .isEqualTo(regex.extract(plain, 0));
        assertThat(regex.replace(shifted, utf8Slice("<$0>")))
                .describedAs("regexpReplace %s", context)
                .isEqualTo(regex.replace(plain, utf8Slice("<$0>")));
        assertBlockEquals(regex.split(shifted), regex.split(plain), "regexpSplit " + context);
        assertBlockEquals(regex.extractAll(shifted, 0), regex.extractAll(plain, 0), "regexpExtractAll " + context);
    }

    private static void assertBlockEquals(Block actual, Block expected, String context)
    {
        assertThat(actual.getPositionCount()).describedAs(context).isEqualTo(expected.getPositionCount());
        for (int position = 0; position < expected.getPositionCount(); position++) {
            assertThat(actual.isNull(position)).describedAs(context).isEqualTo(expected.isNull(position));
            if (!expected.isNull(position)) {
                assertThat(VARCHAR.getSlice(actual, position))
                        .describedAs("%s position %s", context, position)
                        .isEqualTo(VARCHAR.getSlice(expected, position));
            }
        }
    }

    /**
     * Returns a slice holding {@code value} that starts part way into its backing array, the way a
     * slice read out of a block does.
     */
    private static Slice sliceAtNonZeroOffset(String value)
    {
        byte[] bytes = value.getBytes(UTF_8);
        byte[] padded = new byte[bytes.length + 8];
        Arrays.fill(padded, (byte) '#');
        System.arraycopy(bytes, 0, padded, 5, bytes.length);
        return Slices.wrappedBuffer(padded, 5, bytes.length);
    }

    @Test
    public void testSearchInterruptible()
            throws IOException, InterruptedException
    {
        String source = Resources.toString(Resources.getResource("regularExpressionExtraLongSource.txt"), UTF_8);
        String pattern = "\\((.*,)+(.*\\))";
        // Test the interruptible version of `Matcher#search` by "REGEXP_REPLACE"
        testJoniRegexpFunctionsInterruptible(() -> JoniRegexp.compile(utf8Slice(pattern)).replace(utf8Slice(source), EMPTY_SLICE));
    }

    private static void testJoniRegexpFunctionsInterruptible(Runnable joniRegexpRunnable)
            throws InterruptedException
    {
        AtomicReference<TrinoException> trinoException = new AtomicReference<>();
        Thread searchChildThread = new Thread(() -> {
            try {
                joniRegexpRunnable.run();
            }
            catch (TrinoException e) {
                trinoException.compareAndSet(null, e);
            }
        });

        searchChildThread.start();

        // wait for the child thread to make some progress
        searchChildThread.join(1000);
        searchChildThread.interrupt();

        // wait for child thread to get in to terminated state
        searchChildThread.join();
        assertThat(trinoException.get()).isNotNull();
        assertThat(trinoException.get().getErrorCode()).isEqualTo(GENERIC_USER_ERROR.toErrorCode());
    }

    @Test
    public void testCompiledJoniRegexpIsShared()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(assertions.getQueryRunner());
        FunctionManager functionManager = functions.getPlannerContext().getFunctionManager();
        IrExpressionOptimizer optimizer = IrExpressionOptimizer.newOptimizer(functions.getPlannerContext());

        ResolvedFunction regexpLike = functions.resolveFunction("regexp_like", fromTypes(VARCHAR, VARCHAR));
        Call call = new Call(regexpLike, List.of(new Reference(VARCHAR, "s"), new Constant(VARCHAR, utf8Slice("a.*"))));
        Call optimized = (Call) optimizer.process(call, testSession(), emptySymbolAllocator(), ImmutableMap.of()).orElseThrow();

        assertThat(functionManager.requirePartialEvaluationState(optimized.function()))
                .isInstanceOf(JoniRegexp.class);
        InvocationConvention convention = new InvocationConvention(List.of(NEVER_NULL), FAIL_ON_NULL, false, true);
        ScalarFunctionImplementation implementation = functionManager.getScalarFunctionImplementation(optimized.function(), convention);
        assertThat(implementation.getInstanceFactory()).isEmpty();
    }
}
