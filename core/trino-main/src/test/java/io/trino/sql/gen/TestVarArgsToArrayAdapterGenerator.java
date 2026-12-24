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

import com.google.common.base.Joiner;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.SqlScalarFunction;
import io.trino.operator.scalar.ChoicesSpecializedSqlScalarFunction;
import io.trino.operator.scalar.SpecializedSqlScalarFunction;
import io.trino.spi.TrinoException;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.InvocationConvention.InvocationReturnConvention;
import io.trino.spi.function.Signature;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.gen.TestVarArgsToArrayAdapterGenerator.TestVarArgsJoin.VAR_ARGS_JOIN;
import static io.trino.sql.gen.TestVarArgsToArrayAdapterGenerator.TestVarArgsSum.VAR_ARGS_SUM;
import static io.trino.sql.gen.VarArgsToArrayAdapterGenerator.generateVarArgsToArrayAdapter;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.String.format;
import static java.util.Collections.nCopies;
import static java.util.stream.Collectors.toSet;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestVarArgsToArrayAdapterGenerator
{
    private QueryAssertions assertions;

    @BeforeAll
    public void init()
    {
        assertions = new QueryAssertions();
        assertions.addFunctions(new InternalFunctionBundle(VAR_ARGS_SUM, VAR_ARGS_JOIN));
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testArrayElements()
    {
        assertThat(assertions.function("var_args_sum"))
                .isEqualTo(0);

        assertThat(assertions.function("var_args_sum", "1"))
                .isEqualTo(1);

        assertThat(assertions.function("var_args_sum", "1", "2"))
                .isEqualTo(3);

        assertThat(assertions.function("var_args_sum", "null"))
                .isNull(INTEGER);

        assertThat(assertions.function("var_args_sum", "1", "null", "2", "null", "3"))
                .isNull(INTEGER);

        assertThat(assertions.function("var_args_sum", "1", "2", "3"))
                .isEqualTo(6);

        // var_args_sum(1, 2, 3, ..., k)
        int k = 100;
        String expression = format("var_args_sum(%s)", Joiner.on(",").join(IntStream.rangeClosed(1, k).boxed().collect(toSet())));
        assertThat(assertions.expression(expression))
                .isEqualTo((1 + k) * k / 2);
    }

    @Test
    public void testReferenceArrayElements()
    {
        assertThat(assertions.function("var_args_join"))
                .hasType(VARCHAR)
                .isEqualTo("");

        assertThat(assertions.function("var_args_join", "'a'", "'b'", "'c'"))
                .hasType(VARCHAR)
                .isEqualTo("a,b,c");
    }

    @Test
    public void testArrayReuseOrderingExceptionsAndBoundaries()
            throws Throwable
    {
        MethodHandle createState = methodHandle(TestVarArgsToArrayAdapterGenerator.class, "createAdapterState");
        MethodHandle capture = methodHandle(TestVarArgsToArrayAdapterGenerator.class, "capture", Object.class, Object[].class);
        MethodHandle arrayLength = methodHandle(TestVarArgsToArrayAdapterGenerator.class, "arrayLength", Object.class, Object[].class);
        MethodHandle sum = methodHandle(TestVarArgsToArrayAdapterGenerator.class, "sum", Object.class, long[].class);
        MethodHandle recordVoid = methodHandle(TestVarArgsToArrayAdapterGenerator.class, "recordVoid", Object.class, long[].class);

        VarArgsToArrayAdapterGenerator.MethodHandleAndConstructor generated = generateVarArgsToArrayAdapter(
                Object[].class,
                Object.class,
                3,
                capture,
                createState);

        VarArgsToArrayAdapterGenerator.VarArgsToArrayAdapterState state =
                (VarArgsToArrayAdapterGenerator.VarArgsToArrayAdapterState) generated.getConstructor().invokeWithArguments();
        AdapterTestState userState = (AdapterTestState) state.userState;
        Object[] first = (Object[]) generated.getMethodHandle().invokeWithArguments(state, "first", null, "third");
        assertThat(first).containsExactly("first", null, "third");
        Object[] second = (Object[]) generated.getMethodHandle().invokeWithArguments(state, "next", "middle", "last");
        assertThat(second).isSameAs(first);
        assertThat(first).containsExactly("next", "middle", "last");

        userState.fail = true;
        assertThatThrownBy(() -> generated.getMethodHandle().invokeWithArguments(state, "one", "two", "three"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("adapter failure");
        assertThat((Object[]) state.args).containsExactly("one", "two", "three");

        // Void return type
        VarArgsToArrayAdapterGenerator.MethodHandleAndConstructor voidAdapter = generateVarArgsToArrayAdapter(
                void.class,
                long.class,
                2,
                recordVoid,
                createState);
        VarArgsToArrayAdapterGenerator.VarArgsToArrayAdapterState voidState =
                (VarArgsToArrayAdapterGenerator.VarArgsToArrayAdapterState) voidAdapter.getConstructor().invokeWithArguments();
        voidAdapter.getMethodHandle().invokeWithArguments(voidState, 10L, 32L);
        assertThat(((AdapterTestState) voidState.userState).recordedSum).isEqualTo(42L);

        // Input validation
        assertThatThrownBy(() -> generateVarArgsToArrayAdapter(int.class, Object.class, -1, arrayLength, createState))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("non-negative");
        assertThatThrownBy(() -> generateVarArgsToArrayAdapter(int.class, Object.class, 1, arrayLength, MethodHandles.identity(Object.class)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("userStateFactory type does not match");

        // Exact argument boundaries
        VarArgsToArrayAdapterGenerator.MethodHandleAndConstructor oneSlot = generateVarArgsToArrayAdapter(int.class, Object.class, 253, arrayLength, createState);
        List<Object> oneSlotArgs = new ArrayList<>(254);
        oneSlotArgs.add(oneSlot.getConstructor().invokeWithArguments());
        for (int i = 0; i < 253; i++) {
            oneSlotArgs.add(i);
        }
        assertThat(oneSlot.getMethodHandle().invokeWithArguments(oneSlotArgs)).isEqualTo(253);

        assertThatThrownBy(() -> generateVarArgsToArrayAdapter(int.class, Object.class, 254, arrayLength, createState))
                .isInstanceOf(TrinoException.class)
                .satisfies(failure -> assertThat(((TrinoException) failure).getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode()));

        VarArgsToArrayAdapterGenerator.MethodHandleAndConstructor twoSlot = generateVarArgsToArrayAdapter(long.class, long.class, 126, sum, createState);
        List<Object> twoSlotArgs = new ArrayList<>(127);
        twoSlotArgs.add(twoSlot.getConstructor().invokeWithArguments());
        for (int i = 0; i < 126; i++) {
            twoSlotArgs.add((long) i);
        }
        assertThat(twoSlot.getMethodHandle().invokeWithArguments(twoSlotArgs)).isEqualTo(7_875L);

        assertThatThrownBy(() -> generateVarArgsToArrayAdapter(long.class, long.class, 127, sum, createState))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("bad parameter count 256");
    }

    public static Object createAdapterState()
    {
        return new AdapterTestState();
    }

    public static Object[] capture(Object state, Object[] values)
    {
        AdapterTestState testState = (AdapterTestState) state;
        if (testState.fail) {
            throw new IllegalStateException("adapter failure");
        }
        return values;
    }

    public static int arrayLength(Object state, Object[] values)
    {
        return values.length;
    }

    public static long sum(Object state, long[] values)
    {
        return Arrays.stream(values).sum();
    }

    public static void recordVoid(Object state, long[] values)
    {
        ((AdapterTestState) state).recordedSum = Arrays.stream(values).sum();
    }

    private static final class AdapterTestState
    {
        private boolean fail;
        private long recordedSum;
    }

    public static class TestVarArgsSum
            extends SqlScalarFunction
    {
        public static final TestVarArgsSum VAR_ARGS_SUM = new TestVarArgsSum();

        private static final MethodHandle METHOD_HANDLE = methodHandle(TestVarArgsSum.class, "varArgsSum", Object.class, long[].class);
        private static final MethodHandle USER_STATE_FACTORY = methodHandle(TestVarArgsSum.class, "createState");

        private TestVarArgsSum()
        {
            super(FunctionMetadata.scalarBuilder("var_args_sum")
                    .signature(Signature.builder()
                            .returnType(INTEGER)
                            .argumentType(INTEGER)
                            .variableArity()
                            .build())
                    .nondeterministic()
                    .description("return sum of all the parameters")
                    .build());
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            VarArgsToArrayAdapterGenerator.MethodHandleAndConstructor methodHandleAndConstructor = generateVarArgsToArrayAdapter(
                    long.class,
                    long.class,
                    boundSignature.getArity(),
                    METHOD_HANDLE,
                    USER_STATE_FACTORY);
            return new ChoicesSpecializedSqlScalarFunction(
                    boundSignature,
                    InvocationReturnConvention.FAIL_ON_NULL,
                    nCopies(boundSignature.getArity(), NEVER_NULL),
                    methodHandleAndConstructor.getMethodHandle(),
                    Optional.of(methodHandleAndConstructor.getConstructor()));
        }

        @UsedByGeneratedCode
        public static Object createState()
        {
            return null;
        }

        @UsedByGeneratedCode
        public static long varArgsSum(Object state, long[] values)
        {
            long sum = 0;
            for (long value : values) {
                sum += value;
            }
            return sum;
        }
    }

    public static class TestVarArgsJoin
            extends SqlScalarFunction
    {
        public static final TestVarArgsJoin VAR_ARGS_JOIN = new TestVarArgsJoin();

        private static final MethodHandle METHOD_HANDLE = methodHandle(TestVarArgsJoin.class, "varArgsJoin", Object.class, Slice[].class);
        private static final MethodHandle USER_STATE_FACTORY = methodHandle(TestVarArgsJoin.class, "createState");

        private TestVarArgsJoin()
        {
            super(FunctionMetadata.scalarBuilder("var_args_join")
                    .signature(Signature.builder()
                            .returnType(VARCHAR)
                            .argumentType(VARCHAR)
                            .variableArity()
                            .build())
                    .nondeterministic()
                    .description("join all varchar parameters with commas")
                    .build());
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            VarArgsToArrayAdapterGenerator.MethodHandleAndConstructor methodHandleAndConstructor = generateVarArgsToArrayAdapter(
                    Slice.class,
                    Slice.class,
                    boundSignature.getArity(),
                    METHOD_HANDLE,
                    USER_STATE_FACTORY);
            return new ChoicesSpecializedSqlScalarFunction(
                    boundSignature,
                    InvocationReturnConvention.FAIL_ON_NULL,
                    nCopies(boundSignature.getArity(), NEVER_NULL),
                    methodHandleAndConstructor.getMethodHandle(),
                    Optional.of(methodHandleAndConstructor.getConstructor()));
        }

        @UsedByGeneratedCode
        public static Object createState()
        {
            return null;
        }

        @UsedByGeneratedCode
        public static Slice varArgsJoin(Object state, Slice[] values)
        {
            StringBuilder builder = new StringBuilder();
            for (int i = 0; i < values.length; i++) {
                if (i > 0) {
                    builder.append(',');
                }
                builder.append(values[i].toStringUtf8());
            }
            return Slices.utf8Slice(builder.toString());
        }
    }
}
