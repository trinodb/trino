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

import com.google.common.collect.ImmutableList;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.StandardClassDefiner;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.util.CompilerUtils;
import org.junit.jupiter.api.Test;

import java.lang.constant.ClassDesc;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Constructor;
import java.util.ArrayList;
import java.util.List;

import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.invoke.MethodType.methodType;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public final class TestAbstractGreatestLeast
{
    @Test
    void testPrimitiveComparisonMethodHandle()
            throws Throwable
    {
        GeneratedFunction greatest = generate(false, 3, Long.class, primitiveLongComparison(false));
        assertThat(greatest.execute(new Object[] {3L, 7L, 5L})).isEqualTo(7L);

        GeneratedFunction least = generate(true, 3, Long.class, primitiveLongComparison(true));
        assertThat(least.execute(new Object[] {3L, 7L, 5L})).isEqualTo(3L);
    }

    @Test
    void testComparisonOrderTieIdentityAndNullShortCircuit()
            throws Throwable
    {
        ComparisonProbe probe = new ComparisonProbe(false);
        GeneratedFunction greatest = generate(false, 4, Box.class, probe.methodHandle());

        Box first = new Box(7, "first");
        Box equal = new Box(7, "equal");
        Box equalSecond = new Box(7, "equalSecond");
        Box smaller = new Box(5, "smaller");
        Box larger = new Box(9, "larger");
        Box last = new Box(8, "last");
        assertThat(greatest.execute(new Object[] {first, equal, larger, last})).isSameAs(larger);
        assertThat(probe.comparisons()).containsExactly("equal:first", "larger:first", "last:larger");

        probe.clear();
        assertThat(greatest.execute(new Object[] {first, equal, equalSecond, smaller})).isSameAs(first);
        assertThat(probe.comparisons()).containsExactly("equal:first", "equalSecond:first", "smaller:first");

        probe.clear();
        assertThat(greatest.execute(new Object[] {null, first, larger, last})).isNull();
        assertThat(probe.comparisons()).isEmpty();

        probe.clear();
        assertThat(greatest.execute(new Object[] {first, null, larger, last})).isNull();
        assertThat(probe.comparisons()).isEmpty();

        probe.clear();
        assertThat(greatest.execute(new Object[] {first, equal, null, last})).isNull();
        assertThat(probe.comparisons()).containsExactly("equal:first");
    }

    @Test
    void testLeastAndComparisonExceptionOrder()
            throws Throwable
    {
        ComparisonProbe probe = new ComparisonProbe(true);
        GeneratedFunction least = generate(true, 4, Box.class, probe.methodHandle());
        Box first = new Box(7, "first");
        Box smaller = new Box(3, "smaller");
        Box throwing = new Box(2, "throwing");
        Box skipped = new Box(1, "skipped");
        probe.throwOn("throwing");

        assertThatThrownBy(() -> least.execute(new Object[] {first, smaller, throwing, skipped}))
                .isInstanceOf(TestFailure.class)
                .hasMessage("throwing");
        assertThat(probe.comparisons()).containsExactly("smaller:first", "throwing:smaller");
    }

    @Test
    void testSpecializationCacheIdentity()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution();
        ResolvedFunction resolved = functions.resolveFunction("greatest", fromTypes(nCopies(8, BIGINT)));
        InvocationConvention convention = new InvocationConvention(nCopies(8, BOXED_NULLABLE), NULLABLE_RETURN, false, false);

        ScalarFunctionImplementation first = functions.getPlannerContext().getFunctionManager().getScalarFunctionImplementation(resolved, convention);
        ScalarFunctionImplementation second = functions.getPlannerContext().getFunctionManager().getScalarFunctionImplementation(resolved, convention);
        assertThat(second).isSameAs(first);
        assertThat(second.getMethodHandle()).isSameAs(first.getMethodHandle());
    }

    @Test
    void testArityBoundary()
            throws Throwable
    {
        for (boolean min : new boolean[] {false, true}) {
            String functionName = min ? "least" : "greatest";
            for (Class<?> javaType : ImmutableList.of(Long.class, Double.class)) {
                MethodHandle comparison = comparison(javaType, min);
                for (int arity : new int[] {1, 127}) {
                    GeneratedFunction generated = generate(min, arity, javaType, comparison);
                    Object[] arguments = arguments(javaType, arity);
                    Object result = generated.execute(arguments);
                    assertThat(result).isEqualTo(min ? arguments[0] : arguments[arity - 1]);
                    assertThat(generated.method().type().parameterList())
                            .hasSize(arity)
                            .containsOnly(javaType);
                    if (arity == 1) {
                        assertThat(generated.execute(new Object[] {null})).isNull();
                    }
                }

                assertTrinoExceptionThrownBy(() -> AbstractGreatestLeast.generate(functionName, javaType, 128, comparison))
                        .hasErrorCode(NOT_SUPPORTED)
                        .hasMessage("Too many arguments for function call %s()".formatted(functionName));
            }
        }
    }

    @Test
    void testInaccessiblePluginValueType()
            throws Throwable
    {
        Class<?> pluginValueClass = defineInaccessiblePluginValueClass();
        assertThat(accessibleType(pluginValueClass)).isEqualTo(Object.class);

        Constructor<?> constructor = pluginValueClass.getConstructor(int.class);
        MethodHandle compareMethod = methodHandle(pluginValueClass, "greaterThan", pluginValueClass, pluginValueClass);
        assertThat(compareMethod.type()).isEqualTo(methodType(boolean.class, pluginValueClass, pluginValueClass));

        Object first = constructor.newInstance(7);
        Object equal = constructor.newInstance(7);
        Object larger = constructor.newInstance(9);
        Object last = constructor.newInstance(8);

        MethodHandle greatest4 = AbstractGreatestLeast.generate("greatest", pluginValueClass, 4, compareMethod);
        assertThat(greatest4.type().parameterList())
                .hasSize(4)
                .containsOnly(pluginValueClass);
        assertThat(greatest4.type().returnType()).isEqualTo(pluginValueClass);

        MethodHandle spreader4 = greatest4.asSpreader(Object[].class, 4);
        assertThat(spreader4.invoke(new Object[] {first, equal, larger, last})).isSameAs(larger);
        assertThat(spreader4.invoke(new Object[] {first, equal, first, equal})).isSameAs(first);
        assertThat(spreader4.invoke(new Object[] {first, null, larger, last})).isNull();
        assertThat(spreader4.invoke(new Object[] {null, first, larger, last})).isNull();

        MethodHandle greatest1 = AbstractGreatestLeast.generate("greatest", pluginValueClass, 1, compareMethod);
        assertThat(greatest1.type()).isEqualTo(methodType(pluginValueClass, pluginValueClass));
        assertThat(greatest1.invoke(first)).isSameAs(first);
        assertThat(greatest1.invoke((Object) null)).isNull();
    }

    private static GeneratedFunction generate(boolean min, int arity, Class<?> javaType, MethodHandle comparison)
    {
        MethodHandle method = AbstractGreatestLeast.generate(min ? "least" : "greatest", javaType, arity, comparison);
        return new GeneratedFunction(method, method.asSpreader(Object[].class, arity));
    }

    private static Class<?> defineInaccessiblePluginValueClass()
    {
        ClassDefinition definition = ClassDefinition.define(ClassDesc.of("io.trino.test.plugin.PluginGreatestLeastValue"))
                .access(PUBLIC, FINAL);

        FieldDefinition valueField = definition.field("value", int.class)
                .access(PUBLIC, FINAL)
                .build();
        Parameter valueParameter = arg("value", int.class);
        MethodDefinition constructor = definition.constructor(valueParameter)
                .access(PUBLIC);
        constructor.body()
                .invokeSuperConstructor()
                .append(constructor.thisVariable().setField(valueField, valueParameter))
                .ret();

        Parameter left = arg("left", definition.type());
        Parameter right = arg("right", definition.type());
        definition.method("greaterThan", boolean.class, left, right)
                .access(PUBLIC, STATIC)
                .body()
                .ret(left.getField(valueField).greaterThan(right.getField(valueField)));

        return StandardClassDefiner.builder(CompilerUtils.class.getClassLoader())
                .build()
                .defineClass(definition.build());
    }

    private static MethodHandle primitiveLongComparison(boolean min)
    {
        try {
            String name = min ? "lessThanPrimitiveLong" : "greaterThanPrimitiveLong";
            return MethodHandles.lookup().findStatic(TestAbstractGreatestLeast.class, name, methodType(boolean.class, long.class, long.class));
        }
        catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static boolean lessThanPrimitiveLong(long left, long right)
    {
        return left < right;
    }

    private static boolean greaterThanPrimitiveLong(long left, long right)
    {
        return left > right;
    }

    private static MethodHandle comparison(Class<?> javaType, boolean min)
    {
        try {
            String name = javaType == Long.class ? (min ? "lessThanLong" : "greaterThanLong") : (min ? "lessThanDouble" : "greaterThanDouble");
            return MethodHandles.lookup().findStatic(TestAbstractGreatestLeast.class, name, methodType(boolean.class, javaType, javaType));
        }
        catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static boolean lessThanLong(Long left, Long right)
    {
        return left < right;
    }

    private static boolean greaterThanLong(Long left, Long right)
    {
        return left > right;
    }

    private static boolean lessThanDouble(Double left, Double right)
    {
        return left < right;
    }

    private static boolean greaterThanDouble(Double left, Double right)
    {
        return left > right;
    }

    private static Object[] arguments(Class<?> javaType, int arity)
    {
        Object[] arguments = new Object[arity];
        for (int index = 0; index < arity; index++) {
            if (javaType == Long.class) {
                arguments[index] = (long) index;
            }
            else {
                arguments[index] = (double) index;
            }
        }
        return arguments;
    }

    private record GeneratedFunction(MethodHandle method, MethodHandle spreader)
    {
        private GeneratedFunction
        {
            requireNonNull(method, "method is null");
            requireNonNull(spreader, "spreader is null");
        }

        public Object execute(Object[] arguments)
                throws Throwable
        {
            return spreader.invoke(arguments);
        }
    }

    public record Box(int value, String name) {}

    private static final class ComparisonProbe
    {
        private final List<String> comparisons = new ArrayList<>();
        private final boolean min;
        private String throwOn;

        private ComparisonProbe(boolean min)
        {
            this.min = min;
        }

        public MethodHandle methodHandle()
        {
            try {
                return MethodHandles.lookup()
                        .findVirtual(ComparisonProbe.class, "compare", methodType(boolean.class, Box.class, Box.class))
                        .bindTo(this);
            }
            catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        private boolean compare(Box left, Box right)
        {
            comparisons.add(left.name() + ":" + right.name());
            if (left.name().equals(throwOn)) {
                throw new TestFailure(left.name());
            }
            return min ? left.value() < right.value() : left.value() > right.value();
        }

        public List<String> comparisons()
        {
            return ImmutableList.copyOf(comparisons);
        }

        public void clear()
        {
            comparisons.clear();
        }

        public void throwOn(String name)
        {
            throwOn = name;
        }
    }

    private static final class TestFailure
            extends RuntimeException
    {
        private TestFailure(String message)
        {
            super(message);
        }
    }
}
