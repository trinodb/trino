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

import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.StandardClassDefiner;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.sql.gen.IsolatedClass;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.classfile.ClassFile;
import java.lang.constant.ClassDesc;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.lang.reflect.UndeclaredThrowableException;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;
import java.util.function.LongUnaryOperator;

import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.util.SingleAccessMethodCompiler.compileSingleAccessMethod;
import static java.lang.invoke.MethodHandles.lookup;
import static java.lang.reflect.AccessFlag.ABSTRACT;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestSingleAccessMethodCompiler
{
    public interface IsolatedUnaryOperator
    {
        long compute(long value);
    }

    @Test
    public void testBasic()
            throws ReflectiveOperationException
    {
        LongUnaryOperator addOne = compileSingleAccessMethod(
                "AddOne",
                LongUnaryOperator.class,
                lookup().findStatic(TestSingleAccessMethodCompiler.class, "increment", MethodType.methodType(long.class, long.class)));
        assertThat(addOne.applyAsLong(1)).isEqualTo(2L);
    }

    private static long increment(long x)
    {
        return x + 1;
    }

    @Test
    public void testVoidReturn()
            throws ReflectiveOperationException
    {
        AtomicLong sink = new AtomicLong();
        MethodHandle record = lookup()
                .findVirtual(AtomicLong.class, "set", MethodType.methodType(void.class, long.class))
                .bindTo(sink);
        LongConsumer consumer = compileSingleAccessMethod("RecordLong", LongConsumer.class, record);
        consumer.accept(42L);
        assertThat(sink.get()).isEqualTo(42L);
    }

    @Test
    public void testSeparateClassLoaderInterface()
            throws ReflectiveOperationException
    {
        Class<?> isolatedInterface = IsolatedClass.isolateClass(
                getClass().getClassLoader(),
                Object.class,
                IsolatedUnaryOperator.class);
        assertThat(isolatedInterface).isNotSameAs(IsolatedUnaryOperator.class);

        Object instance = compileSingleAccessMethod(
                "IsolatedAddOne",
                isolatedInterface,
                lookup().findStatic(TestSingleAccessMethodCompiler.class, "increment", MethodType.methodType(long.class, long.class)));
        assertThat(isolatedInterface.isInstance(instance)).isTrue();
        assertThat(isolatedInterface.getMethod("compute", long.class).invoke(instance, 41L)).isEqualTo(42L);
    }

    @Test
    public void testBasicWithClassNameTooLong()
            throws ReflectiveOperationException
    {
        int symbolTableSizeLimit = 65535;
        int overflowingNameLength = 65550;
        StringBuilder builder = new StringBuilder(overflowingNameLength);
        for (int i = 0; i < 1150; i++) {
            builder.append("NameThatIsLongerThanTheAllowedSymbolTableUTF8ConstantSize");
        }
        String suggestedName = builder.toString();
        assertThat(suggestedName.length()).isEqualTo(overflowingNameLength);

        // Ensure that UTF-8 constant pool entries are still limited to 65,535 bytes
        assertThatThrownBy(() -> ClassFile.of().build(ClassDesc.of("io.trino.$gen", suggestedName), _ -> {}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageMatching("(?i).*too long.*");

        // Class generation should succeed by truncating the class name
        LongUnaryOperator addOne = compileSingleAccessMethod(
                suggestedName,
                LongUnaryOperator.class,
                lookup().findStatic(TestSingleAccessMethodCompiler.class, "increment", MethodType.methodType(long.class, long.class)));
        assertThat(addOne.applyAsLong(1)).isEqualTo(2L);
        assertThat(addOne.getClass().getName().length() < symbolTableSizeLimit)
                .describedAs("class name should be truncated with extra room to spare")
                .isTrue();
    }

    @Test
    public void testGeneric()
            throws ReflectiveOperationException
    {
        @SuppressWarnings("unchecked")
        LongFunction<String> print = (LongFunction<String>) compileSingleAccessMethod(
                "Print",
                LongFunction.class,
                lookup().findStatic(TestSingleAccessMethodCompiler.class, "incrementAndPrint", MethodType.methodType(String.class, long.class)));
        assertThat(print.apply(1)).isEqualTo("2");
    }

    private static String incrementAndPrint(long x)
    {
        return String.valueOf(x + 1);
    }

    @Test
    public void testSanitizedSuggestedClassName()
            throws ReflectiveOperationException
    {
        LongUnaryOperator addOne = compileSingleAccessMethod(
                "1 bad/name.type",
                LongUnaryOperator.class,
                lookup().findStatic(TestSingleAccessMethodCompiler.class, "increment", MethodType.methodType(long.class, long.class)));
        assertThat(addOne.applyAsLong(1)).isEqualTo(2L);
    }

    @Test
    public void testInheritedDefaultStaticPrivateAndCovariantMethods()
            throws ReflectiveOperationException
    {
        InheritedAccess access = compileSingleAccessMethod(
                "Inherited",
                InheritedAccess.class,
                lookup().findStatic(TestSingleAccessMethodCompiler.class, "increment", MethodType.methodType(long.class, long.class)));
        assertThat(access.access(11)).isEqualTo(12L);
        assertThat(access.defaultValue()).isEqualTo(7L);
        assertThat(InheritedAccess.staticValue()).isEqualTo(9L);

        CovariantAccess covariant = compileSingleAccessMethod(
                "Covariant",
                CovariantAccess.class,
                MethodHandles.constant(String.class, "value"));
        assertThat(covariant.access()).isEqualTo("value");
        CovariantParent parent = covariant;
        assertThat(parent.access()).isEqualTo("value");
        assertThat(Arrays.stream(CovariantAccess.class.getMethods())
                .filter(Method::isBridge)
                .filter(Method::isDefault))
                .hasSize(1);
    }

    @Test
    public void testMethodSelectionRejectionsAndPackagePrivateInterface()
            throws ReflectiveOperationException
    {
        MethodHandle identity = MethodHandles.identity(Object.class);
        assertRejected(NoAccessMethod.class, identity);
        assertRejected(ObjectMethodsOnly.class, identity);
        assertRejected(MultipleAccessMethods.class, identity);
        assertRejected(OverloadedAccessMethods.class, identity);
        assertRejected(DuplicateInheritedAccess.class, identity);

        MethodHandle increment = lookup().findStatic(TestSingleAccessMethodCompiler.class, "increment", MethodType.methodType(long.class, long.class));
        assertThatThrownBy(() -> compileSingleAccessMethod("AbstractClass", AbstractClassAccess.class, identity))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not an interface");
        assertThatThrownBy(() -> compileSingleAccessMethod("PackagePrivate", PackagePrivateAccess.class, increment))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("is not public");
        assertThatThrownBy(() -> compileSingleAccessMethod(null, LongUnaryOperator.class, increment))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> compileSingleAccessMethod("NullInterface", null, increment))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> compileSingleAccessMethod("NullHandle", LongUnaryOperator.class, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    public void testCheckedExceptionHandling()
            throws ReflectiveOperationException
    {
        ThrowingAccess declaredChecked = compileSingleAccessMethod(
                "DeclaredChecked",
                ThrowingAccess.class,
                lookup().findStatic(TestSingleAccessMethodCompiler.class, "failChecked", MethodType.methodType(long.class, long.class)));
        assertThatThrownBy(() -> declaredChecked.access(7))
                .isInstanceOf(IOException.class)
                .hasMessage("checked 7");

        LongUnaryOperator undeclaredChecked = compileSingleAccessMethod(
                "UndeclaredChecked",
                LongUnaryOperator.class,
                lookup().findStatic(TestSingleAccessMethodCompiler.class, "failChecked", MethodType.methodType(long.class, long.class)));
        assertThatThrownBy(() -> undeclaredChecked.applyAsLong(9))
                .isInstanceOf(UndeclaredThrowableException.class)
                .cause()
                .isInstanceOf(IOException.class)
                .hasMessage("checked 9");
    }

    @Test
    public void testExceptionIdentityAndBlockTypeOperators()
            throws ReflectiveOperationException
    {
        ThrowingAccess throwing = compileSingleAccessMethod(
                "Throwing",
                ThrowingAccess.class,
                lookup().findStatic(TestSingleAccessMethodCompiler.class, "fail", MethodType.methodType(long.class, long.class)));
        assertThatThrownBy(() -> throwing.access(33))
                .isInstanceOf(TestFailure.class)
                .hasMessage("value 33");

        LongConsumer throwingVoid = compileSingleAccessMethod(
                "ThrowingVoid",
                LongConsumer.class,
                lookup().findStatic(TestSingleAccessMethodCompiler.class, "failVoid", MethodType.methodType(void.class, long.class)));
        assertThatThrownBy(() -> throwingVoid.accept(92))
                .isInstanceOf(TestFailure.class)
                .hasMessage("void value 92");

        BlockTypeOperators operators = new BlockTypeOperators();
        BlockTypeOperators.BlockPositionHashCode first = operators.getHashCodeOperator(BIGINT);
        BlockTypeOperators.BlockPositionHashCode second = operators.getHashCodeOperator(BIGINT);
        assertThat(second).isSameAs(first);

        BlockBuilder blockBuilder = BIGINT.createFixedSizeBlockBuilder(2);
        BIGINT.writeLong(blockBuilder, 11);
        blockBuilder.appendNull();
        Block block = blockBuilder.build();
        assertThat(first.hashCode(block, 0)).isEqualTo(second.hashCode(block, 0));
        assertThat(first.hashCodeNullSafe(block, 1)).isEqualTo(TypeUtils.NULL_HASH_CODE);
    }

    @Test
    public void testExactJvmParameterSlotBoundary()
            throws ReflectiveOperationException
    {
        Class<?> oneSlot254 = defineWideInterface("OneSlot254", Object.class, 254);
        MethodHandle oneSlotTarget = MethodHandles.dropArguments(
                MethodHandles.constant(long.class, 42L),
                0,
                Collections.nCopies(254, Object.class));
        Object oneSlotInstance = compileUnchecked("OneSlot254", oneSlot254, oneSlotTarget);
        assertThat(oneSlot254.getMethod("access", Collections.nCopies(254, Object.class).toArray(Class<?>[]::new))
                .invoke(oneSlotInstance, new Object[254]))
                .isEqualTo(42L);

        Class<?> twoSlot127 = defineWideInterface("TwoSlot127", long.class, 127);
        MethodHandle twoSlotTarget = MethodHandles.dropArguments(
                MethodHandles.constant(long.class, 43L),
                0,
                Collections.nCopies(127, long.class));
        Object twoSlotInstance = compileUnchecked("TwoSlot127", twoSlot127, twoSlotTarget);
        Object[] longArguments = new Object[127];
        Arrays.fill(longArguments, 0L);
        assertThat(twoSlot127.getMethod("access", Collections.nCopies(127, long.class).toArray(Class<?>[]::new))
                .invoke(twoSlotInstance, longArguments))
                .isEqualTo(43L);
    }

    private static Class<?> defineWideInterface(String simpleName, Class<?> parameterType, int parameterCount)
    {
        ClassDefinition definition = ClassDefinition.defineInterface(ClassDesc.of("io.trino.test.wide", simpleName))
                .access(PUBLIC);
        Parameter[] parameters = new Parameter[parameterCount];
        for (int i = 0; i < parameterCount; i++) {
            parameters[i] = arg("arg" + i, parameterType);
        }
        definition.method("access", long.class, parameters).access(PUBLIC, ABSTRACT);
        return StandardClassDefiner.builder(TestSingleAccessMethodCompiler.class.getClassLoader())
                .build()
                .defineClass(definition.build());
    }

    private static void assertRejected(Class<?> interfaceType, MethodHandle methodHandle)
    {
        assertThatThrownBy(() -> compileUnchecked("Rejected", interfaceType, methodHandle))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not have a single abstract method");
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static Object compileUnchecked(String name, Class<?> interfaceType, MethodHandle methodHandle)
    {
        return compileSingleAccessMethod(name, (Class) interfaceType, methodHandle);
    }

    private static long fail(long value)
    {
        throw new TestFailure("value " + value);
    }

    private static void failVoid(long value)
    {
        throw new TestFailure("void value " + value);
    }

    public interface ParentAccess
    {
        long access(long value);
    }

    public interface InheritedAccess
            extends ParentAccess
    {
        default long defaultValue()
        {
            return 7;
        }

        static long staticValue()
        {
            return 9;
        }

        private static long privateValue()
        {
            return 10;
        }
    }

    public interface NoAccessMethod
    {
        default long value()
        {
            return 1;
        }
    }

    private static long failChecked(long value)
            throws IOException
    {
        throw new IOException("checked " + value);
    }

    public abstract static class AbstractClassAccess
    {
        public abstract Object access(Object value);
    }

    public interface ObjectMethodsOnly
    {
        @Override
        boolean equals(Object other);

        @Override
        int hashCode();

        @Override
        String toString();
    }

    public interface MultipleAccessMethods
    {
        long first(long value);

        long second(long value);
    }

    public interface OverloadedAccessMethods
    {
        long access(long value);

        long access(long left, long right);
    }

    public interface DuplicateLeftAccess
    {
        long access(long value);
    }

    public interface DuplicateRightAccess
    {
        long access(long value);
    }

    public interface DuplicateInheritedAccess
            extends DuplicateLeftAccess, DuplicateRightAccess {}

    public interface CovariantParent
    {
        Object access();
    }

    public interface CovariantAccess
            extends CovariantParent
    {
        @Override
        String access();
    }

    public interface ThrowingAccess
    {
        long access(long value)
                throws IOException;
    }

    interface PackagePrivateAccess
    {
        long access(long value);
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
