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

import io.trino.sql.gen.IsolatedClass;
import io.trino.util.CompilerUtils;
import org.junit.jupiter.api.Test;

import java.lang.classfile.ClassFile;
import java.lang.constant.ClassDesc;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import java.util.function.LongFunction;
import java.util.function.LongUnaryOperator;

import static io.trino.util.SingleAccessMethodCompiler.compileSingleAccessMethod;
import static java.lang.invoke.MethodHandles.lookup;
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
        assertThat(instance.getClass().getClassLoader()).isNotSameAs(CompilerUtils.class.getClassLoader());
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
}
