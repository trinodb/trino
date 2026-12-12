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
package io.trino.util;

import com.google.common.collect.ImmutableList;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CompilationException;
import io.airlift.classfile.CompilationPolicy;
import io.airlift.classfile.CompiledUnit;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.RuntimeBootstraps;
import io.airlift.slice.SizeOf;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.sql.gen.SqlTypeExpressions;
import org.junit.jupiter.api.Test;

import java.lang.constant.ConstantDescs;
import java.lang.constant.DirectMethodHandleDesc;
import java.lang.constant.DynamicConstantDesc;
import java.lang.constant.MethodHandleDesc;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles.Lookup;
import java.lang.invoke.MethodType;
import java.util.List;
import java.util.function.IntUnaryOperator;
import java.util.function.LongSupplier;
import java.util.function.LongUnaryOperator;
import java.util.function.ToLongBiFunction;

import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantClass;
import static io.airlift.classfile.BytecodeExpressions.constantDynamic;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.getStatic;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.setStatic;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.gen.LambdaMetafactoryGenerator.generateMetafactory;
import static io.trino.sql.gen.SqlTypeExpressions.constantType;
import static io.trino.util.CompilerUtils.compileHiddenClassUnit;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.defineHiddenClassUnit;
import static io.trino.util.CompilerUtils.isCompilerLimitExceeded;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.invoke.MethodHandles.lookup;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestCompilerUtils
{
    private static final DirectMethodHandleDesc CLASS_DATA_SLOT_BOOTSTRAP = MethodHandleDesc.ofMethod(
            DirectMethodHandleDesc.Kind.STATIC,
            classDesc(TestCompilerUtils.class),
            "classDataAt",
            MethodTypeDesc.of(
                    ConstantDescs.CD_Object,
                    ConstantDescs.CD_MethodHandles_Lookup,
                    ConstantDescs.CD_String,
                    ConstantDescs.CD_Class,
                    ConstantDescs.CD_int));

    public static Object classDataAt(Lookup lookup, String name, Class<?> type, int index)
            throws IllegalAccessException
    {
        List<?> list = (List<?>) RuntimeBootstraps.classDataConstant(lookup, "_", List.class);
        return list.get(index);
    }

    private static long addTen(long value)
    {
        return value + 10;
    }

    @Test
    public void testReusableCompiledUnitWithSwappedClassData()
            throws ReflectiveOperationException
    {
        MethodHandle addTenHandle = lookup().findStatic(TestCompilerUtils.class, "addTen", MethodType.methodType(long.class, long.class));

        ClassDefinition definition = ClassDefinition.define(makeClassDesc("TemplatedHiddenClass"))
                .access(PUBLIC, FINAL)
                .addInterface(LongUnaryOperator.class);
        definition.defaultConstructor().access(PUBLIC);

        Parameter input = arg("input", long.class);
        BytecodeExpression slotZero = constantDynamic(DynamicConstantDesc.ofNamed(
                CLASS_DATA_SLOT_BOOTSTRAP,
                "slot0",
                ConstantDescs.CD_long,
                0));
        BytecodeExpression fixedFactor = boundConstant(2L, Long.class).invoke("longValue", long.class);
        definition.method("applyAsLong", long.class, input)
                .access(PUBLIC)
                .body()
                .ret(boundMethodHandle(addTenHandle).invoke(input).multiply(fixedFactor).add(slotZero));

        CompiledUnit unit = compileHiddenClassUnit(definition.build());

        LongUnaryOperator first = defineHiddenClassUnit(unit, LongUnaryOperator.class, ImmutableList.of(100L))
                .getDeclaredConstructor()
                .newInstance();
        LongUnaryOperator second = defineHiddenClassUnit(unit, LongUnaryOperator.class, ImmutableList.of(500L))
                .getDeclaredConstructor()
                .newInstance();

        assertThat(first.getClass()).isNotSameAs(second.getClass());
        // (5 + 10) * 2 + 100 = 130
        assertThat(first.applyAsLong(5)).isEqualTo(130L);
        // (5 + 10) * 2 + 500 = 530
        assertThat(second.applyAsLong(5)).isEqualTo(530L);
    }

    @Test
    public void testSizeOfInstanceSizeInHiddenClassInitializer()
            throws ReflectiveOperationException
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("SizedHiddenClass"))
                .access(PUBLIC, FINAL)
                .addInterface(LongSupplier.class);
        definition.defaultConstructor().access(PUBLIC);

        definition.field("payload", long.class).access(PRIVATE, FINAL).build();
        FieldDefinition instanceSize = definition.field("INSTANCE_SIZE", long.class)
                .access(PRIVATE, STATIC, FINAL)
                .build();
        definition.classInitializer()
                .body()
                .append(setStatic(
                        instanceSize,
                        invokeStatic(SizeOf.class, "instanceSize", int.class, constantClass(definition.type())).cast(long.class)))
                .ret();
        definition.method("getAsLong", long.class)
                .access(PUBLIC)
                .body()
                .ret(getStatic(instanceSize));

        LongSupplier supplier = defineHiddenClass(definition.build(), LongSupplier.class)
                .getDeclaredConstructor()
                .newInstance();
        assertThat(supplier.getAsLong()).isGreaterThan(0L);
    }

    @Test
    public void testHiddenClassLambdaMetafactoryStaticAndInstance()
            throws ReflectiveOperationException
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("HiddenLambdaHost"))
                .access(PUBLIC, FINAL)
                .addInterface(IntUnaryOperator.class);

        FieldDefinition offsetField = definition.field("offset", int.class)
                .access(PRIVATE, FINAL)
                .build();
        Parameter offsetParam = arg("offset", int.class);
        MethodDefinition constructor = definition.constructor(offsetParam).access(PUBLIC);
        constructor.body()
                .invokeSuperConstructor()
                .append(constructor.thisVariable().setField(offsetField, offsetParam))
                .ret();

        // Static target method
        Parameter staticCaptured = arg("captured", int.class);
        Parameter staticInput = arg("input", int.class);
        MethodDefinition staticTarget = definition.method("staticAdd", int.class, staticCaptured, staticInput)
                .access(PRIVATE, STATIC);
        staticTarget.body().ret(staticCaptured.add(staticInput));

        // Instance target method
        Parameter instanceCaptured = arg("captured", int.class);
        Parameter instanceInput = arg("input", int.class);
        MethodDefinition instanceTarget = definition.method("instanceAdd", int.class, instanceCaptured, instanceInput)
                .access(PRIVATE);
        instanceTarget.body()
                .ret(instanceTarget.thisVariable().getField(offsetField).add(instanceCaptured).add(instanceInput));

        // Entry point invoking both static and instance lambdas
        Parameter arg = arg("value", int.class);
        MethodDefinition apply = definition.method("applyAsInt", int.class, arg).access(PUBLIC);
        BytecodeExpression staticLambda = generateMetafactory(
                IntUnaryOperator.class,
                staticTarget,
                ImmutableList.of(constantInt(10)));
        BytecodeExpression instanceLambda = generateMetafactory(
                IntUnaryOperator.class,
                instanceTarget,
                ImmutableList.of(apply.thisVariable(), constantInt(20)));
        apply.body().ret(
                staticLambda.invoke("applyAsInt", int.class, arg)
                        .add(instanceLambda.invoke("applyAsInt", int.class, arg)));

        IntUnaryOperator host = defineHiddenClass(definition.build(), IntUnaryOperator.class)
                .getDeclaredConstructor(int.class)
                .newInstance(5);

        // staticAdd(10, 7) + instanceAdd(offset=5, 20, 7) = 17 + 32 = 49
        assertThat(host.applyAsInt(7)).isEqualTo(49);
    }

    @Test
    public void testSqlTypeExpressions()
            throws ReflectiveOperationException
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("SqlTypeExpressionsTest"))
                .access(PUBLIC, FINAL)
                .addInterface(ToLongBiFunction.class);
        definition.defaultConstructor().access(PUBLIC);

        Parameter blockBuilderParam = arg("blockBuilder", Object.class);
        Parameter valueParam = arg("value", Object.class);
        MethodDefinition apply = definition.method("applyAsLong", long.class, blockBuilderParam, valueParam).access(PUBLIC);
        SqlTypeExpressions bigint = constantType(BIGINT);
        var builder = apply.body().declare("builder", blockBuilderParam.cast(BlockBuilder.class));
        apply.body()
                .append(bigint.writeValue(builder, valueParam.cast(Long.class).invoke("longValue", long.class)))
                .ret(bigint.getValue(builder.invoke("build", Block.class), constantInt(0)));

        @SuppressWarnings("unchecked")
        ToLongBiFunction<BlockBuilder, Long> roundTrip = defineHiddenClass(definition.build(), ToLongBiFunction.class)
                .getDeclaredConstructor()
                .newInstance();
        assertThat(roundTrip.applyAsLong(BIGINT.createFixedSizeBlockBuilder(1), 42L)).isEqualTo(42L);
    }

    @Test
    public void testIsCompilerLimitExceededForHardLimit()
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("TooLargeMethod"))
                .access(PUBLIC, FINAL);
        MethodDefinition method = definition.method("compute", long.class).access(PUBLIC, STATIC);
        var label = method.body().label("done");
        var sum = method.body().declare("sum", constantLong(1));
        for (int i = 0; i < 40; i++) {
            method.body().append(sum.set(sum.add(constantLong(i))));
        }
        method.body()
                .jump(label)
                .mark(label)
                .ret(sum);

        CompilationPolicy tinyHardLimit = CompilationPolicy.builder()
                .hardMethodCodeLimit(40)
                .targetMethodCodeLimit(40)
                .maxInlineSize(10)
                .frequentInlineSize(20)
                .build();

        assertThatThrownBy(() -> compileHiddenClassUnit(definition.build(), tinyHardLimit))
                .isInstanceOf(CompilationException.class)
                .satisfies(e -> assertThat(isCompilerLimitExceeded(e)).isTrue());
    }

    @Test
    public void testSplitCompiledUnitWithSwappedClassData()
            throws ReflectiveOperationException
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("SplitTemplatedHiddenClass"))
                .access(PUBLIC, FINAL)
                .addInterface(LongUnaryOperator.class);
        definition.defaultConstructor().access(PUBLIC);

        Parameter input = arg("input", long.class);
        MethodDefinition apply = definition.method("applyAsLong", long.class, input).access(PUBLIC);
        BytecodeExpression slotZero = constantDynamic(DynamicConstantDesc.ofNamed(
                CLASS_DATA_SLOT_BOOTSTRAP,
                "slot0",
                ConstantDescs.CD_long,
                0));
        var accumulator = apply.body().declare("accumulator", input);
        for (int i = 0; i < 30; i++) {
            apply.body().append(accumulator.set(accumulator.add(constantLong(1))));
        }
        apply.body().ret(accumulator.add(slotZero));

        // Force automatic splitting of the method while keeping the unit valid
        CompilationPolicy splittingPolicy = CompilationPolicy.builder()
                .hardMethodCodeLimit(65_535)
                .targetMethodCodeLimit(80)
                .maxInlineSize(35)
                .frequentInlineSize(40)
                .build();

        CompiledUnit splitUnit = compileHiddenClassUnit(definition.build(), splittingPolicy);
        assertThat(splitUnit.report().classes().getFirst().methods().size()).isGreaterThan(2);

        LongUnaryOperator first = defineHiddenClassUnit(splitUnit, LongUnaryOperator.class, ImmutableList.of(100L))
                .getDeclaredConstructor()
                .newInstance();
        LongUnaryOperator second = defineHiddenClassUnit(splitUnit, LongUnaryOperator.class, ImmutableList.of(200L))
                .getDeclaredConstructor()
                .newInstance();
        assertThat(first.applyAsLong(5)).isEqualTo(135L);
        assertThat(second.applyAsLong(5)).isEqualTo(235L);
    }
}
