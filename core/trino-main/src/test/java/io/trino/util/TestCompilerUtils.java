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
import com.google.common.collect.ImmutableMap;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CompilationPolicy;
import io.airlift.classfile.CompiledUnit;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Placeholder;
import io.airlift.classfile.Variable;
import io.airlift.slice.SizeOf;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.ArrayType;
import io.trino.sql.gen.SqlTypeExpression;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.function.BiFunction;
import java.util.function.IntUnaryOperator;
import java.util.function.LongSupplier;
import java.util.function.LongUnaryOperator;
import java.util.function.Supplier;
import java.util.function.ToLongBiFunction;

import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.classData;
import static io.airlift.classfile.BytecodeExpressions.constantClass;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.getStatic;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.placeholder;
import static io.airlift.classfile.BytecodeExpressions.placeholderHandle;
import static io.airlift.classfile.BytecodeExpressions.setStatic;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.gen.LambdaMetafactoryGenerator.generateMetafactory;
import static io.trino.sql.gen.SqlTypeExpression.constantType;
import static io.trino.sql.gen.SqlTypeExpression.typeExpression;
import static io.trino.util.CompilerUtils.compileHiddenClassUnit;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.defineHiddenClassUnit;
import static io.trino.util.CompilerUtils.defineHiddenClassWithClassData;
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
    private static final CompilationPolicy SPLITTING_POLICY = CompilationPolicy.builder()
            .hardMethodCodeLimit(65_535)
            .targetMethodCodeLimit(80)
            .maxInlineSize(35)
            .frequentInlineSize(40)
            .build();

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
        BytecodeExpression offset = classData(Long.class).invoke("longValue", long.class);
        BytecodeExpression fixedFactor = boundConstant(2L, Long.class).invoke("longValue", long.class);
        definition.method("applyAsLong", long.class, input)
                .access(PUBLIC)
                .body()
                .ret(boundMethodHandle(addTenHandle).invoke(input).multiply(fixedFactor).add(offset));

        CompiledUnit unit = compileHiddenClassUnit(definition.build());

        LongUnaryOperator first = defineHiddenClassUnit(unit, LongUnaryOperator.class, 100L)
                .getDeclaredConstructor()
                .newInstance();
        LongUnaryOperator second = defineHiddenClassUnit(unit, LongUnaryOperator.class, 500L)
                .getDeclaredConstructor()
                .newInstance();

        assertThat(first.getClass()).isNotSameAs(second.getClass());
        // (5 + 10) * 2 + 100 = 130
        assertThat(first.applyAsLong(5)).isEqualTo(130L);
        // (5 + 10) * 2 + 500 = 530
        assertThat(second.applyAsLong(5)).isEqualTo(530L);
    }

    @Test
    public void testDefineHiddenClassWithClassDataAcceptingClassInstance()
            throws ReflectiveOperationException
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("ClassDataClassValue"))
                .access(PUBLIC, FINAL)
                .addInterface(Supplier.class);
        definition.defaultConstructor().access(PUBLIC);
        definition.method("get", Object.class)
                .access(PUBLIC)
                .body()
                .ret(classData(Class.class));

        @SuppressWarnings("unchecked")
        Supplier<Class<?>> supplier = defineHiddenClassWithClassData(definition.build(), Supplier.class, String.class)
                .getDeclaredConstructor()
                .newInstance();
        assertThat(supplier.get()).isSameAs(String.class);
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
        assertThat(supplier.getClass().isHidden()).isTrue();
        assertThat(supplier.getAsLong()).isEqualTo(SizeOf.instanceSize(supplier.getClass()));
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

        // Static target method: captured * 10 + input
        Parameter staticCaptured = arg("captured", int.class);
        Parameter staticInput = arg("input", int.class);
        MethodDefinition staticTarget = definition.method("staticCompute", int.class, staticCaptured, staticInput)
                .access(PRIVATE, STATIC);
        staticTarget.body().ret(staticCaptured.multiply(constantInt(10)).add(staticInput));

        // Instance target method: offset * 100 + captured * 10 + input
        Parameter instanceCaptured = arg("captured", int.class);
        Parameter instanceInput = arg("input", int.class);
        MethodDefinition instanceTarget = definition.method("instanceCompute", int.class, instanceCaptured, instanceInput)
                .access(PRIVATE);
        instanceTarget.body()
                .ret(instanceTarget.thisVariable().getField(offsetField).multiply(constantInt(100))
                        .add(instanceCaptured.multiply(constantInt(10)))
                        .add(instanceInput));

        // Entry point invoking both static and instance lambdas with distinct weights
        Parameter arg = arg("value", int.class);
        MethodDefinition apply = definition.method("applyAsInt", int.class, arg).access(PUBLIC);
        BytecodeExpression staticLambda = generateMetafactory(
                IntUnaryOperator.class,
                staticTarget,
                ImmutableList.of(constantInt(3)));
        BytecodeExpression instanceLambda = generateMetafactory(
                IntUnaryOperator.class,
                instanceTarget,
                ImmutableList.of(apply.thisVariable(), constantInt(2)));
        apply.body().ret(
                staticLambda.invoke("applyAsInt", int.class, arg).multiply(constantInt(1000))
                        .add(instanceLambda.invoke("applyAsInt", int.class, arg)));

        IntUnaryOperator host = defineHiddenClass(definition.build(), IntUnaryOperator.class)
                .getDeclaredConstructor(int.class)
                .newInstance(5);

        // staticCompute(3, 7) = 37; instanceCompute(offset=5, 2, 7) = 527; 37 * 1000 + 527 = 37527
        assertThat(host.applyAsInt(7)).isEqualTo(37_527);
    }

    @Test
    public void testLambdaMetafactoryRejectsVoidTargetForValueReturningInterface()
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("InvalidVoidLambdaTarget"))
                .access(PUBLIC, FINAL);
        MethodDefinition voidTarget = definition.method("doNothing", void.class)
                .access(PRIVATE, STATIC);
        voidTarget.body().ret();

        assertThatThrownBy(() -> generateMetafactory(LongSupplier.class, voidTarget, ImmutableList.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("returns void");
    }

    @Test
    public void testSqlTypeExpression()
            throws ReflectiveOperationException
    {
        assertThatThrownBy(() -> typeExpression(BIGINT, constantInt(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Expected Type expression");

        // BIGINT round-trip passing a boxed Long to exercise castIfNeeded unboxing
        ClassDefinition bigintDefinition = ClassDefinition.define(makeClassDesc("SqlTypeExpressionBigintTest"))
                .access(PUBLIC, FINAL)
                .addInterface(ToLongBiFunction.class);
        bigintDefinition.defaultConstructor().access(PUBLIC);

        Parameter blockBuilderParam = arg("blockBuilder", Object.class);
        Parameter valueParam = arg("value", Object.class);
        MethodDefinition applyBigint = bigintDefinition.method("applyAsLong", long.class, blockBuilderParam, valueParam).access(PUBLIC);
        SqlTypeExpression bigint = constantType(BIGINT);
        Variable builder = applyBigint.body().declare("builder", blockBuilderParam.cast(BlockBuilder.class));
        applyBigint.body()
                .append(bigint.writeValue(builder, valueParam.cast(Long.class)))
                .ret(bigint.getValue(builder.invoke("build", Block.class), constantInt(0)));

        @SuppressWarnings("unchecked")
        ToLongBiFunction<BlockBuilder, Long> bigintRoundTrip = defineHiddenClass(bigintDefinition.build(), ToLongBiFunction.class)
                .getDeclaredConstructor()
                .newInstance();
        assertThat(bigintRoundTrip.applyAsLong(BIGINT.createFixedSizeBlockBuilder(1), 42L)).isEqualTo(42L);

        // ARRAY(BIGINT) round-trip exercising getObject -> Block cast
        ArrayType arrayType = new ArrayType(BIGINT);
        ClassDefinition arrayDefinition = ClassDefinition.define(makeClassDesc("SqlTypeExpressionArrayTest"))
                .access(PUBLIC, FINAL)
                .addInterface(BiFunction.class);
        arrayDefinition.defaultConstructor().access(PUBLIC);

        Parameter arrayBuilderParam = arg("blockBuilder", Object.class);
        Parameter arrayValueParam = arg("value", Object.class);
        MethodDefinition applyArray = arrayDefinition.method("apply", Object.class, arrayBuilderParam, arrayValueParam).access(PUBLIC);
        SqlTypeExpression array = constantType(arrayType);
        Variable arrayBuilder = applyArray.body().declare("builder", arrayBuilderParam.cast(BlockBuilder.class));
        BytecodeExpression readArray = array.getValue(arrayBuilder.invoke("build", Block.class), constantInt(0));
        assertThat(readArray.type()).isEqualTo(classDesc(Block.class));
        applyArray.body()
                .append(array.writeValue(arrayBuilder, arrayValueParam))
                .ret(readArray);

        @SuppressWarnings("unchecked")
        BiFunction<BlockBuilder, Block, Block> arrayRoundTrip = defineHiddenClass(arrayDefinition.build(), BiFunction.class)
                .getDeclaredConstructor()
                .newInstance();
        BlockBuilder elementBuilder = BIGINT.createFixedSizeBlockBuilder(1);
        BIGINT.writeLong(elementBuilder, 99L);
        Block inputArray = elementBuilder.build();
        Block outputArray = arrayRoundTrip.apply(arrayType.createBlockBuilder(null, 1), inputArray);
        assertThat(outputArray.getPositionCount()).isEqualTo(1);
        assertThat(BIGINT.getLong(outputArray, 0)).isEqualTo(99L);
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
        BytecodeExpression offset = classData(Long.class).invoke("longValue", long.class);
        Variable accumulator = apply.body().declare("accumulator", input);
        for (int i = 0; i < 30; i++) {
            apply.body().append(accumulator.set(accumulator.add(constantLong(1))));
        }
        apply.body().ret(accumulator.add(offset));

        CompiledUnit splitUnit = compileHiddenClassUnit(definition.build(), SPLITTING_POLICY);
        assertThat(splitUnit.report().classes().getFirst().methods().size()).isGreaterThan(2);

        LongUnaryOperator first = defineHiddenClassUnit(splitUnit, LongUnaryOperator.class, 100L)
                .getDeclaredConstructor()
                .newInstance();
        LongUnaryOperator second = defineHiddenClassUnit(splitUnit, LongUnaryOperator.class, 200L)
                .getDeclaredConstructor()
                .newInstance();
        assertThat(first.applyAsLong(5)).isEqualTo(135L);
        assertThat(second.applyAsLong(5)).isEqualTo(235L);
    }

    @Test
    public void testReusableCompiledUnitWithPlaceholders()
            throws ReflectiveOperationException
    {
        Placeholder<Long> offset = Placeholder.of("offset", Long.class);
        Placeholder<MethodHandle> transform = Placeholder.ofMethodHandle("transform", MethodType.methodType(long.class, long.class));

        ClassDefinition definition = ClassDefinition.define(makeClassDesc("PlaceholderTemplatedHiddenClass"))
                .access(PUBLIC, FINAL)
                .addInterface(LongUnaryOperator.class);
        definition.defaultConstructor().access(PUBLIC);

        Parameter input = arg("input", long.class);
        MethodDefinition apply = definition.method("applyAsLong", long.class, input).access(PUBLIC);
        Variable accumulator = apply.body().declare("accumulator", placeholderHandle(transform).invoke(input));
        for (int i = 0; i < 30; i++) {
            apply.body().append(accumulator.set(accumulator.add(constantLong(1))));
        }
        apply.body().ret(accumulator.add(placeholder(offset).invoke("longValue", long.class)));

        CompiledUnit template = compileHiddenClassUnit(definition.build(), SPLITTING_POLICY);
        assertThat(template.report().classes().getFirst().methods().size()).isGreaterThan(2);

        MethodHandle addTenHandle = lookup().findStatic(TestCompilerUtils.class, "addTen", MethodType.methodType(long.class, long.class));
        MethodHandle identityHandle = MethodHandles.identity(long.class);

        LongUnaryOperator first = defineHiddenClassUnit(
                template.bind(ImmutableMap.of(offset, 100L, transform, addTenHandle)),
                LongUnaryOperator.class)
                .getDeclaredConstructor()
                .newInstance();
        LongUnaryOperator second = defineHiddenClassUnit(
                template.bind(ImmutableMap.of(offset, 200L, transform, identityHandle)),
                LongUnaryOperator.class)
                .getDeclaredConstructor()
                .newInstance();

        assertThat(first.getClass()).isNotSameAs(second.getClass());
        // (5 + 10) + 30 + 100 = 145
        assertThat(first.applyAsLong(5)).isEqualTo(145L);
        // 5 + 30 + 200 = 235
        assertThat(second.applyAsLong(5)).isEqualTo(235L);
    }
}
