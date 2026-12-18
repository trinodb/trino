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
import io.airlift.classfile.CompilationException;
import io.airlift.classfile.CompilationLimitException;
import io.airlift.classfile.CompilationPolicy;
import io.airlift.classfile.CompiledUnit;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Placeholder;
import io.airlift.classfile.StandardClassDefiner;
import io.airlift.classfile.Variable;
import io.airlift.slice.SizeOf;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.SqlTypeExpression;
import org.junit.jupiter.api.Test;

import java.lang.constant.ClassDesc;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.function.BiFunction;
import java.util.function.IntUnaryOperator;
import java.util.function.LongSupplier;
import java.util.function.LongUnaryOperator;
import java.util.function.Supplier;

import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.classData;
import static io.airlift.classfile.BytecodeExpressions.constantClass;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.constantNull;
import static io.airlift.classfile.BytecodeExpressions.constantString;
import static io.airlift.classfile.BytecodeExpressions.getStatic;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.placeholder;
import static io.airlift.classfile.BytecodeExpressions.placeholderHandle;
import static io.airlift.classfile.BytecodeExpressions.setStatic;
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.airlift.classfile.Parameter.arg;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.gen.LambdaMetafactoryGenerator.generateMetafactory;
import static io.trino.sql.gen.SqlTypeExpression.constantType;
import static io.trino.sql.gen.SqlTypeExpression.typeExpression;
import static io.trino.util.CompilerUtils.compileHiddenClassUnit;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.defineHiddenClassUnit;
import static io.trino.util.CompilerUtils.defineHiddenClassWithClassData;
import static io.trino.util.CompilerUtils.defineNamedClass;
import static io.trino.util.CompilerUtils.isCompilerLimitExceeded;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.invoke.MethodHandles.lookup;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestCompilerUtils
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
    void testReusableCompiledUnitWithSwappedClassData()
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
    void testDefineHiddenClassWithClassDataAcceptingClassInstance()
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
    void testSizeOfInstanceSizeInHiddenClassInitializer()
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
    void testHiddenClassLambdaMetafactoryStaticAndInstance()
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
                definition.type(),
                IntUnaryOperator.class,
                staticTarget,
                ImmutableList.of(constantInt(3)));
        BytecodeExpression instanceLambda = generateMetafactory(
                definition.type(),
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
    void testLambdaMetafactoryRejectsVoidTargetForValueReturningInterface()
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("InvalidVoidLambdaTarget"))
                .access(PUBLIC, FINAL);
        MethodDefinition voidTarget = definition.method("doNothing", void.class)
                .access(PRIVATE, STATIC);
        voidTarget.body().ret();

        assertThatThrownBy(() -> generateMetafactory(definition.type(), LongSupplier.class, voidTarget, ImmutableList.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("returns void");
    }

    @Test
    void testLambdaMetafactoryRejectsInstanceTargetFromDifferentClass()
    {
        ClassDefinition defining = ClassDefinition.define(makeClassDesc("DefiningHiddenClass"))
                .access(PUBLIC, FINAL);
        ClassDefinition other = ClassDefinition.define(makeClassDesc("OtherHiddenClass"))
                .access(PUBLIC, FINAL);
        MethodDefinition otherInstanceMethod = other.method("compute", long.class)
                .access(PUBLIC);
        otherInstanceMethod.body().ret(constantLong(1));

        assertThatThrownBy(() -> generateMetafactory(
                defining.type(),
                LongSupplier.class,
                otherInstanceMethod,
                ImmutableList.of(otherInstanceMethod.thisVariable())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("declared on");
    }

    @Test
    void testLambdaMetafactoryInterfaceTarget()
            throws ReflectiveOperationException
    {
        ClassDefinition definition = ClassDefinition.defineInterface(makeClassDesc("LambdaInterfaceHost"))
                .access(PUBLIC);

        Parameter captured = arg("captured", int.class);
        Parameter input = arg("input", int.class);
        MethodDefinition target = definition.method("compute", int.class, captured, input)
                .access(PUBLIC, STATIC);
        target.body().ret(captured.multiply(constantInt(10)).add(input));

        definition.method("create", IntUnaryOperator.class)
                .access(PUBLIC, STATIC)
                .body()
                .ret(generateMetafactory(definition.type(), IntUnaryOperator.class, target, ImmutableList.of(constantInt(3))));

        Class<?> host = defineNamedClass(definition.build(), Object.class);
        IntUnaryOperator operator = (IntUnaryOperator) host.getMethod("create").invoke(null);
        assertThat(operator.applyAsInt(7)).isEqualTo(37);
    }

    @Test
    void testSqlTypeExpression()
            throws ReflectiveOperationException
    {
        assertThatThrownBy(() -> typeExpression(BIGINT, constantInt(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Expected Type expression");

        ArrayType arrayType = new ArrayType(BIGINT);
        assertThat(typeExpression(arrayType, boundConstant(arrayType, ArrayType.class)).expression().type())
                .isEqualTo(classDesc(ArrayType.class));

        assertThat(sqlTypeRoundTrip(BIGINT, 42L)).isEqualTo(42L);
        assertThat(sqlTypeRoundTrip(BOOLEAN, true)).isEqualTo(true);
        assertThat(sqlTypeRoundTrip(DOUBLE, 1.5)).isEqualTo(1.5);
        assertThat(sqlTypeRoundTrip(VARCHAR, utf8Slice("abc"))).isEqualTo(utf8Slice("abc"));

        BlockBuilder elementBuilder = BIGINT.createFixedSizeBlockBuilder(1);
        BIGINT.writeLong(elementBuilder, 99L);
        Block outputArray = (Block) sqlTypeRoundTrip(arrayType, elementBuilder.build());
        assertThat(outputArray.getPositionCount()).isEqualTo(1);
        assertThat(BIGINT.getLong(outputArray, 0)).isEqualTo(99L);
    }

    private static Object sqlTypeRoundTrip(Type type, Object value)
            throws ReflectiveOperationException
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("SqlTypeExpressionRoundTrip"))
                .access(PUBLIC, FINAL)
                .addInterface(BiFunction.class);
        definition.defaultConstructor().access(PUBLIC);

        Parameter builderParameter = arg("blockBuilder", Object.class);
        Parameter valueParameter = arg("value", Object.class);
        MethodDefinition apply = definition.method("apply", Object.class, builderParameter, valueParameter).access(PUBLIC);
        SqlTypeExpression sqlType = constantType(type);
        Variable builder = apply.body().declare("builder", builderParameter.cast(BlockBuilder.class));
        BytecodeExpression readValue = sqlType.getValue(builder.invoke("build", Block.class), constantInt(0));
        assertThat(readValue.type()).isEqualTo(classDesc(type.getJavaType()));
        apply.body()
                .append(sqlType.writeValue(builder, valueParameter))
                .ret(readValue.cast(Object.class));

        @SuppressWarnings("unchecked")
        BiFunction<BlockBuilder, Object, Object> roundTrip = defineHiddenClass(definition.build(), BiFunction.class)
                .getDeclaredConstructor()
                .newInstance();
        return roundTrip.apply(type.createBlockBuilder(null, 1), value);
    }

    @Test
    void testSplitCompiledUnitWithSwappedClassData()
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
    void testReusableCompiledUnitWithPlaceholders()
            throws ReflectiveOperationException
    {
        Placeholder<Long> offset = Placeholder.of("offset", long.class);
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
        apply.body().ret(accumulator.add(placeholder(offset)));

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

    @Test
    void testIsCompilerLimitExceededForClassfileExceptions()
    {
        // Exceed the real 65,535-byte JVM UTF-8 constant-pool entry limit under default policy
        ClassDefinition oversized = ClassDefinition.define(makeClassDesc("OversizedUtf8Constant"))
                .access(PUBLIC, FINAL);
        oversized.method("value", String.class)
                .access(PUBLIC, STATIC)
                .body()
                .ret(constantString("a".repeat(65_536)));
        assertThatThrownBy(() -> compileHiddenClassUnit(oversized.build()))
                .isInstanceOf(CompilationLimitException.class)
                .satisfies(e -> assertThat(isCompilerLimitExceeded(e)).isTrue());

        // A non-limit CompilationException (e.g. unresolved type) must not be reported as a limit failure
        ClassDefinition invalid = ClassDefinition.define(makeClassDesc("NonLimitCompilationFailure"))
                .access(PUBLIC, FINAL);
        ClassDesc missingType = ClassDesc.of("io.trino.nonexistent.MissingType");
        invalid.method("missing", missingType)
                .access(PUBLIC, STATIC)
                .body()
                .ret(constantNull(missingType));
        assertThatThrownBy(() -> compileHiddenClassUnit(invalid.build()))
                .isInstanceOf(CompilationException.class)
                .isNotInstanceOf(CompilationLimitException.class)
                .satisfies(e -> assertThat(isCompilerLimitExceeded(e)).isFalse());
    }

    @Test
    void testDefineHiddenClassWithAccessedClassAndClassData()
            throws ReflectiveOperationException
    {
        // Define a marker interface in a separate child classloader to simulate a plugin class
        ClassDefinition pluginInterface = ClassDefinition.defineInterface(ClassDesc.of("io.trino.test.plugin.PluginMarker"))
                .access(PUBLIC);
        Class<?> pluginType = StandardClassDefiner.builder(CompilerUtils.class.getClassLoader())
                .build()
                .defineClass(pluginInterface.build());

        ClassDefinition definition = ClassDefinition.define(makeClassDesc("PluginHiddenClassWithData"))
                .access(PUBLIC, FINAL)
                .addInterface(LongUnaryOperator.class)
                .addInterface(pluginType);
        definition.defaultConstructor().access(PUBLIC);

        Parameter input = arg("input", long.class);
        BytecodeExpression offset = classData(Long.class).invoke("longValue", long.class);
        BytecodeExpression factor = boundConstant(3L, Long.class).invoke("longValue", long.class);
        definition.method("applyAsLong", long.class, input)
                .access(PUBLIC)
                .body()
                .ret(input.multiply(factor).add(offset));

        Class<? extends LongUnaryOperator> firstClass = defineHiddenClassWithClassData(definition.build(), LongUnaryOperator.class, pluginType, 10L);
        Class<? extends LongUnaryOperator> secondClass = defineHiddenClassWithClassData(definition.build(), LongUnaryOperator.class, pluginType, 20L);

        assertThat(pluginType.isAssignableFrom(firstClass)).isTrue();
        assertThat(firstClass.getClassLoader()).isSameAs(secondClass.getClassLoader());
        assertThat(firstClass.getDeclaredConstructor().newInstance().applyAsLong(5)).isEqualTo(25L);
        assertThat(secondClass.getDeclaredConstructor().newInstance().applyAsLong(5)).isEqualTo(35L);
    }
}
