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
package io.trino.operator.aggregation.state;

import io.airlift.log.Logger;
import io.trino.spi.function.AccumulatorState;

import java.io.IOException;
import java.io.InputStream;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassFile.ClassHierarchyResolverOption;
import java.lang.classfile.ClassFile.StackMapsOption;
import java.lang.classfile.ClassHierarchyResolver;
import java.lang.classfile.CodeBuilder;
import java.lang.classfile.CodeElement;
import java.lang.classfile.Instruction;
import java.lang.classfile.Label;
import java.lang.classfile.MethodModel;
import java.lang.classfile.Opcode;
import java.lang.classfile.TypeKind;
import java.lang.classfile.attribute.CodeAttribute;
import java.lang.classfile.instruction.ArrayLoadInstruction;
import java.lang.classfile.instruction.ArrayStoreInstruction;
import java.lang.classfile.instruction.BranchInstruction;
import java.lang.classfile.instruction.ConstantInstruction;
import java.lang.classfile.instruction.ConstantInstruction.LoadConstantInstruction;
import java.lang.classfile.instruction.ConvertInstruction;
import java.lang.classfile.instruction.FieldInstruction;
import java.lang.classfile.instruction.IncrementInstruction;
import java.lang.classfile.instruction.InvokeDynamicInstruction;
import java.lang.classfile.instruction.InvokeInstruction;
import java.lang.classfile.instruction.LabelTarget;
import java.lang.classfile.instruction.LineNumber;
import java.lang.classfile.instruction.LoadInstruction;
import java.lang.classfile.instruction.LookupSwitchInstruction;
import java.lang.classfile.instruction.NewMultiArrayInstruction;
import java.lang.classfile.instruction.NewObjectInstruction;
import java.lang.classfile.instruction.NewPrimitiveArrayInstruction;
import java.lang.classfile.instruction.NewReferenceArrayInstruction;
import java.lang.classfile.instruction.NopInstruction;
import java.lang.classfile.instruction.OperatorInstruction;
import java.lang.classfile.instruction.ReturnInstruction;
import java.lang.classfile.instruction.StackInstruction;
import java.lang.classfile.instruction.StoreInstruction;
import java.lang.classfile.instruction.SwitchCase;
import java.lang.classfile.instruction.TableSwitchInstruction;
import java.lang.classfile.instruction.ThrowInstruction;
import java.lang.classfile.instruction.TypeCheckInstruction;
import java.lang.constant.ClassDesc;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodHandles.Lookup;
import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.lang.classfile.ClassFile.ACC_FINAL;
import static java.lang.classfile.ClassFile.ACC_PUBLIC;
import static java.lang.classfile.ClassFile.ACC_STATIC;
import static java.lang.classfile.ClassFile.ACC_SYNTHETIC;
import static java.lang.constant.ConstantDescs.CD_VarHandle;
import static java.lang.constant.ConstantDescs.CD_int;
import static java.lang.constant.ConstantDescs.CD_long;
import static java.lang.constant.ConstantDescs.CD_void;
import static java.lang.invoke.MethodHandles.Lookup.ClassOption.NESTMATE;
import static java.util.Objects.requireNonNull;

/**
 * Generates <em>row input functions</em>: copies of the input function of an aggregation that take a {@link FlatStateView}
 * as the state and read and write its row directly where the input function calls an accessor of the state.
 * <p>
 * C2 inlines a call only if the profile of the calling method shows that the call is frequent, and every loop that inlines
 * an input function depends on the one profile of that function. HotSpot can compile an input function without ever
 * profiling it, and then no accessor is inlined, so each row allocates its view and makes a call for each field. A row
 * input function has no accessor calls. Default methods of the state are copied into it too, as they also call accessors.
 * Any other call of the input function stays, and C2 can still leave it out of line, but the view does not escape through it.
 * <p>
 * A wrong copy would return wrong results, so a function is copied only if everything in it is known to be copied
 * faithfully. The fused loops call any other function with the view itself.
 * <p>
 * This uses the class-file API of the JDK, as airlift's bytecode library generates code but does not transform existing code.
 */
final class RowInputFunctionCompiler
{
    private static final Logger log = Logger.get(RowInputFunctionCompiler.class);

    private static final ClassLoader CLASS_LOADER = FlatStateView.class.getClassLoader();
    private static final ClassDesc VIEW = classDesc(FlatStateView.class);
    private static final ClassDesc ROWS = classDesc(FlatStateRows.class);
    private static final ClassDesc BYTE_ARRAY = classDesc(byte[].class);

    private final Class<? extends AccumulatorState> stateInterface;
    private final List<FlatStateField> fields;
    private final Optional<String> pendingAdder;
    private final CodeBuilder code;
    // the default methods being copied, each called by the one before it
    private final Set<Method> activeDefaultMethods = new HashSet<>();
    private int nextLocal;

    private RowInputFunctionCompiler(
            Class<? extends AccumulatorState> stateInterface,
            List<FlatStateField> fields,
            Optional<String> pendingAdder,
            CodeBuilder code)
    {
        this.stateInterface = requireNonNull(stateInterface, "stateInterface is null");
        this.fields = requireNonNull(fields, "fields is null");
        this.pendingAdder = requireNonNull(pendingAdder, "pendingAdder is null");
        this.code = requireNonNull(code, "code is null");
    }

    /**
     * Returns a function that returns the row input function of an input function, with the same type. The input function is
     * a direct handle of a static method whose only state is of {@code stateInterface}. Each method is copied once, so every
     * signature of an aggregation shares the copy and its profile. The result is empty if the method has anything that is not
     * known to be copied faithfully, or is in a plugin, whose classes cannot link to the classes of the rows.
     *
     * @param fields the fields of the state in the row
     * @param pendingAdder the method that adds to {@link FlatStateView#pending}
     */
    static Function<MethodHandle, Optional<MethodHandle>> rowInputFunctionGenerator(
            Class<? extends AccumulatorState> stateInterface,
            List<FlatStateField> fields,
            Optional<String> pendingAdder)
    {
        Map<Method, Optional<MethodHandle>> rowInputFunctions = new ConcurrentHashMap<>();
        return inputFunction -> {
            try {
                Method method = MethodHandles.lookup().revealDirect(inputFunction).reflectAs(Method.class, MethodHandles.lookup());
                // checked before the map, which would keep the class loader of a plugin's method
                if (method.getDeclaringClass().getClassLoader() != CLASS_LOADER || stateInterface.getClassLoader() != CLASS_LOADER) {
                    return Optional.empty();
                }
                return rowInputFunctions.computeIfAbsent(method, _ -> generateRowInputFunction(method, inputFunction.type(), stateInterface, fields, pendingAdder));
            }
            catch (RuntimeException | LinkageError e) {
                // the aggregation still fuses, through its view
                log.error(e, "Error generating row input function for %s of %s", inputFunction, stateInterface.getName());
                return Optional.empty();
            }
        };
    }

    private static Optional<MethodHandle> generateRowInputFunction(
            Method method,
            MethodType type,
            Class<? extends AccumulatorState> stateInterface,
            List<FlatStateField> fields,
            Optional<String> pendingAdder)
    {
        Class<?> declaringClass = method.getDeclaringClass();
        try {
            if (!Modifier.isStatic(method.getModifiers()) || Modifier.isSynchronized(method.getModifiers())) {
                throw new UnsupportedFunctionException("not static, or synchronized");
            }
            if (Arrays.stream(method.getParameterTypes()).filter(parameter -> isState(stateInterface, parameter)).count() != 1) {
                throw new UnsupportedFunctionException("does not take exactly one state");
            }
            CodeAttribute body = methodBody(method);
            byte[] classfile = ClassFile.of(
                            StackMapsOption.GENERATE_STACK_MAPS,
                            ClassHierarchyResolverOption.of(ClassHierarchyResolver.ofClassLoading(CLASS_LOADER)))
                    .build(ClassDesc.of(declaringClass.getName() + "$Row"), classBuilder -> classBuilder
                            .withFlags(ACC_FINAL | ACC_SYNTHETIC)
                            .withMethodBody(
                                    method.getName(),
                                    type.describeConstable().orElseThrow(),
                                    ACC_PUBLIC | ACC_STATIC,
                                    code -> new RowInputFunctionCompiler(stateInterface, fields, pendingAdder, code).copy(body, Optional.empty())));
            // a nestmate, since the function can use private members of its class
            Lookup lookup = MethodHandles.privateLookupIn(declaringClass, MethodHandles.lookup()).defineHiddenClass(classfile, true, NESTMATE);
            return Optional.of(lookup.findStatic(lookup.lookupClass(), method.getName(), type));
        }
        catch (UnsupportedFunctionException e) {
            log.debug("No row input function for %s: %s", method, e.getMessage());
            return Optional.empty();
        }
        catch (IOException | ReflectiveOperationException e) {
            throw new RuntimeException("Error generating row input function for " + method, e);
        }
    }

    private static CodeAttribute methodBody(Method method)
            throws IOException
    {
        Class<?> declaringClass = method.getDeclaringClass();
        String descriptor = methodTypeDesc(method).descriptorString();
        try (InputStream stream = declaringClass.getClassLoader().getResourceAsStream(declaringClass.getName().replace('.', '/') + ".class")) {
            if (stream == null) {
                throw new UnsupportedFunctionException("no class file for " + declaringClass.getName());
            }
            MethodModel model = ClassFile.of().parse(stream.readAllBytes()).methods().stream()
                    .filter(candidate -> candidate.methodName().equalsString(method.getName()) && candidate.methodType().equalsString(descriptor))
                    .findFirst()
                    .orElseThrow();
            return (CodeAttribute) model.code().orElseThrow();
        }
    }

    /**
     * Copies a method body whose locals start at {@code nextLocal}.
     *
     * @param end for a method copied into another, where to continue instead of returning, with the result on the stack
     */
    private void copy(CodeAttribute body, Optional<Label> end)
    {
        if (end.isPresent() && !body.exceptionHandlers().isEmpty()) {
            // a handler would drop the values the outer method has on the stack
            throw new UnsupportedFunctionException("default method has an exception handler");
        }
        body.exceptionHandlers().forEach(handler -> handler.catchType().ifPresent(type -> checkNotState(type.asSymbol())));
        int firstLocal = nextLocal;
        nextLocal += body.maxLocals();
        Map<Label, Label> labels = new HashMap<>();
        body.exceptionHandlers().forEach(handler -> code.exceptionCatch(
                label(labels, handler.tryStart()),
                label(labels, handler.tryEnd()),
                label(labels, handler.handler()),
                handler.catchType()));

        for (CodeElement element : body) {
            switch (element) {
                case LabelTarget target -> code.labelBinding(label(labels, target.label()));
                case LineNumber line -> {
                    // the lines of a default method are of another file
                    if (end.isEmpty()) {
                        code.with(line);
                    }
                }
                case LoadInstruction load -> code.loadLocal(load.typeKind(), firstLocal + load.slot());
                case StoreInstruction store -> code.storeLocal(store.typeKind(), firstLocal + store.slot());
                case IncrementInstruction increment -> code.iinc(firstLocal + increment.slot(), increment.constant());
                case BranchInstruction branch -> code.branch(branch.opcode(), label(labels, branch.target()));
                case TableSwitchInstruction table -> code.tableswitch(
                        table.lowValue(),
                        table.highValue(),
                        label(labels, table.defaultTarget()),
                        copyCases(labels, table.cases()));
                case LookupSwitchInstruction lookup -> code.lookupswitch(label(labels, lookup.defaultTarget()), copyCases(labels, lookup.cases()));
                case ReturnInstruction returnInstruction -> end.ifPresentOrElse(code::goto_, () -> code.with(returnInstruction));
                case InvokeInstruction invoke -> copyInvoke(invoke, end.isPresent());
                case InvokeDynamicInstruction invoke -> {
                    checkNotInDefaultMethod(end);
                    checkNoState(invoke.typeSymbol());
                    code.with(invoke);
                }
                case FieldInstruction field -> {
                    checkNotInDefaultMethod(end);
                    checkNotState(field.typeSymbol());
                    code.with(field);
                }
                case TypeCheckInstruction check -> {
                    checkClass(check.type().asSymbol(), end.isPresent());
                    code.with(check);
                }
                case NewObjectInstruction newObject -> {
                    checkClass(newObject.className().asSymbol(), end.isPresent());
                    code.with(newObject);
                }
                case NewReferenceArrayInstruction newArray -> {
                    checkClass(newArray.componentType().asSymbol(), end.isPresent());
                    code.with(newArray);
                }
                case NewMultiArrayInstruction newArray -> {
                    checkClass(newArray.arrayType().asSymbol(), end.isPresent());
                    code.with(newArray);
                }
                case LoadConstantInstruction constant -> {
                    switch (constant.constantValue()) {
                        case ClassDesc type -> checkClass(type, end.isPresent());
                        case Integer _, Long _, Float _, Double _, String _ -> {}
                        default -> throw new UnsupportedFunctionException("loads constant " + constant.constantValue());
                    }
                    code.with(constant);
                }
                case ConstantInstruction constant -> code.with(constant);
                case ArrayLoadInstruction load -> code.with(load);
                case ArrayStoreInstruction store -> code.with(store);
                case NewPrimitiveArrayInstruction newArray -> code.with(newArray);
                case OperatorInstruction operator -> code.with(operator);
                case ConvertInstruction convert -> code.with(convert);
                case StackInstruction stack -> code.with(stack);
                case ThrowInstruction throwInstruction -> code.with(throwInstruction);
                case NopInstruction nop -> code.with(nop);
                case Instruction instruction -> throw new UnsupportedFunctionException("has instruction " + instruction.opcode());
                // debug information, and stack maps, which are generated for the copy
                default -> {}
            }
        }
    }

    private Label label(Map<Label, Label> labels, Label label)
    {
        return labels.computeIfAbsent(label, _ -> code.newLabel());
    }

    private List<SwitchCase> copyCases(Map<Label, Label> labels, List<SwitchCase> cases)
    {
        return cases.stream()
                .map(switchCase -> SwitchCase.of(switchCase.caseValue(), label(labels, switchCase.target())))
                .collect(toImmutableList());
    }

    private void copyInvoke(InvokeInstruction invoke, boolean inDefaultMethod)
    {
        if (!isState(invoke.owner().asSymbol())) {
            checkNoState(invoke.typeSymbol());
            if (inDefaultMethod) {
                checkPublic(invoke);
            }
            code.with(invoke);
            return;
        }
        String name = invoke.name().stringValue();
        MethodTypeDesc type = invoke.typeSymbol();
        checkNoState(type);
        if (invoke.opcode() == Opcode.INVOKEINTERFACE) {
            for (FlatStateField field : fields) {
                if (name.equals(field.getterName().orElseThrow()) && type.equals(MethodTypeDesc.of(classDesc(field.type())))) {
                    readField(field);
                    return;
                }
                if (name.equals(field.setterName().orElseThrow()) && type.equals(MethodTypeDesc.of(CD_void, classDesc(field.type())))) {
                    writeField(field);
                    return;
                }
            }
            if (pendingAdder.isPresent() && name.equals(pendingAdder.get()) && type.equals(MethodTypeDesc.of(CD_void, CD_long))) {
                addPending();
                return;
            }
            Optional<Method> defaultMethod = Arrays.stream(stateInterface.getMethods())
                    .filter(Method::isDefault)
                    .filter(method -> method.getName().equals(name) && methodTypeDesc(method).equals(type))
                    .findFirst();
            if (defaultMethod.isPresent()) {
                copyDefaultMethod(defaultMethod.get());
                return;
            }
        }
        throw new UnsupportedFunctionException("calls " + name + " of the state");
    }

    // the class of the input function may not have the access of the state interface, which can be in another package
    private static void checkPublic(InvokeInstruction invoke)
    {
        Class<?> owner = elementClass(invoke.owner().asSymbol());
        if (!Modifier.isPublic(owner.getModifiers()) || Arrays.stream(owner.getMethods())
                .noneMatch(method -> invoke.name().equalsString(method.getName()) && methodTypeDesc(method).equals(invoke.typeSymbol()))) {
            throw new UnsupportedFunctionException("default method calls a method that is not public: " + invoke.name().stringValue());
        }
    }

    private static void checkNotInDefaultMethod(Optional<Label> end)
    {
        if (end.isPresent()) {
            throw new UnsupportedFunctionException("default method uses a field or a lambda");
        }
    }

    private void copyDefaultMethod(Method method)
    {
        if (!activeDefaultMethods.add(method)) {
            throw new UnsupportedFunctionException("default method calls itself: " + method.getName());
        }
        CodeAttribute body;
        try {
            body = methodBody(method);
        }
        catch (IOException e) {
            throw new RuntimeException("Error reading " + method, e);
        }
        // the arguments are on the stack, the last one on top
        int[] slots = new int[method.getParameterCount()];
        int slot = nextLocal + 1;
        for (int parameter = 0; parameter < slots.length; parameter++) {
            slots[parameter] = slot;
            slot += TypeKind.from(method.getParameterTypes()[parameter]).slotSize();
        }
        for (int parameter = slots.length - 1; parameter >= 0; parameter--) {
            code.storeLocal(TypeKind.from(method.getParameterTypes()[parameter]), slots[parameter]);
        }
        code.astore(nextLocal);
        Label end = code.newLabel();
        copy(body, Optional.of(end));
        code.labelBinding(end);
        activeDefaultMethods.remove(method);
    }

    private void readField(FlatStateField field)
    {
        int view = storeView();
        if (field.type() == boolean.class || field.type() == byte.class) {
            loadSlabAndOffset(view, field);
            code.baload();
            return;
        }
        ClassDesc type = classDesc(field.type());
        code.getstatic(ROWS, handleName(field.type()), CD_VarHandle);
        loadSlabAndOffset(view, field);
        code.invokevirtual(CD_VarHandle, "get", MethodTypeDesc.of(type, BYTE_ARRAY, CD_int));
    }

    private void writeField(FlatStateField field)
    {
        TypeKind kind = TypeKind.from(field.type());
        int value = allocateLocal(kind);
        code.storeLocal(kind, value);
        int view = storeView();
        if (field.type() == boolean.class || field.type() == byte.class) {
            loadSlabAndOffset(view, field);
            code.iload(value).bastore();
            return;
        }
        code.getstatic(ROWS, handleName(field.type()), CD_VarHandle);
        loadSlabAndOffset(view, field);
        code.loadLocal(kind, value);
        code.invokevirtual(CD_VarHandle, "set", MethodTypeDesc.of(CD_void, BYTE_ARRAY, CD_int, classDesc(field.type())));
    }

    private void addPending()
    {
        int addend = allocateLocal(TypeKind.LONG);
        code.lstore(addend);
        code.checkcast(VIEW)
                .dup()
                .getfield(VIEW, "pending", CD_long)
                .lload(addend)
                .ladd()
                .putfield(VIEW, "pending", CD_long);
    }

    private int storeView()
    {
        int view = allocateLocal(TypeKind.REFERENCE);
        code.checkcast(VIEW).astore(view);
        return view;
    }

    private void loadSlabAndOffset(int view, FlatStateField field)
    {
        code.aload(view)
                .getfield(VIEW, "slab", BYTE_ARRAY)
                .aload(view)
                .getfield(VIEW, field.wide() ? "wideOffset" : "narrowOffset", CD_int)
                .loadConstant(field.offset())
                .iadd();
    }

    private int allocateLocal(TypeKind kind)
    {
        int local = nextLocal;
        nextLocal += kind.slotSize();
        return local;
    }

    private boolean isState(ClassDesc type)
    {
        return isState(stateInterface, elementClass(type));
    }

    // whether a value of the type, other than Object, can be a state
    private static boolean isState(Class<?> stateInterface, Class<?> type)
    {
        return type != Object.class && (type.isAssignableFrom(stateInterface) || stateInterface.isAssignableFrom(type));
    }

    // With no other value that can be a state, every state whose methods the function calls is its argument, the view.
    private void checkNotState(ClassDesc type)
    {
        if (isState(type)) {
            throw new UnsupportedFunctionException("uses a state other than through the methods of its argument");
        }
    }

    private void checkClass(ClassDesc type, boolean inDefaultMethod)
    {
        checkNotState(type);
        // see checkPublic
        if (inDefaultMethod && !Modifier.isPublic(elementClass(type).getModifiers())) {
            throw new UnsupportedFunctionException("default method uses a class that is not public: " + type.displayName());
        }
    }

    /**
     * Returns the class of {@code type}, or of its elements if it is an array.
     */
    private static Class<?> elementClass(ClassDesc type)
    {
        while (type.isArray()) {
            type = type.componentType();
        }
        try {
            if (type.isPrimitive()) {
                return (Class<?>) type.resolveConstantDesc(MethodHandles.lookup());
            }
            String descriptor = type.descriptorString();
            return Class.forName(descriptor.substring(1, descriptor.length() - 1).replace('/', '.'), false, CLASS_LOADER);
        }
        catch (ReflectiveOperationException e) {
            throw new UnsupportedFunctionException("uses a class that cannot be loaded: " + type.displayName());
        }
    }

    private void checkNoState(MethodTypeDesc type)
    {
        checkNotState(type.returnType());
        type.parameterList().forEach(this::checkNotState);
    }

    private static String handleName(Class<?> type)
    {
        if (type == long.class) {
            return "LONG_HANDLE";
        }
        if (type == double.class) {
            return "DOUBLE_HANDLE";
        }
        if (type == int.class) {
            return "INT_HANDLE";
        }
        throw new IllegalArgumentException("no byte array view of " + type);
    }

    private static MethodTypeDesc methodTypeDesc(Method method)
    {
        return MethodTypeDesc.of(classDesc(method.getReturnType()), Arrays.stream(method.getParameterTypes())
                .map(RowInputFunctionCompiler::classDesc)
                .collect(toImmutableList()));
    }

    private static ClassDesc classDesc(Class<?> type)
    {
        return type.describeConstable().orElseThrow();
    }

    private static final class UnsupportedFunctionException
            extends RuntimeException
    {
        private UnsupportedFunctionException(String message)
        {
            super(message);
        }
    }
}
