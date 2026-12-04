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

import com.google.common.collect.ImmutableList;
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.BytecodeNode;
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.IfStatement;
import io.airlift.bytecode.expression.BytecodeExpression;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BlockBuilderStatus;
import io.trino.spi.type.Type;
import io.trino.sql.gen.ExpressionBytecodeCompiler.LetBinding;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantFalse;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantNull;
import static io.trino.sql.gen.BytecodeUtils.fitsJitCompilableMethod;
import static io.trino.sql.gen.SqlTypeBytecodeExpression.constantType;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static io.trino.util.CompilerUtils.makeClassName;

public class ArrayConstructorCodeGenerator
        implements BytecodeGenerator
{
    // Larger arrays are built by helper methods to stay under the JVM method size limit
    static final int LARGE_ARRAY_ELEMENT_COUNT = 64;

    // JVM limit
    private static final int MAX_PARAMETER_SLOTS = 255;

    private final Type elementType;
    private final List<Expression> elements;

    public ArrayConstructorCodeGenerator(Array array)
    {
        elementType = array.elementType();
        elements = array.elements();
    }

    @Override
    public BytecodeNode generateExpression(BytecodeGeneratorContext context)
    {
        CallSiteBinder binder = context.getCallSiteBinder();
        Scope scope = context.getScope();

        BytecodeBlock block = new BytecodeBlock().setDescription("Constructor for array(%s)".formatted(elementType));

        Variable blockBuilder = scope.getOrCreateTempVariable(BlockBuilder.class);
        block.append(blockBuilder.set(constantType(binder, elementType).invoke("createBlockBuilder", BlockBuilder.class, constantNull(BlockBuilderStatus.class), constantInt(elements.size()))));

        // TODO split by estimated size instead of element count; up to LARGE_ARRAY_ELEMENT_COUNT heavy elements still produce a method too large to JIT
        List<ElementInfo> infos = elements.size() > LARGE_ARRAY_ELEMENT_COUNT ? elementInfos(context) : ImmutableList.of();
        if (!infos.isEmpty() && canSplit(infos, context)) {
            int next = 0;
            while (next < elements.size()) {
                PartialArrayConstructor partial = generatePartialArrayConstructor(next, infos, context);
                block.getVariable(scope.getThis());
                for (Parameter argument : context.getContextArguments()) {
                    block.getVariable(argument);
                }
                for (Variable local : partial.capturedLocals()) {
                    block.getVariable(local);
                }
                block.getVariable(blockBuilder);
                block.invokeVirtual(partial.method());
                next = partial.nextElement();
            }
        }
        else {
            for (int i = 0; i < elements.size(); i++) {
                block.append(elementWriter(i, context, blockBuilder));
            }
        }

        block.append(blockBuilder.invoke("build", Block.class));
        scope.releaseTempVariableForReuse(blockBuilder);
        block.append(context.wasNull().set(constantFalse()));

        return block;
    }

    private List<ElementInfo> elementInfos(BytecodeGeneratorContext context)
    {
        return elements.stream()
                .map(element -> new ElementInfo(localsUsedBy(element, context), declaresHelperMethods(element)))
                .collect(toImmutableList());
    }

    private BytecodeBlock elementWriter(int index, BytecodeGeneratorContext context, BytecodeExpression blockBuilder)
    {
        CallSiteBinder binder = context.getCallSiteBinder();
        Scope scope = context.getScope();
        BytecodeBlock block = new BytecodeBlock();
        if (isClassDumpEnabled()) {
            block.comment("Clean wasNull and generate " + index + "-th element of array");
        }
        Variable element = scope.getOrCreateTempVariable(binder.getAccessibleType(elementType.getJavaType()));
        block.append(context.wasNull().set(constantFalse()));
        block.append(context.generate(elements.get(index)));
        block.putVariable(element);
        block.append(new IfStatement()
                .condition(context.wasNull())
                .ifTrue(blockBuilder.invoke("appendNull", BlockBuilder.class).pop())
                .ifFalse(constantType(binder, elementType).writeValue(blockBuilder, element).pop()));
        scope.releaseTempVariableForReuse(element);
        return block;
    }

    // Helpers cannot see the locals of the enclosing method, so Let bindings and the locals read by references (e.g. SQL
    // routine variables) used by the element are passed to them. Other locals may be unassigned (filter result) or are
    // reloaded (input blocks).
    private static Set<Variable> localsUsedBy(Expression element, BytecodeGeneratorContext context)
    {
        Set<Variable> locals = new LinkedHashSet<>();
        IrUtils.preOrder(element).forEach(node -> {
            if (node instanceof Reference reference) {
                LetBinding binding = context.lets().get(reference.name());
                if (binding != null) {
                    locals.add(binding.value());
                    locals.add(binding.wasNull());
                }
                else {
                    locals.addAll(context.getExpressionCompiler().localsRead(reference, context.getScope()));
                }
            }
        });
        return locals;
    }

    private static Optional<Variable> findVariable(Scope scope, String name)
    {
        try {
            return Optional.of(scope.getVariable(name));
        }
        catch (IllegalArgumentException _) {
            return Optional.empty();
        }
    }

    private static boolean isTempVariable(Scope scope, Variable variable)
    {
        try {
            scope.getTempVariable(variable.getName());
            return true;
        }
        catch (IllegalArgumentException _) {
            return false;
        }
    }

    private static Optional<Variable> sessionToCapture(BytecodeGeneratorContext context)
    {
        return findVariable(context.getScope(), "session")
                .filter(variable -> context.getContextArguments().stream().noneMatch(argument -> argument.getName().equals(variable.getName())));
    }

    private static int slotSize(Collection<Variable> variables)
    {
        return variables.stream()
                .mapToInt(variable -> variable.getType().getSlotSize())
                .sum();
    }

    // Parameter slots left after the instance, the context arguments and the block builder
    private static int availableSlots(BytecodeGeneratorContext context)
    {
        int used = 1 + 1 + context.getContextArguments().stream()
                .mapToInt(argument -> argument.getType().getSlotSize())
                .sum();
        return MAX_PARAMETER_SLOTS - used;
    }

    // Otherwise the array is generated inline
    private static boolean canSplit(List<ElementInfo> infos, BytecodeGeneratorContext context)
    {
        int sessionSlots = slotSize(sessionToCapture(context).stream().toList());
        for (ElementInfo info : infos) {
            if (sessionSlots + slotSize(info.locals()) > availableSlots(context)) {
                return false;
            }
        }
        return true;
    }

    // Generating such an expression declares helper methods
    private static boolean declaresHelperMethods(Expression expression)
    {
        return IrUtils.preOrder(expression).anyMatch(node ->
                (node instanceof Array array && array.elements().size() > LARGE_ARRAY_ELEMENT_COUNT) ||
                        (node instanceof Row row && row.items().size() > RowConstructorCodeGenerator.MEGAMORPHIC_FIELD_COUNT));
    }

    // Let bindings are rebound to the passed values
    private static Map<String, LetBinding> rebindLets(Map<String, LetBinding> lets, Map<Variable, Variable> helperLocals)
    {
        Map<String, LetBinding> rebound = new HashMap<>();
        lets.forEach((name, binding) -> {
            if (helperLocals.containsKey(binding.value())) {
                rebound.put(name, new LetBinding(helperLocals.get(binding.value()), helperLocals.get(binding.wasNull())));
            }
        });
        return rebound;
    }

    private static BytecodeGeneratorContext helperContext(
            BytecodeGeneratorContext parentContext,
            ExpressionBytecodeCompiler expressionCompiler,
            Scope scope,
            ClassDefinition classDefinition,
            CallSiteBinder callSiteBinder,
            CachedInstanceBinder cachedInstanceBinder,
            Map<Variable, Variable> helperLocals)
    {
        return new BytecodeGeneratorContext(
                expressionCompiler,
                scope,
                callSiteBinder,
                cachedInstanceBinder,
                parentContext.getFunctionManager(),
                parentContext.getMetadata(),
                classDefinition,
                parentContext.getContextArguments(),
                rebindLets(parentContext.lets(), helperLocals));
    }

    private static List<Parameter> helperParameters(BytecodeGeneratorContext parentContext, Map<Variable, String> capturedNames, Parameter blockBuilderParameter)
    {
        List<Parameter> parameters = new ArrayList<>(parentContext.getContextArguments());
        capturedNames.forEach((local, name) -> parameters.add(arg(name, local.getType())));
        parameters.add(blockBuilderParameter);
        return parameters;
    }

    // The locals to pass are known only once the elements of the helper are chosen, and the elements are chosen by
    // their size. So the elements are packed first in a scratch class, where the locals are declared as the elements
    // are added, and then generated in the helper that takes exactly their locals as parameters.
    private PartialArrayConstructor generatePartialArrayConstructor(int start, List<ElementInfo> infos, BytecodeGeneratorContext parentContext)
    {
        int end = packElements(start, infos, parentContext);
        checkState(end > start, "no element emitted");

        Set<Variable> capturedLocals = new LinkedHashSet<>();
        sessionToCapture(parentContext).ifPresent(capturedLocals::add);
        for (int i = start; i < end; i++) {
            capturedLocals.addAll(infos.get(i).locals());
        }
        ParameterNames names = new ParameterNames(parentContext.getScope());
        Map<Variable, String> capturedNames = new LinkedHashMap<>();
        capturedLocals.forEach(local -> capturedNames.put(local, names.nameOf(local)));

        ClassDefinition classDefinition = parentContext.getClassDefinition();
        Parameter blockBuilderParameter = arg("blockBuilder", BlockBuilder.class);
        MethodDefinition methodDefinition = classDefinition.declareMethod(
                a(PUBLIC),
                "partialArrayConstructor" + classDefinition.getMethods().size(),
                type(void.class),
                helperParameters(parentContext, capturedNames, blockBuilderParameter));

        Scope scope = methodDefinition.getScope();
        BytecodeBlock block = methodDefinition.getBody();
        scope.declareVariable("wasNull", block, constantFalse());

        Map<Variable, Variable> helperLocals = new HashMap<>();
        capturedNames.forEach((local, name) -> helperLocals.put(local, scope.getVariable(name)));
        BytecodeGeneratorContext context = helperContext(parentContext, parentContext.getExpressionCompiler(), scope, classDefinition, parentContext.getCallSiteBinder(), parentContext.getCachedInstanceBinder(), helperLocals);
        for (int i = start; i < end; i++) {
            block.append(elementWriter(i, context, blockBuilderParameter));
        }
        block.ret();
        return new PartialArrayConstructor(methodDefinition, ImmutableList.copyOf(capturedLocals), end);
    }

    // Returns the end of the elements of a helper that fits the JIT limit and the parameter slots
    private int packElements(int start, List<ElementInfo> infos, BytecodeGeneratorContext parentContext)
    {
        // An element declaring helper methods is generated once and alone, as packing it would declare its helpers twice
        if (start + 1 == elements.size() || infos.get(start).declaresHelpers()) {
            return start + 1;
        }

        ClassDefinition scratchClass = new ClassDefinition(a(PUBLIC), makeClassName("ArrayConstructorPacking"), type(Object.class));
        CallSiteBinder scratchBinder = new CallSiteBinder();
        CachedInstanceBinder scratchInstanceBinder = new CachedInstanceBinder(scratchClass, scratchBinder);
        // the code generators use the binders and class of the compiler, which must not receive the code generated here
        ExpressionBytecodeCompiler scratchCompiler = parentContext.getExpressionCompiler().withGeneratedClass(scratchClass, scratchBinder, scratchInstanceBinder);
        Parameter blockBuilderParameter = arg("blockBuilder", BlockBuilder.class);
        List<Parameter> parameters = new ArrayList<>(parentContext.getContextArguments());
        parameters.add(blockBuilderParameter);
        MethodDefinition methodDefinition = scratchClass.declareMethod(a(PUBLIC), "pack", type(void.class), parameters);
        Scope scope = methodDefinition.getScope();
        BytecodeBlock block = methodDefinition.getBody();
        scope.declareVariable("wasNull", block, constantFalse());

        ParameterNames names = new ParameterNames(parentContext.getScope());
        Map<Variable, Variable> helperLocals = new HashMap<>();
        int slots = 0;
        Optional<Variable> session = sessionToCapture(parentContext);
        if (session.isPresent()) {
            helperLocals.put(session.get(), scope.declareVariable(session.get().getType(), names.nameOf(session.get())));
            slots += session.get().getType().getSlotSize();
        }

        int next = start;
        BytecodeBlock previousElement = null;
        BytecodeGeneratorContext context = helperContext(parentContext, scratchCompiler, scope, scratchClass, scratchBinder, scratchInstanceBinder, helperLocals);
        while (next < elements.size()) {
            ElementInfo info = infos.get(next);
            if (next > start && info.declaresHelpers()) {
                break;
            }
            // close the helper when an element as large as the previous one is predicted not to fit
            if (previousElement != null && !fitsJitCompilableMethod(new BytecodeBlock().append(block).append(previousElement), scope)) {
                break;
            }
            List<Variable> newLocals = info.locals().stream()
                    .filter(local -> !helperLocals.containsKey(local))
                    .collect(toImmutableList());
            int newSlots = slotSize(newLocals);
            // always emit at least one element
            if (next > start && slots + newSlots > availableSlots(parentContext)) {
                break;
            }
            if (!newLocals.isEmpty()) {
                for (Variable local : newLocals) {
                    helperLocals.put(local, scope.declareVariable(local.getType(), names.nameOf(local)));
                }
                slots += newSlots;
                context = helperContext(parentContext, scratchCompiler, scope, scratchClass, scratchBinder, scratchInstanceBinder, helperLocals);
            }
            BytecodeBlock elementBlock = elementWriter(next, context, blockBuilderParameter);
            if (next > start && !fitsJitCompilableMethod(new BytecodeBlock().append(block).append(elementBlock), scope)) {
                break;
            }
            block.append(elementBlock);
            previousElement = elementBlock;
            next++;
        }
        return next;
    }

    // Names of the parameters of a helper for the locals of the enclosing method. The locals that the elements look up
    // by name (session, SQL routine variables) and the parameters of an enclosing helper keep their names. Temporary
    // variables are renamed, as the helper creates temporary variables of its own, to names that do not exist in the
    // enclosing method, so they cannot collide with the names that are kept.
    private static final class ParameterNames
    {
        private final Scope enclosingScope;
        private int next;

        private ParameterNames(Scope enclosingScope)
        {
            this.enclosingScope = enclosingScope;
        }

        private String nameOf(Variable local)
        {
            if (!isTempVariable(enclosingScope, local)) {
                return local.getName();
            }
            String name;
            do {
                name = "captured" + next++;
            }
            while (findVariable(enclosingScope, name).isPresent());
            return name;
        }
    }

    private record ElementInfo(Set<Variable> locals, boolean declaresHelpers) {}

    private record PartialArrayConstructor(MethodDefinition method, List<Variable> capturedLocals, int nextElement) {}
}
