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
import io.trino.sql.routine.SqlRoutineCompiler;
import io.trino.sql.routine.SqlRoutinePlanner;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.BytecodeUtils.fitsMethodSizeLimit;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantFalse;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantNull;
import static io.trino.sql.gen.BytecodeUtils.fitsJitCompilableMethod;
import static io.trino.sql.gen.SqlTypeBytecodeExpression.constantType;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;

public class ArrayConstructorCodeGenerator
        implements BytecodeGenerator
{
    // Larger arrays are built by helper methods to stay under the JVM method size limit
    static final int LARGE_ARRAY_ELEMENT_COUNT = 64;

    // JVM limit
    private static final int MAX_PARAMETER_SLOTS = 255;

    private static final AtomicLong NEXT_HELPER_ID = new AtomicLong();
    private static final AtomicLong NEXT_CAPTURE_ID = new AtomicLong();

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

        if (elements.size() > LARGE_ARRAY_ELEMENT_COUNT && canSplit(context)) {
            int next = 0;
            while (next < elements.size()) {
                PartialArrayConstructor partial = generatePartialArrayConstructor(next, context);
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
            appendElements(block, 0, elements.size(), context, blockBuilder);
        }

        block.append(blockBuilder.invoke("build", Block.class));
        scope.releaseTempVariableForReuse(blockBuilder);
        block.append(context.wasNull().set(constantFalse()));

        return block;
    }

    private void appendElements(BytecodeBlock block, int start, int end, BytecodeGeneratorContext context, BytecodeExpression blockBuilder)
    {
        for (int i = start; i < end; i++) {
            block.append(elementWriter(i, context, blockBuilder));
        }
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

    // Helpers cannot see the locals of the enclosing method, so Let bindings and SQL routine variables used by the
    // element are passed to them. Other locals may be unassigned (filter result) or are reloaded (input blocks).
    private Set<Variable> localsUsedBy(Expression element, BytecodeGeneratorContext context)
    {
        Scope scope = context.getScope();
        Set<Variable> locals = new LinkedHashSet<>();
        IrUtils.preOrder(element)
                .filter(Reference.class::isInstance)
                .map(node -> ((Reference) node).name())
                .forEach(name -> {
                    LetBinding binding = context.lets().get(name);
                    if (binding != null) {
                        locals.add(binding.value());
                        locals.add(binding.wasNull());
                    }
                    else {
                        SqlRoutinePlanner.variableField(name)
                                .ifPresent(field -> findVariable(scope, SqlRoutineCompiler.variableName(field)).ifPresent(locals::add));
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
    private boolean canSplit(BytecodeGeneratorContext context)
    {
        int sessionSlots = slotSize(sessionToCapture(context).stream().toList());
        for (Expression element : elements) {
            // temporary variables of the enclosing method (e.g. CASE operand) cannot be passed
            boolean usesTemporaryVariable = IrUtils.preOrder(element)
                    .anyMatch(node -> node instanceof Reference reference && reference.name().startsWith(ExpressionBytecodeCompiler.TEMP_PREFIX));
            if (usesTemporaryVariable || sessionSlots + slotSize(localsUsedBy(element, context)) > availableSlots(context)) {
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

    private PartialArrayConstructor generatePartialArrayConstructor(int start, BytecodeGeneratorContext parentContext)
    {
        Scope parentScope = parentContext.getScope();

        // Limit the elements to the ones whose passed locals fit in the parameter slots
        Set<Variable> captured = new LinkedHashSet<>();
        sessionToCapture(parentContext).ifPresent(captured::add);
        int limit = start;
        while (limit < elements.size()) {
            Set<Variable> candidateCaptured = new LinkedHashSet<>(captured);
            candidateCaptured.addAll(localsUsedBy(elements.get(limit), parentContext));
            if (limit > start && slotSize(candidateCaptured) > availableSlots(parentContext)) {
                break;
            }
            captured = candidateCaptured;
            limit++;
        }

        List<Variable> capturedLocals = ImmutableList.copyOf(captured);
        // unique, as nested helpers inherit parameters
        List<String> capturedNames = capturedLocals.stream()
                .map(local -> isTempVariable(parentScope, local) ? "captured" + NEXT_CAPTURE_ID.getAndIncrement() : local.getName())
                .collect(toImmutableList());

        ClassDefinition classDefinition = parentContext.getClassDefinition();

        Parameter blockBuilderParameter = arg("blockBuilder", BlockBuilder.class);
        List<Parameter> parameters = new ArrayList<>(parentContext.getContextArguments());
        for (int i = 0; i < capturedLocals.size(); i++) {
            parameters.add(arg(capturedNames.get(i), capturedLocals.get(i).getType()));
        }
        parameters.add(blockBuilderParameter);

        MethodDefinition methodDefinition = classDefinition.declareMethod(
                a(PUBLIC),
                "partialArrayConstructor" + NEXT_HELPER_ID.getAndIncrement(),
                type(void.class),
                parameters);

        Scope scope = methodDefinition.getScope();
        BytecodeBlock block = methodDefinition.getBody();
        scope.declareVariable("wasNull", block, constantFalse());

        // Let bindings are rebound to the passed values
        Map<Variable, Variable> helperLocals = new HashMap<>();
        for (int i = 0; i < capturedLocals.size(); i++) {
            helperLocals.put(capturedLocals.get(i), scope.getVariable(capturedNames.get(i)));
        }
        Map<String, LetBinding> lets = new HashMap<>();
        parentContext.lets().forEach((name, binding) -> {
            if (helperLocals.containsKey(binding.value())) {
                lets.put(name, new LetBinding(helperLocals.get(binding.value()), helperLocals.get(binding.wasNull())));
            }
        });

        BytecodeGeneratorContext context = new BytecodeGeneratorContext(
                parentContext.getExpressionCompiler(),
                scope,
                parentContext.getCallSiteBinder(),
                parentContext.getCachedInstanceBinder(),
                parentContext.getFunctionManager(),
                parentContext.getMetadata(),
                classDefinition,
                parentContext.getContextArguments(),
                lets);

        // Pack by estimated bytecode size. An element that does not fit is regenerated in the next helper, which would
        // leave its nested helpers unused, so elements declaring helpers start a new helper. Otherwise close the
        // helper when an element as large as the previous one is predicted not to fit.
        int end = start;
        BytecodeBlock previousElement = null;
        while (end < limit) {
            if (end > start && declaresHelperMethods(elements.get(end))) {
                break;
            }
            if (previousElement != null && !fitsJitCompilableMethod(new BytecodeBlock().append(block).append(previousElement), scope)) {
                break;
            }
            BytecodeBlock elementBlock = elementWriter(end, context, blockBuilderParameter);
            // always emit at least one element
            if (end > start && !fitsMethodSizeLimit(new BytecodeBlock().append(block).append(elementBlock), scope)) {
                break;
            }
            block.append(elementBlock);
            previousElement = elementBlock;
            end++;
        }

        block.ret();
        return new PartialArrayConstructor(methodDefinition, capturedLocals, end);
    }

    private record PartialArrayConstructor(MethodDefinition method, List<Variable> capturedLocals, int nextElement) {}
}
