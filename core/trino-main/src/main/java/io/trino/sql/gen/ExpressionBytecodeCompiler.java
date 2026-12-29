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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.CompilationLimitException;
import io.airlift.classfile.ExpressionPlan;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Statement;
import io.airlift.classfile.Variable;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BlockBuilderStatus;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RowEntryBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrUtils.FieldPath;
import io.trino.sql.ir.IrVisitor;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.type.CharVarcharCoercion;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantNull;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.defaultValue;
import static io.airlift.classfile.BytecodeExpressions.newArray;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.trino.sql.gen.ExpressionCompilerUtils.castIfNeeded;
import static io.trino.sql.gen.ExpressionCompilerUtils.nonNullConstant;
import static io.trino.sql.gen.ExpressionCompilerUtils.syntheticExpression;
import static io.trino.sql.gen.SqlTypeExpression.constantType;
import static io.trino.sql.ir.Cast.Kind.REINTERPRET;
import static io.trino.sql.ir.IrUtils.collectFieldPath;
import static io.trino.sql.ir.IrUtils.extractPredicates;
import static io.trino.sql.ir.IrUtils.stripReinterpret;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.type.UnknownType.UNKNOWN;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.CompilerUtils.toJavaIdentifierString;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.counting;
import static java.util.stream.Collectors.groupingBy;

/**
 * Compiles Trino IR {@link Expression}s into {@code io.airlift.classfile} {@link BytecodeExpression}s.
 *
 * <p>Eager {@link ExpressionPlan} invariant: every {@code SyntheticExpression}
 * returned by this compiler MUST compile all sub-expressions, allocate cached instances via
 * {@link CachedInstanceBinder}, and declare capture-free lambda cache fields eagerly during
 * {@link #compile}, NEVER lazily inside the expansion callback. Constructor generation freezes
 * {@link CachedInstanceBinder} before {@code ClassCompiler} expands synthetic expressions.
 */
public final class ExpressionBytecodeCompiler
{
    // Arbitrary value chosen to balance code size vs performance for direct row-to-block emission
    static final int MEGAMORPHIC_FIELD_COUNT = 64;
    // Cap total IR calls and branch clauses so pathological expressions (e.g. 10,000+ nested
    // calls or CASE/Logical branches) fail fast with QUERY_EXCEEDED_COMPILER_LIMIT instead of
    // spending tens of seconds sharding hundreds of helper methods across auxiliary classes.
    // Row/Array constructors, References, and IN-list constants are not counted, so wide
    // multi-action MERGE projections and wide ROW/ARRAY constructors are unaffected. A simple CASE
    // that MatchGenerator compiles to a lookup of constant results counts as one unit.
    private static final int MAX_EXPRESSION_COMPLEXITY = 16_384;

    private static final int LOGICAL_DEFAULT = 0;
    private static final int LOGICAL_NULL_SEEN = 1;
    private static final int LOGICAL_SHORT_CIRCUIT = 2;

    private final ClassDefinition classDefinition;
    private final CachedInstanceBinder cachedInstanceBinder;
    private final BiFunction<Reference, Variable, BytecodeExpression> referenceCompiler;
    private final FunctionManager functionManager;
    private final Metadata metadata;
    private final TypeOperators typeOperators;
    private final CharVarcharCoercion charVarcharCoercion;
    @Nullable
    private final ClassTemplateCache.Bindings templateBindings;
    // Must not copy with Map.copyOf: preserves the IdentityHashMap from LambdaBytecodeGenerator
    private final Map<Lambda, MethodDefinition> compiledLambdas;
    private final Variable thisVariable;
    private final BytecodeExpression session;
    private final boolean methodHasRawJumps;
    private final Visitor visitor = new Visitor();
    private int nextVariableId;
    private int expressionComplexity;

    public ExpressionBytecodeCompiler(
            ClassDefinition classDefinition,
            CachedInstanceBinder cachedInstanceBinder,
            BiFunction<Reference, Variable, BytecodeExpression> referenceCompiler,
            FunctionManager functionManager,
            Metadata metadata,
            TypeManager typeManager,
            CharVarcharCoercion charVarcharCoercion,
            @Nullable ClassTemplateCache.Bindings templateBindings,
            Map<Lambda, MethodDefinition> compiledLambdas,
            Variable thisVariable,
            BytecodeExpression session)
    {
        this(classDefinition,
                cachedInstanceBinder,
                referenceCompiler,
                functionManager,
                metadata,
                typeManager,
                charVarcharCoercion,
                templateBindings,
                compiledLambdas,
                thisVariable,
                session,
                false);
    }

    /**
     * @param methodHasRawJumps whether the method containing the compiled expressions binds labels or jumps to them
     */
    public ExpressionBytecodeCompiler(
            ClassDefinition classDefinition,
            CachedInstanceBinder cachedInstanceBinder,
            BiFunction<Reference, Variable, BytecodeExpression> referenceCompiler,
            FunctionManager functionManager,
            Metadata metadata,
            TypeManager typeManager,
            CharVarcharCoercion charVarcharCoercion,
            @Nullable ClassTemplateCache.Bindings templateBindings,
            Map<Lambda, MethodDefinition> compiledLambdas,
            Variable thisVariable,
            BytecodeExpression session,
            boolean methodHasRawJumps)
    {
        this.classDefinition = requireNonNull(classDefinition, "classDefinition is null");
        this.cachedInstanceBinder = requireNonNull(cachedInstanceBinder, "cachedInstanceBinder is null");
        this.referenceCompiler = requireNonNull(referenceCompiler, "referenceCompiler is null");
        this.functionManager = requireNonNull(functionManager, "functionManager is null");
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.typeOperators = requireNonNull(typeManager, "typeManager is null").getTypeOperators();
        this.charVarcharCoercion = requireNonNull(charVarcharCoercion, "charVarcharCoercion is null");
        this.templateBindings = templateBindings;
        this.compiledLambdas = requireNonNull(compiledLambdas, "compiledLambdas is null");
        this.thisVariable = requireNonNull(thisVariable, "thisVariable is null");
        this.session = requireNonNull(session, "session is null");
        this.methodHasRawJumps = methodHasRawJumps;
    }

    public BytecodeExpression compile(Expression expression, CodeBlock.Builder block, Variable wasNull)
    {
        return compileInto(expression, block, wasNull, Optional.empty(), ImmutableMap.of(), 0);
    }

    BytecodeExpression compileInto(
            Expression expression,
            CodeBlock.Builder block,
            Variable wasNull,
            Optional<Class<?>> lambdaInterface,
            Map<String, LetBinding> lets,
            int treeNestingDepth)
    {
        return visitor.process(expression, new Context(block, wasNull, lambdaInterface, lets, treeNestingDepth));
    }

    Optional<BytecodeExpression> tryNonNullConstant(Expression expression)
    {
        if (expression instanceof Constant constant && constant.value() != null) {
            return Optional.of(compileNonNullConstant(constant));
        }
        return Optional.empty();
    }

    private BytecodeExpression compileNonNullConstant(Constant constant)
    {
        if (templateBindings != null) {
            return templateBindings.constant(constant);
        }
        return nonNullConstant(constant.value(), constant.type().getJavaType());
    }

    @Nullable
    ClassTemplateCache.Bindings templateBindings()
    {
        return templateBindings;
    }

    boolean methodHasRawJumps()
    {
        return methodHasRawJumps;
    }

    String uniqueName(String prefix)
    {
        return prefix + "_" + nextVariableId++;
    }

    void recordExpressionComplexity(int units)
    {
        expressionComplexity += units;
        if (expressionComplexity > MAX_EXPRESSION_COMPLEXITY) {
            throw new CompilationLimitException("Expression exceeded maximum complexity of " + MAX_EXPRESSION_COMPLEXITY);
        }
    }

    @Nullable
    CallTarget tryCallTarget(Expression expression)
    {
        Expression current = stripReinterpret(expression);
        if (current instanceof Call call) {
            return new CallTarget(call.function(), call.arguments());
        }
        if (current instanceof Cast cast) {
            return new CallTarget(
                    metadata.getCoercion(charVarcharCoercion, cast.expression().type(), cast.type()),
                    ImmutableList.of(cast.expression()));
        }
        return null;
    }

    Optional<InputReferenceExpression> tryInputReference(Expression expression, Variable wasNull, Map<String, LetBinding> lets)
    {
        Expression current = stripReinterpret(expression);
        if (current instanceof Reference reference) {
            if (lets.containsKey(reference.name())) {
                return Optional.empty();
            }
            BytecodeExpression compiled = referenceCompiler.apply(reference, wasNull);
            return compiled instanceof InputReferenceExpression inputReference
                    ? Optional.of(inputReference)
                    : Optional.empty();
        }
        if (current instanceof FieldReference fieldReference) {
            FieldPath fieldPath = collectFieldPath(fieldReference);
            Optional<InputReferenceExpression> root = tryInputReference(fieldPath.base(), wasNull, lets);
            return root.map(input -> input.dereference(fieldReference.type(), fieldPath.fields()));
        }
        return Optional.empty();
    }

    public void compileToBlock(CodeBlock.Builder block, Expression expression, Type type, Variable wasNull, BytecodeExpression blockBuilder)
    {
        if (expression instanceof Row row && row.items().size() <= MEGAMORPHIC_FIELD_COUNT) {
            // A field failure can leave an open entry with uneven field counts. GeneratedPageProjection
            // creates a fresh output builder on every project() call, including dictionary retries.
            List<Type> fieldTypes = ((RowType) type).getFieldTypes();
            Variable entry = block.declare(uniqueName("rowEntry"), blockBuilder.cast(RowBlockBuilder.class).invoke("buildEntry", RowEntryBuilder.class));
            for (int field = 0; field < row.items().size(); field++) {
                CodeBlock.Builder fieldBlock = blockBuilder();
                compileToBlock(
                        fieldBlock,
                        row.items().get(field),
                        fieldTypes.get(field),
                        wasNull,
                        entry.invoke("getFieldBuilder", BlockBuilder.class, constantInt(field)));
                block.append(fieldBlock.build());
            }
            block.append(entry.invoke("build", void.class));
            block.append(wasNull.set(constantFalse()));
            return;
        }

        block.append(wasNull.set(constantFalse()));
        Variable output = block.declare(uniqueName("output"), blockBuilder);
        BytecodeExpression value = compile(expression, block, wasNull);
        Variable evaluated = value instanceof Variable variable ? variable : block.declare(uniqueName("value"), value);
        block.append(IfStatement.builder()
                .condition(wasNull)
                .then(block(output.invoke("appendNull", BlockBuilder.class).pop()))
                .otherwise(block(constantType(type).writeValue(output, evaluated)))
                .build());
    }

    private ExpressionGeneratorContext generatorContext(Context context)
    {
        return new ExpressionGeneratorContext(
                this,
                cachedInstanceBinder,
                functionManager,
                thisVariable,
                session,
                context.block(),
                context.wasNull(),
                classDefinition,
                context.lets(),
                context.treeNestingDepth(),
                null);
    }

    @VisibleForTesting
    final class Visitor
            extends IrVisitor<BytecodeExpression, Context>
    {
        @Override
        public BytecodeExpression process(Expression node)
        {
            throw new UnsupportedOperationException("Process without context should not be called");
        }

        @Override
        protected BytecodeExpression visitExpression(Expression node, Context context)
        {
            throw new UnsupportedOperationException("not yet implemented: expression compiler for " + node.getClass().getName());
        }

        @Override
        protected BytecodeExpression visitCall(Call node, Context context)
        {
            return FunctionInvocationGenerator.generateExpressionCall(
                    generatorContext(context),
                    functionManager,
                    node.function(),
                    node.arguments());
        }

        @Override
        protected BytecodeExpression visitConstant(Constant node, Context context)
        {
            if (node.value() != null) {
                return compileNonNullConstant(node);
            }
            return ExpressionCompilerUtils.constant(null, node.type(), context.wasNull());
        }

        @Override
        protected BytecodeExpression visitReference(Reference node, Context context)
        {
            LetBinding binding = context.lets().get(node.name());
            if (binding != null) {
                context.block().append(context.wasNull().set(binding.wasNull()));
                return binding.value();
            }
            return referenceCompiler.apply(node, context.wasNull());
        }

        @Override
        protected BytecodeExpression visitLambda(Lambda node, Context context)
        {
            MethodDefinition compiledLambda = compiledLambdas.get(node);
            checkState(compiledLambda != null, "lambda expressions map does not contain this lambda definition");
            return LambdaBytecodeGenerator.generateLambda(
                    generatorContext(context),
                    ImmutableList.of(),
                    compiledLambda,
                    context.lambdaInterface().orElseThrow());
        }

        @Override
        protected BytecodeExpression visitBind(Bind node, Context context)
        {
            MethodDefinition compiledLambda = compiledLambdas.get(node.function());
            checkState(compiledLambda != null, "lambda expressions map does not contain this lambda definition");
            return LambdaBytecodeGenerator.generateLambda(
                    generatorContext(context),
                    node.values(),
                    compiledLambda,
                    context.lambdaInterface().orElseThrow());
        }

        @Override
        protected BytecodeExpression visitCast(Cast node, Context context)
        {
            if (node.kind() == REINTERPRET) {
                return process(node.expression(), context);
            }
            return FunctionInvocationGenerator.generateExpressionCall(
                    generatorContext(context),
                    functionManager,
                    metadata.getCoercion(charVarcharCoercion, node.expression().type(), node.type()),
                    ImmutableList.of(node.expression()));
        }

        @Override
        protected BytecodeExpression visitLogical(Logical node, Context context)
        {
            boolean shortCircuitValue = switch (node.operator()) {
                case AND -> false;
                case OR -> true;
            };
            CodeBlock.Builder setup = blockBuilder().description(node.operator().name());
            Variable state = setup.declare(uniqueName("logicalState"), constantInt(LOGICAL_DEFAULT));
            List<Expression> terms = extractPredicates(node);
            recordExpressionComplexity(terms.size());
            for (int index = 0; index < terms.size(); index++) {
                CodeBlock.Builder target = blockBuilder();
                Variable termWasNull = target.declare(uniqueName("logicalWasNull"), constantFalse());
                BytecodeExpression termExpression = process(terms.get(index), context.withBlock(target).withWasNull(termWasNull));
                Variable termValue = termExpression instanceof Variable variable
                        ? variable
                        : target.declare(uniqueName("logicalTerm"), termExpression);
                target.append(IfStatement.builder()
                        .condition(termWasNull)
                        .then(block(state.set(constantInt(LOGICAL_NULL_SEEN))))
                        .otherwise(IfStatement.builder()
                                .condition(shortCircuitValue ? termValue : termValue.not())
                                .then(block(state.set(constantInt(LOGICAL_SHORT_CIRCUIT))))
                                .build())
                        .build());
                if (index == 0) {
                    setup.append(target.build());
                }
                else {
                    setup.append(block(IfStatement.builder()
                            .condition(state.notEqual(constantInt(LOGICAL_SHORT_CIRCUIT)))
                            .then(target.build())
                            .build()));
                }
            }
            setup.append(context.wasNull().set(state.equal(constantInt(LOGICAL_NULL_SEEN))));
            BytecodeExpression resultValue = state.equal(constantInt(LOGICAL_SHORT_CIRCUIT));
            if (!shortCircuitValue) {
                resultValue = resultValue.not();
            }
            Variable result = setup.declare(uniqueName("logicalResult"), resultValue);
            ExpressionPlan plan = new ExpressionPlan(setup.build(), result);
            return syntheticExpression(boolean.class, node.operator().name(), _ -> plan);
        }

        @Override
        protected BytecodeExpression visitIsNull(IsNull node, Context context)
        {
            if (node.value().type().equals(UNKNOWN)) {
                return constantTrue();
            }
            CodeBlock.Builder setup = context.block();
            BytecodeExpression value = process(node.value(), context);
            if (value instanceof InputReferenceExpression inputReference) {
                return inputReference.generateIsNull(setup, ExpressionBytecodeCompiler.this::uniqueName);
            }
            setup.append(value.pop());
            Variable result = setup.declare(uniqueName("isNull"), context.wasNull());
            setup.append(context.wasNull().set(constantFalse()));
            return result;
        }

        @Override
        protected BytecodeExpression visitIn(In node, Context context)
        {
            return InListGenerator.generateIn(
                    node,
                    generatorContext(context),
                    functionManager,
                    metadata,
                    typeOperators,
                    charVarcharCoercion,
                    templateBindings);
        }

        @Override
        protected BytecodeExpression visitCase(Case node, Context context)
        {
            // Flatten nested ELSE (CASE ...) chains iteratively so deep nesting uses O(1) stack
            // depth and BranchPlanner sees a single flat else-if chain.
            List<WhenClause> clauses = new ArrayList<>(node.whenClauses());
            Expression defaultExpression = node.defaultValue();
            while (defaultExpression instanceof Case nested) {
                clauses.addAll(nested.whenClauses());
                defaultExpression = nested.defaultValue();
            }
            recordExpressionComplexity(clauses.size());

            Class<?> resultType = accessibleType(node.type().getJavaType());
            Variable wasNull = context.wasNull();
            CodeBlock.Builder setup = context.block();
            Variable result = setup.declare(resultType, uniqueName("caseResult"));

            CodeBlock.Builder defaultBlock = blockBuilder();
            BytecodeExpression defaultValue = process(defaultExpression, context.withBlock(defaultBlock));
            defaultBlock.append(result.set(castIfNeeded(defaultValue, resultType)));
            Statement next = defaultBlock.build();

            // Emit a flat else-if chain so StructuredDepth stays constant across arbitrary WHEN
            // counts and BranchPlanner splits oversized chains by estimated size without boxing.
            for (int index = clauses.size() - 1; index >= 0; index--) {
                WhenClause clause = clauses.get(index);
                CodeBlock.Builder conditionSetup = blockBuilder();
                BytecodeExpression conditionExpression = process(clause.operand(), context.withBlock(conditionSetup));
                Variable condition = conditionExpression instanceof Variable variable
                        ? variable
                        : conditionSetup.declare(uniqueName("caseCondition"), conditionExpression);
                Variable conditionWasNull = conditionSetup.declare(uniqueName("caseConditionWasNull"), wasNull);
                conditionSetup.append(wasNull.set(constantFalse()));
                ExpressionPlan conditionPlan = new ExpressionPlan(conditionSetup.build(), conditionWasNull.not().and(condition));
                BytecodeExpression clauseCondition = syntheticExpression(boolean.class, "caseCondition", _ -> conditionPlan);

                CodeBlock.Builder thenBlock = blockBuilder();
                BytecodeExpression clauseResult = process(clause.result(), context.withBlock(thenBlock));
                thenBlock.append(result.set(castIfNeeded(clauseResult, resultType)));

                next = IfStatement.builder()
                        .condition(clauseCondition)
                        .then(thenBlock.build())
                        .otherwise(next)
                        .build();
            }
            setup.append(next);
            return result;
        }

        @Override
        protected BytecodeExpression visitCoalesce(Coalesce node, Context context)
        {
            Class<?> resultType = accessibleType(node.type().getJavaType());
            Variable wasNull = context.wasNull();
            List<Expression> operands = node.operands();
            recordExpressionComplexity(operands.size() - 1);

            CodeBlock.Builder setup = context.block();
            Variable result = setup.declare(resultType, uniqueName("coalesceResult"));

            CodeBlock.Builder fallback = blockBuilder();
            BytecodeExpression lastValue = process(operands.getLast(), context.withBlock(fallback));
            fallback.append(result.set(castIfNeeded(lastValue, resultType)));
            Statement next = fallback.build();

            for (int index = operands.size() - 2; index >= 0; index--) {
                CodeBlock.Builder conditionSetup = blockBuilder();
                BytecodeExpression operandValue = process(operands.get(index), context.withBlock(conditionSetup));
                conditionSetup.append(result.set(castIfNeeded(operandValue, resultType)));
                Variable operandWasNull = conditionSetup.declare(uniqueName("coalesceWasNull"), wasNull);
                conditionSetup.append(wasNull.set(constantFalse()));
                ExpressionPlan conditionPlan = new ExpressionPlan(conditionSetup.build(), operandWasNull.not());
                BytecodeExpression notNull = syntheticExpression(boolean.class, "coalesceOperand", _ -> conditionPlan);

                next = IfStatement.builder()
                        .condition(notNull)
                        // conditionSetup already stored the non-null operand into result; empty then stops the chain
                        .then(block())
                        .otherwise(next)
                        .build();
            }
            setup.append(next);
            return result;
        }

        @Override
        protected BytecodeExpression visitMatch(Match node, Context context)
        {
            Optional<BytecodeExpression> lookup = MatchGenerator.tryGenerateMatch(
                    node,
                    generatorContext(context),
                    functionManager,
                    metadata,
                    typeOperators,
                    charVarcharCoercion);
            if (lookup.isPresent()) {
                return lookup.get();
            }

            return process(rewriteMatch(node, context.lets().size()), context);
        }

        /// Rewrites a [Match] into `Let(operand, Case(whenClauses, defaultValue))`: single evaluation
        /// of the operand, proper SQL three-valued logic on null predicates, and collision-free
        /// synthetic naming across nested Match expressions, keyed by the number of enclosing lets.
        @VisibleForTesting
        static Expression rewriteMatch(Match match, int letCount)
        {
            Symbol operand = new Symbol(match.operand().type(), "$$MATCH_OPERAND$$" + letCount);
            Reference operandReference = operand.toSymbolReference();
            List<MatchClause> clauses = match.clauses();
            ImmutableList.Builder<WhenClause> whenClauses = ImmutableList.builderWithExpectedSize(clauses.size());
            for (int index = 0; index < clauses.size(); index++) {
                MatchClause clause = clauses.get(index);
                String bindPrefix = "$$MATCH_BIND$$" + letCount + "_" + index + "_";
                whenClauses.add(new WhenClause(inlineMatchPredicate(clause, operandReference, bindPrefix), clause.result()));
            }
            return new Let(operand, match.operand(), new Case(whenClauses.build(), match.defaultValue()));
        }

        private static Expression inlineMatchPredicate(MatchClause clause, Reference operand, String bindPrefix)
        {
            Lambda lambda = clause.lambda();
            Bind bind = clause.bind();
            List<Symbol> arguments = lambda.arguments();
            // The first captureCount lambda arguments correspond to captured Bind placeholders
            // and the last argument corresponds to the Match operand.
            int captureCount = bind == null ? 0 : bind.values().size();

            Map<String, Expression> substitutions = new HashMap<>();
            substitutions.put(arguments.getLast().name(), operand);
            // A non-deterministic captured value that the body uses more than once is bound to a Let
            // around this clause's predicate, so every use sees the same draw. Every other value is
            // substituted directly: a deterministic or single-use value keeps the fragment's own
            // short-circuit, so it is never evaluated where the fragment would not reach it.
            Map<String, Long> useCounts = SymbolsExtractor.extractAll(lambda.body()).stream()
                    .collect(groupingBy(Symbol::name, counting()));
            List<Integer> boundIndexes = new ArrayList<>();
            for (int index = 0; index < captureCount; index++) {
                Expression value = bind.values().get(index);
                String name = arguments.get(index).name();
                if (isDeterministic(value) || useCounts.getOrDefault(name, 0L) <= 1) {
                    substitutions.put(name, value);
                }
                else {
                    substitutions.put(name, new Reference(value.type(), bindPrefix + index));
                    boundIndexes.add(index);
                }
            }

            Expression predicate = ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<>()
            {
                @Override
                public Expression rewriteReference(Reference node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
                {
                    return substitutions.get(node.name());
                }

                @Override
                public Expression rewriteLambda(Lambda node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
                {
                    // Stop recursion when a nested lambda shadows any substituted symbol; return null to keep recursing
                    if (node.arguments().stream().anyMatch(argument -> substitutions.containsKey(argument.name()))) {
                        return node;
                    }
                    return null;
                }
            }, lambda.body());
            for (int index : boundIndexes.reversed()) {
                Expression value = bind.values().get(index);
                predicate = new Let(new Symbol(value.type(), bindPrefix + index), value, predicate);
            }
            return predicate;
        }

        @Override
        protected BytecodeExpression visitFieldReference(FieldReference node, Context context)
        {
            FieldPath fieldPath = collectFieldPath(node);
            List<Integer> fields = fieldPath.fields();

            BytecodeExpression rootExpression = process(fieldPath.base(), context);
            if (rootExpression instanceof InputReferenceExpression inputReference) {
                return inputReference.dereference(node.type(), fields);
            }

            Class<?> resultType = accessibleType(node.type().getJavaType());
            Variable wasNull = context.wasNull();
            CodeBlock.Builder setup = context.block();
            Variable row = setup.declare(uniqueName("row"), rootExpression.cast(SqlRow.class));
            Variable result = setup.declare(resultType, uniqueName("fieldValue"));
            InputReferenceExpression fieldReference = new InputReferenceExpression(
                    typeOperators,
                    node.type(),
                    row.invoke("getRawFieldBlock", Block.class, constantInt(fields.getFirst())),
                    row.invoke("getRawIndex", int.class),
                    fields.subList(1, fields.size()),
                    wasNull);
            setup.append(IfStatement.builder()
                    .condition(wasNull)
                    .then(block(wasNull.set(constantTrue()), result.set(defaultValue(resultType))))
                    .otherwise(block(result.set(fieldReference)))
                    .build());
            return result;
        }

        @Override
        protected BytecodeExpression visitArray(Array node, Context context)
        {
            Type elementType = node.elementType();
            CodeBlock.Builder setup = blockBuilder().description("ARRAY constructor");
            Variable builder = setup.declare(uniqueName("arrayBuilder"), constantType(elementType).expression().invoke(
                    "createBlockBuilder",
                    BlockBuilder.class,
                    constantNull(BlockBuilderStatus.class),
                    constantInt(node.elements().size())));
            for (Expression element : node.elements()) {
                CodeBlock.Builder elementBlock = blockBuilder();
                Variable elementWasNull = elementBlock.declare(uniqueName("elementWasNull"), constantFalse());
                BytecodeExpression valueExpression = process(element, context.withBlock(elementBlock).withWasNull(elementWasNull));
                Variable value = valueExpression instanceof Variable variable
                        ? variable
                        : elementBlock.declare(uniqueName("arrayElement"), valueExpression);
                elementBlock.append(IfStatement.builder()
                        .condition(elementWasNull)
                        .then(block(builder.invoke("appendNull", BlockBuilder.class).pop()))
                        .otherwise(block(constantType(elementType).writeValue(builder, value)))
                        .build());
                setup.append(elementBlock.build());
            }
            Variable result = setup.declare(uniqueName("arrayResult"), builder.invoke("build", Block.class));
            setup.append(context.wasNull().set(constantFalse()));
            ExpressionPlan plan = new ExpressionPlan(setup.build(), result);
            return syntheticExpression(Block.class, "ARRAY", _ -> plan);
        }

        @Override
        protected BytecodeExpression visitRow(Row node, Context context)
        {
            RowType rowType = (RowType) node.type();
            CodeBlock.Builder setup = blockBuilder().description("ROW constructor");
            Variable fieldBlocks = setup.declare(uniqueName("fieldBlocks"), newArray(Block[].class, node.items().size()));
            List<Type> fieldTypes = rowType.getFieldTypes();
            for (int index = 0; index < node.items().size(); index++) {
                Type fieldType = fieldTypes.get(index);
                CodeBlock.Builder fieldBlock = blockBuilder();
                Variable builder = fieldBlock.declare(uniqueName("fieldBuilder"), constantType(fieldType).expression().invoke(
                        "createBlockBuilder",
                        BlockBuilder.class,
                        constantNull(BlockBuilderStatus.class),
                        constantInt(1)));
                Variable fieldWasNull = fieldBlock.declare(uniqueName("fieldWasNull"), constantFalse());
                BytecodeExpression valueExpression = process(node.items().get(index), context.withBlock(fieldBlock).withWasNull(fieldWasNull));
                Variable value = valueExpression instanceof Variable variable
                        ? variable
                        : fieldBlock.declare(uniqueName("rowField"), valueExpression);
                fieldBlock.append(IfStatement.builder()
                        .condition(fieldWasNull)
                        .then(block(builder.invoke("appendNull", BlockBuilder.class).pop()))
                        .otherwise(block(constantType(fieldType).writeValue(builder, value)))
                        .build());
                fieldBlock.append(fieldBlocks.setElement(index, builder.invoke("build", Block.class)));
                setup.append(fieldBlock.build());
            }
            Variable result = setup.declare(uniqueName("rowResult"), newInstance(SqlRow.class, constantInt(0), fieldBlocks));
            setup.append(context.wasNull().set(constantFalse()));
            ExpressionPlan plan = new ExpressionPlan(setup.build(), result);
            return syntheticExpression(SqlRow.class, "ROW", _ -> plan);
        }

        @Override
        protected BytecodeExpression visitLet(Let node, Context context)
        {
            Class<?> valueType = accessibleType(node.name().type().getJavaType());
            Variable wasNull = context.wasNull();
            String sanitizedName = toJavaIdentifierString(node.name().name());
            CodeBlock.Builder setup = context.block();
            Variable value = setup.declare(valueType, uniqueName("let_" + sanitizedName));
            BytecodeExpression valueExpression = process(node.value(), context);
            setup.append(value.set(castIfNeeded(valueExpression, valueType)));
            Variable valueWasNull = setup.declare(uniqueName("letWasNull_" + sanitizedName), wasNull);
            setup.append(wasNull.set(constantFalse()));
            Map<String, LetBinding> lets = ImmutableMap.<String, LetBinding>builder()
                    .putAll(context.lets())
                    .put(node.name().name(), new LetBinding(value, valueWasNull))
                    .buildKeepingLast();
            return process(node.body(), context.withLets(lets));
        }
    }

    record CallTarget(ResolvedFunction function, List<Expression> arguments) {}

    record LetBinding(Variable value, Variable wasNull)
    {
        LetBinding
        {
            requireNonNull(value, "value is null");
            requireNonNull(wasNull, "wasNull is null");
        }
    }

    private record Context(
            CodeBlock.Builder block,
            Variable wasNull,
            Optional<Class<?>> lambdaInterface,
            Map<String, LetBinding> lets,
            int treeNestingDepth)
    {
        private Context
        {
            requireNonNull(block, "block is null");
            requireNonNull(wasNull, "wasNull is null");
            requireNonNull(lambdaInterface, "lambdaInterface is null");
            lets = ImmutableMap.copyOf(requireNonNull(lets, "lets is null"));
        }

        private Context withBlock(CodeBlock.Builder newBlock)
        {
            return new Context(newBlock, wasNull, lambdaInterface, lets, treeNestingDepth);
        }

        private Context withWasNull(Variable newWasNull)
        {
            return new Context(block, newWasNull, lambdaInterface, lets, treeNestingDepth);
        }

        private Context withLets(Map<String, LetBinding> newLets)
        {
            return new Context(block, wasNull, lambdaInterface, newLets, treeNestingDepth);
        }
    }
}
