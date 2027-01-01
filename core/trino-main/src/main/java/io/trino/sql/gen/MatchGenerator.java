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
import com.google.common.primitives.Primitives;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.Statement;
import io.airlift.classfile.Variable;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperatorDeclaration;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.type.CharVarcharCoercion;
import it.unimi.dsi.fastutil.doubles.Double2IntOpenCustomHashMap;
import it.unimi.dsi.fastutil.longs.Long2IntMap;
import it.unimi.dsi.fastutil.longs.Long2IntOpenCustomHashMap;
import it.unimi.dsi.fastutil.longs.Long2IntOpenHashMap;
import it.unimi.dsi.fastutil.objects.Object2IntOpenCustomHashMap;
import it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.newArray;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static io.trino.sql.gen.ExpressionCompilerUtils.boxIfNecessary;
import static io.trino.sql.gen.ExpressionCompilerUtils.castIfNeeded;
import static io.trino.sql.gen.ExpressionCompilerUtils.unboxIfNecessary;
import static io.trino.sql.ir.IrExpressions.canNonNullValuesCompareNull;
import static io.trino.sql.ir.IrUtils.stripReinterpret;
import static io.trino.type.UnknownType.UNKNOWN;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.FastutilSetHelper.doubleHashStrategy;
import static io.trino.util.FastutilSetHelper.longHashStrategy;
import static io.trino.util.FastutilSetHelper.objectHashStrategy;
import static java.lang.Math.clamp;
import static java.util.Objects.requireNonNull;

/**
 * Compiles a {@link Match} whose clauses all compare the operand with a constant. The operand is
 * looked up once to find the index of the first matching clause, instead of being compared with
 * each constant in turn.
 */
public final class MatchGenerator
{
    // Same tipping point as the hash set lookup in InListGenerator. Smaller matches are compiled as
    // comparisons, which also lets queries that differ only in constants share a generated class.
    private static final int MIN_CLAUSES_FOR_LOOKUP = 8;

    // Computed results are selected by nested if statements, and airlift.classfile allows 512 levels
    // of nesting. 36 levels fit a 1,000-clause match (20) with a 128-clause match nested in it (16),
    // and leave most of the limit to the other expressions. Deeper matches are compiled as comparisons.
    private static final int MAX_TREE_NESTING_DEPTH = 36;

    private static final int NO_MATCH = -1;

    // Same as in FastutilSetHelper: the tables are small and only read
    private static final float LOAD_FACTOR = 0.25f;

    // An array indexed by key is used when it has at most 4 entries per key, or is small anyway
    private static final int MAX_DENSE_ENTRIES_PER_KEY = 4;
    private static final int MIN_DENSE_ENTRIES_LIMIT = 64;
    private static final int MAX_DENSE_ENTRIES_LIMIT = 65_536;

    private MatchGenerator() {}

    /**
     * Returns empty when the match must be compiled as a sequence of comparisons.
     */
    static Optional<BytecodeExpression> tryGenerateMatch(
            Match node,
            ExpressionGeneratorContext context,
            FunctionManager functionManager,
            Metadata metadata,
            TypeOperators typeOperators,
            CharVarcharCoercion charVarcharCoercion)
    {
        MatchPlan plan = planMatch(node, functionManager, metadata, typeOperators, charVarcharCoercion);
        if (plan == null) {
            return Optional.empty();
        }
        boolean constantResults = plan.results().stream().allMatch(result -> stripReinterpret(result) instanceof Constant);
        if (!constantResults && context.treeNestingDepth() + treeNestingDepth(plan.results().size()) > MAX_TREE_NESTING_DEPTH) {
            return Optional.empty();
        }

        // The lookup table contains the constants, so the class cannot be reused with other constants
        ClassTemplateCache.Bindings templateBindings = context.templateBindings();
        if (templateBindings != null) {
            templateBindings.markValueDependent();
        }

        CodeBlock.Builder setup = context.block();
        Variable wasNull = context.wasNull();
        if (plan.results().isEmpty()) {
            // No key can match, but the operand may still fail
            setup.append(context.generate(node.operand()).pop());
            setup.append(wasNull.set(constantFalse()));
            return Optional.of(context.generate(node.defaultValue()));
        }

        // Constant results compile to an array read, no matter how many there are
        context.recordExpressionComplexity(constantResults ? 1 : plan.results().size());

        Variable operand = setup.declare(
                context.uniqueName("matchOperand"),
                castIfNeeded(context.generate(node.operand()), accessibleType(node.operand().type().getJavaType())));
        Variable matchIndex = setup.declare(context.uniqueName("matchIndex"), constantInt(NO_MATCH));
        setup.append(IfStatement.builder()
                .condition(wasNull.not())
                .then(block(matchIndex.set(plan.lookup().generateFind(operand))))
                .build());
        setup.append(wasNull.set(constantFalse()));

        Variable result = setup.declare(accessibleType(node.type().getJavaType()), context.uniqueName("matchResult"));
        Statement matchedBlock;
        if (constantResults) {
            matchedBlock = generateConstantResult(plan.results(), matchIndex, result, wasNull);
        }
        else {
            matchedBlock = generateComputedResult(plan.results(), matchIndex, result, context.withAddedTreeNestingDepth(treeNestingDepth(plan.results().size())));
        }
        setup.append(IfStatement.builder()
                .condition(matchIndex.notEqual(constantInt(NO_MATCH)))
                .then(matchedBlock)
                // The ELSE branch is nested in this if statement, like a tree with a single result
                .otherwise(generateBranch(node.defaultValue(), result, context.withAddedTreeNestingDepth(treeNestingDepth(1))))
                .build());
        return Optional.of(result);
    }

    @Nullable
    private static MatchPlan planMatch(
            Match node,
            FunctionManager functionManager,
            Metadata metadata,
            TypeOperators typeOperators,
            CharVarcharCoercion charVarcharCoercion)
    {
        Type operandType = node.operand().type();
        if (node.clauses().size() < MIN_CLAUSES_FOR_LOOKUP
                || operandType.equals(UNKNOWN)
                || node.type().equals(UNKNOWN)
                || operandType.getJavaType() == boolean.class
                || !operandType.isComparable()
                || canNonNullValuesCompareNull(operandType)) {
            return null;
        }

        // The hash strategies require a comparison of non-null values to be true or false
        TypeOperatorDeclaration operatorDeclaration = operandType.getTypeOperatorDeclaration(typeOperators);
        if (!operatorDeclaration.getIndeterminateOperators().isEmpty()
                || operatorDeclaration.getEqualOperators().stream()
                .anyMatch(operator -> operator.getCallingConvention().getReturnConvention().isNullable())) {
            return null;
        }

        ResolvedFunction equals = metadata.resolveOperator(charVarcharCoercion, EQUAL, ImmutableList.of(operandType, operandType));
        List<Constant> keys = new ArrayList<>(node.clauses().size());
        for (MatchClause clause : node.clauses()) {
            Constant key = extractKey(clause, equals);
            if (key == null) {
                return null;
            }
            keys.add(key);
        }

        KeyLookup lookup = createKeyLookup(operandType, equals, functionManager, metadata, charVarcharCoercion);
        ImmutableList.Builder<Expression> results = ImmutableList.builder();
        int resultCount = 0;
        for (int i = 0; i < keys.size(); i++) {
            Object key = keys.get(i).value();
            // NULL and NaN are not equal to anything, and only the first of equal keys can match
            if (key != null && !isFloatingPointNaN(operandType, key) && lookup.putIfAbsent(key, resultCount)) {
                results.add(node.clauses().get(i).result());
                resultCount++;
            }
        }
        return new MatchPlan(lookup, results.build());
    }

    @Nullable
    private static Constant extractKey(MatchClause clause, ResolvedFunction equals)
    {
        if (clause.bind() != null || !(clause.lambda().body() instanceof Call call) || !call.function().equals(equals)) {
            return null;
        }
        String operandName = clause.lambda().arguments().getFirst().name();
        Expression left = call.arguments().getFirst();
        Expression right = call.arguments().getLast();
        if (left instanceof Reference reference && reference.name().equals(operandName) && stripReinterpret(right) instanceof Constant constant) {
            return constant;
        }
        if (right instanceof Reference reference && reference.name().equals(operandName) && stripReinterpret(left) instanceof Constant constant) {
            return constant;
        }
        return null;
    }

    private static KeyLookup createKeyLookup(
            Type type,
            ResolvedFunction equals,
            FunctionManager functionManager,
            Metadata metadata,
            CharVarcharCoercion charVarcharCoercion)
    {
        if (isDirectLongComparisonValidType(type)) {
            return new DirectLongLookup();
        }
        if (type instanceof VarcharType || type instanceof VarbinaryType) {
            return new SliceLookup();
        }

        ResolvedFunction hashCode = metadata.resolveOperator(charVarcharCoercion, HASH_CODE, ImmutableList.of(type));
        MethodHandle hashCodeHandle = functionManager.getScalarFunctionImplementation(hashCode, simpleConvention(FAIL_ON_NULL, NEVER_NULL)).getMethodHandle();
        MethodHandle equalsHandle = functionManager.getScalarFunctionImplementation(equals, simpleConvention(NULLABLE_RETURN, NEVER_NULL, NEVER_NULL)).getMethodHandle();
        if (type.getJavaType() == long.class) {
            return new LongLookup(hashCodeHandle, equalsHandle, type);
        }
        if (type.getJavaType() == double.class) {
            return new DoubleLookup(hashCodeHandle, equalsHandle, type);
        }
        return new ObjectLookup(hashCodeHandle, equalsHandle, type);
    }

    private static Statement generateConstantResult(List<Expression> results, Variable matchIndex, Variable result, Variable wasNull)
    {
        Class<?> resultType = accessibleType(results.getFirst().type().getJavaType());
        Object values = Array.newInstance(resultType, results.size());
        boolean[] nulls = new boolean[results.size()];
        boolean hasNull = false;
        for (int i = 0; i < results.size(); i++) {
            Object value = ((Constant) stripReinterpret(results.get(i))).value();
            if (value == null) {
                nulls[i] = true;
                hasNull = true;
            }
            else {
                Array.set(values, i, value);
            }
        }

        CodeBlock.Builder block = blockBuilder();
        block.append(result.set(boundConstant(values, values.getClass()).getElement(matchIndex)));
        if (hasNull) {
            block.append(wasNull.set(boundConstant(nulls, boolean[].class).getElement(matchIndex)));
        }
        return block.build();
    }

    private static Statement generateComputedResult(List<Expression> results, Variable matchIndex, Variable result, ExpressionGeneratorContext context)
    {
        if (!context.methodHasRawJumps()) {
            return generateTree(0, results.size(), matchIndex, index -> generateBranch(results.get(index), result, context));
        }

        // In a method with raw jumps, airlift.classfile moves a branch to a helper method only if the
        // branch does not assign variables declared outside of it. Pass the result in an array instead,
        // so that large branches do not exceed the method size limit.
        Class<?> boxedType = accessibleType(Primitives.wrap(accessibleType(results.getFirst().type().getJavaType())));
        CodeBlock.Builder block = blockBuilder();
        Variable resultHolder = block.declare(context.uniqueName("matchResultHolder"), newArray(Object[].class, 1));
        block.append(generateTree(0, results.size(), matchIndex, index -> generateHeldBranch(results.get(index), boxedType, resultHolder, context)));
        block.append(result.set(unboxIfNecessary(castIfNeeded(resultHolder.getElement(0), boxedType), boxedType, context.wasNull())));
        return block.build();
    }

    private static Statement generateTree(int start, int end, Variable matchIndex, Function<Integer, Statement> branch)
    {
        if (end - start == 1) {
            return branch.apply(start);
        }
        int middle = start + ((end - start) / 2);
        return IfStatement.builder()
                .condition(matchIndex.lessThan(constantInt(middle)))
                .then(generateTree(start, middle, matchIndex, branch))
                .otherwise(generateTree(middle, end, matchIndex, branch))
                .build();
    }

    /**
     * Number of nesting levels around each result, including the check that a key matched. An if
     * statement adds two levels, for itself and for its block.
     */
    private static int treeNestingDepth(int resultCount)
    {
        int floorLog2 = Integer.SIZE - 1 - Integer.numberOfLeadingZeros(resultCount);
        return 2 * floorLog2 + 2;
    }

    private static Statement generateBranch(Expression expression, Variable result, ExpressionGeneratorContext context)
    {
        CodeBlock.Builder block = blockBuilder();
        block.append(result.set(castIfNeeded(context.withBlock(block).generate(expression), result.type())));
        return block.build();
    }

    private static Statement generateHeldBranch(Expression expression, Class<?> boxedType, Variable resultHolder, ExpressionGeneratorContext context)
    {
        CodeBlock.Builder block = blockBuilder();
        Variable branchWasNull = block.declare(context.uniqueName("matchBranchWasNull"), constantFalse());
        BytecodeExpression value = boxIfNecessary(context.compileWithWasNull(expression, block, branchWasNull), boxedType, branchWasNull);
        // Evaluate the value first, because that assigns branchWasNull
        Variable boxedValue = value instanceof Variable variable ? variable : block.declare(context.uniqueName("matchBranchValue"), value);
        // airlift.classfile can split a nested tree only if it is followed by a single call with variables as arguments
        block.append(invokeStatic(
                MatchGenerator.class,
                "storeResult",
                methodType(void.class, Object[].class, boolean.class, Object.class),
                resultHolder,
                branchWasNull,
                boxedValue));
        return block.build();
    }

    @UsedByGeneratedCode
    public static void storeResult(Object[] resultHolder, boolean wasNull, @Nullable Object value)
    {
        resultHolder[0] = wasNull ? null : value;
    }

    /**
     * @param lookup maps each key to the index of its result
     * @param results results of the clauses that can match
     */
    private record MatchPlan(KeyLookup lookup, List<Expression> results) {}

    private interface KeyLookup
    {
        /**
         * Returns false if there is already an equal key.
         */
        boolean putIfAbsent(Object key, int index);

        /**
         * Generates an expression returning the index for a non-null operand, or {@link #NO_MATCH}.
         */
        BytecodeExpression generateFind(Variable operand);
    }

    private static final class DirectLongLookup
            implements KeyLookup
    {
        private final Long2IntOpenHashMap indexes = new Long2IntOpenHashMap(0, LOAD_FACTOR);

        public DirectLongLookup()
        {
            indexes.defaultReturnValue(NO_MATCH);
        }

        @Override
        public boolean putIfAbsent(Object key, int index)
        {
            return indexes.putIfAbsent((long) key, index) == NO_MATCH;
        }

        @Override
        public BytecodeExpression generateFind(Variable operand)
        {
            long min = indexes.keySet().longStream().min().orElseThrow();
            long max = indexes.keySet().longStream().max().orElseThrow();
            long entriesLimit = clamp((long) indexes.size() * MAX_DENSE_ENTRIES_PER_KEY, MIN_DENSE_ENTRIES_LIMIT, MAX_DENSE_ENTRIES_LIMIT);
            // max - min may overflow, but is correct as an unsigned number
            if (Long.compareUnsigned(max - min, entriesLimit) < 0) {
                return boundConstant(new DenseLongTable(indexes, min, max), DenseLongTable.class).invoke("get", int.class, operand);
            }
            return boundConstant(indexes, Long2IntOpenHashMap.class).invoke("get", int.class, operand);
        }
    }

    private static final class SliceLookup
            implements KeyLookup
    {
        private final Object2IntOpenHashMap<Object> indexes = new Object2IntOpenHashMap<>(0, LOAD_FACTOR);

        public SliceLookup()
        {
            indexes.defaultReturnValue(NO_MATCH);
        }

        @Override
        public boolean putIfAbsent(Object key, int index)
        {
            return indexes.putIfAbsent(key, index) == NO_MATCH;
        }

        @Override
        public BytecodeExpression generateFind(Variable operand)
        {
            return boundConstant(indexes, Object2IntOpenHashMap.class).invoke("getInt", methodType(int.class, Object.class), operand);
        }
    }

    private static final class LongLookup
            implements KeyLookup
    {
        private final Long2IntOpenCustomHashMap indexes;

        public LongLookup(MethodHandle hashCodeHandle, MethodHandle equalsHandle, Type type)
        {
            indexes = new Long2IntOpenCustomHashMap(0, LOAD_FACTOR, longHashStrategy(hashCodeHandle, equalsHandle, type));
            indexes.defaultReturnValue(NO_MATCH);
        }

        @Override
        public boolean putIfAbsent(Object key, int index)
        {
            return indexes.putIfAbsent((long) key, index) == NO_MATCH;
        }

        @Override
        public BytecodeExpression generateFind(Variable operand)
        {
            return boundConstant(indexes, Long2IntOpenCustomHashMap.class).invoke("get", int.class, operand);
        }
    }

    private static final class DoubleLookup
            implements KeyLookup
    {
        private final Double2IntOpenCustomHashMap indexes;

        public DoubleLookup(MethodHandle hashCodeHandle, MethodHandle equalsHandle, Type type)
        {
            indexes = new Double2IntOpenCustomHashMap(0, LOAD_FACTOR, doubleHashStrategy(hashCodeHandle, equalsHandle, type));
            indexes.defaultReturnValue(NO_MATCH);
        }

        @Override
        public boolean putIfAbsent(Object key, int index)
        {
            return indexes.putIfAbsent((double) key, index) == NO_MATCH;
        }

        @Override
        public BytecodeExpression generateFind(Variable operand)
        {
            return boundConstant(indexes, Double2IntOpenCustomHashMap.class).invoke("get", int.class, operand);
        }
    }

    private static final class ObjectLookup
            implements KeyLookup
    {
        private final Object2IntOpenCustomHashMap<Object> indexes;

        public ObjectLookup(MethodHandle hashCodeHandle, MethodHandle equalsHandle, Type type)
        {
            indexes = new Object2IntOpenCustomHashMap<>(0, LOAD_FACTOR, objectHashStrategy(hashCodeHandle, equalsHandle, type));
            indexes.defaultReturnValue(NO_MATCH);
        }

        @Override
        public boolean putIfAbsent(Object key, int index)
        {
            return indexes.putIfAbsent(key, index) == NO_MATCH;
        }

        @Override
        public BytecodeExpression generateFind(Variable operand)
        {
            return boundConstant(indexes, Object2IntOpenCustomHashMap.class).invoke("getInt", methodType(int.class, Object.class), operand);
        }
    }

    // Public for generated code
    public static final class DenseLongTable
    {
        private final long min;
        private final int[] indexes;

        private DenseLongTable(Long2IntMap indexesByKey, long min, long max)
        {
            requireNonNull(indexesByKey, "indexesByKey is null");
            this.min = min;
            this.indexes = new int[(int) (max - min + 1)];
            Arrays.fill(indexes, NO_MATCH);
            indexesByKey.forEach((key, index) -> indexes[(int) (key - min)] = index);
        }

        @UsedByGeneratedCode
        public int get(long value)
        {
            long position = value - min;
            if (Long.compareUnsigned(position, indexes.length) >= 0) {
                return NO_MATCH;
            }
            return indexes[(int) position];
        }
    }
}
