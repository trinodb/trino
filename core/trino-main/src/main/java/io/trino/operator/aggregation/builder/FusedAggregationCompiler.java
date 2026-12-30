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
package io.trino.operator.aggregation.builder;

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.CompiledUnit;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Statement;
import io.airlift.classfile.Variable;
import io.airlift.log.Logger;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableLoadingCache;
import io.trino.operator.FixedSizeRecords;
import io.trino.operator.aggregation.state.FlatAggregationStateLayout.StatePlacement;
import io.trino.operator.aggregation.state.FlatStateFactory.PendingAdd;
import io.trino.operator.aggregation.state.FlatStateFactory.ViewClass;
import io.trino.spi.block.Block;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.GroupedAccumulatorState;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.UnaryOperator;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.inlineIf;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.operator.aggregation.builder.FusedBatchPlanner.MAX_BATCH_MEMBERS;
import static io.trino.operator.aggregation.builder.FusedBatchPlanner.planBatches;
import static io.trino.util.CompilerUtils.compileHiddenClassUnit;
import static io.trino.util.CompilerUtils.defineHiddenClassUnit;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.invoke.MethodType.methodType;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.HOURS;

/**
 * Generates loops that add raw input to one or more aggregations whose states are in flat rows.
 * Several aggregations of a batch update a group's row together, finding it once, instead of each
 * aggregation making its own pass over the page. For each position, a loop finds the group's row
 * once, and for each member creates a view of the row at the member's state placements (see
 * {@code FlatStateCompiler}) and calls the member's own input function with it. With the input
 * function inlined, the JIT removes the views, leaving loads and stores at constant offsets from
 * the row.
 * <p>
 * The members are split into batches ({@link FusedBatchPlanner}). The loops of a batch come in pairs,
 * one over every position in a range and one over the positions any member selects, each added
 * to the members whose bit is set in the position's selection byte. The loops are public static
 * methods of one generated class, called through method handles rather than from one generated
 * method, so the JIT compiles each loop on its own instead of inlining all of them into one method
 * too large for it to inline the members. A loop takes {@code (slabs, groupIds, fromPosition,
 * toPosition, arguments, selection, owners)}: the slabs of the rows, the group id of each
 * position, the range of positions, the argument blocks of the members in batch order, the
 * selection byte of each position (ignored by the loop over every position), and the flat states
 * of the members in batch order, which keep any field a view reads outside the row. A loop can
 * stop before the end of the range; it returns the next position to add, which is
 * {@code toPosition} once it has added the whole range.
 * <p>
 * Each batch has one pair for when every argument of the batch is a value block, and another for
 * when an argument of the batch is dictionary or run-length encoded. The loops for value blocks
 * require every argument to be a value block. Encoded pages can be rare, and with a single pair, a
 * few of them would make the JIT discard the loop it compiled for value blocks and compile a much
 * larger one for both kinds of block, and the loop runs slower code until then.
 * <p>
 * A view that adds to a field kept outside the row, such as the overflow counter of a decimal sum,
 * only sums the addends (see {@link PendingAdd}). The loop reads each such sum after
 * the member's input function, and a row with a sum other than zero ends the loop over positions;
 * the method then passes the sums to their owners and returns the next position. The calls to the
 * owners stay out of the loop over positions, where even a call that is never made would keep the
 * JIT from strip mining the loop and eliminating its range checks. The loop over positions is also
 * the only loop of the method: a loop around it, to continue after such a row, would keep the JIT
 * from hoisting the checks of the loop over positions in front of it (loop predication). The loops
 * of a batch with no such view always return {@code toPosition}.
 * <p>
 * Loops bake in the views' placements and the row size, so a compiled update serves only the
 * layout it was compiled for.
 */
public final class FusedAggregationCompiler
{
    private static final Logger log = Logger.get(FusedAggregationCompiler.class);

    private static final MethodType LOOP_TYPE = methodType(
            int.class,
            byte[][].class,
            int[].class,
            int.class,
            int.class,
            Block[].class,
            byte[].class,
            GroupedAccumulatorState[].class);

    private final NonEvictableLoadingCache<CacheKey, Optional<CompiledFusedUpdate>> fusedUpdates;

    @Inject
    public FusedAggregationCompiler()
    {
        this.fusedUpdates = buildNonEvictableCache(
                CacheBuilder.newBuilder()
                        .recordStats()
                        .maximumSize(1000)
                        .expireAfterAccess(1, HOURS),
                CacheLoader.from(FusedAggregationCompiler::compileFusedUpdate));
    }

    @Managed
    @Nested
    public CacheStatsMBean getFusedUpdatesStats()
    {
        return new CacheStatsMBean(fusedUpdates);
    }

    /**
     * Returns the fused update of {@code members}, whose states are in rows of {@code rowSize}
     * bytes, or empty if its loops cannot be generated, so each aggregation must add its input
     * on its own.
     */
    Optional<CompiledFusedUpdate> compile(int rowSize, List<Member> members)
    {
        return fusedUpdates.getUnchecked(new CacheKey(rowSize, members));
    }

    private static Optional<CompiledFusedUpdate> compileFusedUpdate(CacheKey key)
    {
        try {
            List<List<Integer>> batches = planBatches(key.members());
            Class<?> loopsClass = defineHiddenClassUnit(new LoopGenerator(key.rowSize(), key.members(), batches).generate(), Object.class);
            MethodHandles.Lookup lookup = MethodHandles.publicLookup();
            ImmutableList.Builder<Batch> compiledBatches = ImmutableList.builder();
            for (int batch = 0; batch < batches.size(); batch++) {
                List<Integer> members = batches.get(batch);
                compiledBatches.add(new Batch(
                        members,
                        members.stream()
                                .map(member -> key.members().get(member).argumentCount())
                                .collect(toImmutableList()),
                        findLoops(lookup, loopsClass, batch, false),
                        findLoops(lookup, loopsClass, batch, true)));
            }
            return Optional.of(new CompiledFusedUpdate(compiledBatches.build()));
        }
        catch (Throwable e) {
            // a JVM error, such as running out of memory, may not happen again, so it must not be cached as a fallback
            if (e instanceof VirtualMachineError error) {
                throw error;
            }
            log.error(
                    e,
                    "Error compiling fused aggregation update for rows of %s bytes and aggregations %s",
                    key.rowSize(),
                    key.members().stream().map(Member::aggregation).collect(toImmutableList()));
            return Optional.empty();
        }
    }

    private static Loops findLoops(MethodHandles.Lookup lookup, Class<?> loopsClass, int batch, boolean encoded)
            throws ReflectiveOperationException
    {
        return new Loops(
                lookup.findStatic(loopsClass, allPositionsName(batch, encoded), LOOP_TYPE),
                lookup.findStatic(loopsClass, selectedPositionsName(batch, encoded), LOOP_TYPE));
    }

    /**
     * An aggregation that adds raw input to its flat states.
     *
     * @param aggregation the aggregation, for messages
     * @param inputFunction the aggregation's input function, typed {@code (AccumulatorState...,
     *         ValueBlock, int, ValueBlock, int, ...)void}: one state per placement in {@code states},
     *         then the value block and position of each argument
     * @param states where the aggregation's states are in the row, each with views, in the order
     *         of the input function's states
     */
    record Member(String aggregation, MethodHandle inputFunction, List<StatePlacement> states)
    {
        Member
        {
            requireNonNull(aggregation, "aggregation is null");
            requireNonNull(inputFunction, "inputFunction is null");
            states = ImmutableList.copyOf(requireNonNull(states, "states is null"));
            checkArgument(!states.isEmpty(), "states is empty");
            checkArgument(states.stream().allMatch(state -> state.factory().hasViews()), "a state of %s has no views", aggregation);
            MethodType type = inputFunction.type();
            checkArgument(type.returnType() == void.class, "input function returns a value: %s", type);
            checkArgument((type.parameterCount() - states.size()) % 2 == 0, "input function does not take a state per placement and a block and position per argument: %s", type);
            for (int state = 0; state < states.size(); state++) {
                checkArgument(type.parameterType(state) == AccumulatorState.class, "input function parameter %s is not a state: %s", state, type);
            }
            for (int parameter = states.size(); parameter < type.parameterCount(); parameter += 2) {
                checkArgument(
                        type.parameterType(parameter) == ValueBlock.class && type.parameterType(parameter + 1) == int.class,
                        "input function parameters %s and %s are not a block and a position: %s",
                        parameter,
                        parameter + 1,
                        type);
            }
        }

        int argumentCount()
        {
            return (inputFunction.type().parameterCount() - states.size()) / 2;
        }
    }

    /**
     * The batches of a fused update, which together cover every member.
     */
    record CompiledFusedUpdate(List<Batch> batches)
    {
        CompiledFusedUpdate
        {
            batches = ImmutableList.copyOf(requireNonNull(batches, "batches is null"));
        }
    }

    /**
     * A batch of members updated by the batch's loops, as indexes into the compiled members. The
     * member at index {@code i} of the batch is selected by bit {@code 1 << i} of a position's
     * selection byte.
     *
     * @param argumentCounts the number of arguments of each member's input function
     * @param valueLoops the loops for when every argument of the batch is a value block
     * @param encodedLoops the loops for when an argument of the batch is dictionary or run-length
     *         encoded
     */
    record Batch(List<Integer> members, List<Integer> argumentCounts, Loops valueLoops, Loops encodedLoops)
    {
        Batch
        {
            members = ImmutableList.copyOf(requireNonNull(members, "members is null"));
            argumentCounts = ImmutableList.copyOf(requireNonNull(argumentCounts, "argumentCounts is null"));
            checkArgument(!members.isEmpty() && members.size() <= MAX_BATCH_MEMBERS, "a batch has 1 to %s members: %s", MAX_BATCH_MEMBERS, members);
            checkArgument(argumentCounts.size() == members.size(), "expected an argument count per member, got %s for %s", argumentCounts, members);
            requireNonNull(valueLoops, "valueLoops is null");
            requireNonNull(encodedLoops, "encodedLoops is null");
        }
    }

    /**
     * The two loops of a batch for one kind of page.
     *
     * @param allPositions a loop that adds the positions of the range up to the one it returns
     * @param selectedPositions a loop that adds the positions of the range up to the one it returns
     *         to the members selected by the position's selection byte
     */
    record Loops(MethodHandle allPositions, MethodHandle selectedPositions)
    {
        Loops
        {
            requireNonNull(allPositions, "allPositions is null");
            requireNonNull(selectedPositions, "selectedPositions is null");
        }
    }

    // Members are matched by the identity of their input function and state factory, as method
    // handles have no value equality. Both live as long as the planner's accumulator factory cache
    // entry they come from, so this cache's entries expire alike.
    private record CacheKey(int rowSize, List<Member> members)
    {
        private CacheKey
        {
            members = ImmutableList.copyOf(members);
        }
    }

    private static String allPositionsName(int batch, boolean encoded)
    {
        return (encoded ? "addAllEncodedPositions" : "addAllPositions") + batch;
    }

    private static String selectedPositionsName(int batch, boolean encoded)
    {
        return (encoded ? "addSelectedEncodedPositions" : "addSelectedPositions") + batch;
    }

    private static final class LoopGenerator
    {
        private final int rowSize;
        private final int shift;
        private final List<Member> members;
        private final List<List<Integer>> batches;
        private final ClassDefinition definition;

        private LoopGenerator(int rowSize, List<Member> members, List<List<Integer>> batches)
        {
            this.rowSize = rowSize;
            this.shift = FixedSizeRecords.slabShift(rowSize);
            this.members = ImmutableList.copyOf(members);
            this.batches = ImmutableList.copyOf(batches);
            this.definition = ClassDefinition.define(makeClassDesc("FusedAggregationLoops"))
                    .access(PUBLIC, FINAL);
        }

        CompiledUnit generate()
        {
            for (int batch = 0; batch < batches.size(); batch++) {
                // every view of the batch is generated once, and shared by its loops
                List<List<ViewClass>> views = batches.get(batch).stream()
                        .map(members::get)
                        .map(member -> member.states().stream()
                                .map(StatePlacement::generateView)
                                .collect(toImmutableList()))
                        .collect(toImmutableList());
                for (boolean encoded : new boolean[] {false, true}) {
                    generateLoop(allPositionsName(batch, encoded), batches.get(batch), views, false, encoded);
                    generateLoop(selectedPositionsName(batch, encoded), batches.get(batch), views, true, encoded);
                }
            }
            return compileHiddenClassUnit(definition.build());
        }

        private void generateLoop(String name, List<Integer> batch, List<List<ViewClass>> views, boolean selected, boolean encoded)
        {
            Parameter slabs = arg("slabs", byte[][].class);
            Parameter groupIds = arg("groupIds", int[].class);
            Parameter fromPosition = arg("fromPosition", int.class);
            Parameter toPosition = arg("toPosition", int.class);
            Parameter arguments = arg("arguments", Block[].class);
            Parameter selection = arg("selection", byte[].class);
            Parameter owners = arg("owners", GroupedAccumulatorState[].class);
            MethodDefinition method = definition.method(name, int.class, slabs, groupIds, fromPosition, toPosition, arguments, selection, owners).access(PUBLIC, STATIC);
            CodeBlock.Builder body = method.body();

            // per call: each argument's value block, and in the loops for encoded pages the block and
            // whether it is a value block; and each state's owner
            List<ArgumentAccess> argumentAccesses = new ArrayList<>();
            List<Variable> ownerVariables = new ArrayList<>();
            for (int memberIndex : batch) {
                Member member = members.get(memberIndex);
                for (int argument = 0; argument < member.argumentCount(); argument++) {
                    int index = argumentAccesses.size();
                    BytecodeExpression argumentBlock = arguments.getElement(constantInt(index));
                    if (encoded) {
                        // on an encoded page, some arguments can still be value blocks, which are read directly
                        Variable block = body.declare("block" + index, argumentBlock);
                        Variable values = body.declare("values" + index, block.invoke("getUnderlyingValueBlock", ValueBlock.class));
                        Variable direct = body.declare("direct" + index, block.instanceOf(ValueBlock.class));
                        argumentAccesses.add(new ArgumentAccess(values, position -> inlineIf(direct, position, block.invoke("getUnderlyingValuePosition", int.class, position))));
                    }
                    else {
                        Variable values = body.declare("values" + index, argumentBlock.cast(ValueBlock.class));
                        argumentAccesses.add(new ArgumentAccess(values, UnaryOperator.identity()));
                    }
                }
                for (int state = 0; state < member.states().size(); state++) {
                    int index = ownerVariables.size();
                    ownerVariables.add(body.declare("owner" + index, owners.getElement(constantInt(index))));
                }
            }

            // per call: the row's pending sum of each field a view adds to without its owner
            List<PendingSum> pendingSums = new ArrayList<>();

            // per position: the group's row, found once for every member
            Variable position = body.declare(int.class, "position");
            CodeBlock.Builder positionBody = CodeBlock.blockBuilder();
            Variable groupId = positionBody.declare("groupId", groupIds.getElement(position));
            Variable slab = positionBody.declare("slab", slabs.getElement(groupId.shiftRightUnsigned(constantInt(shift))));
            Variable base = positionBody.declare("base", groupId.bitwiseAnd(constantInt((1 << shift) - 1)).multiply(constantInt(rowSize)));

            int argumentIndex = 0;
            int stateIndex = 0;
            CodeBlock.Builder loopBody = CodeBlock.blockBuilder();
            Variable selectedMembers = null;
            if (selected) {
                selectedMembers = loopBody.declare("selectedMembers", selection.getElement(position).cast(int.class));
            }
            for (int batchMember = 0; batchMember < batch.size(); batchMember++) {
                Member member = members.get(batch.get(batchMember));
                // a view whose pending sums the loop reads stays in a local of the member's block, and the
                // loop carries the sums, not the view: a view still live where the code of other members
                // joins could keep the JIT from removing its allocation
                CodeBlock.Builder memberBody = CodeBlock.blockBuilder();
                List<BytecodeExpression> inputArguments = new ArrayList<>();
                List<Statement> readPendingSums = new ArrayList<>();
                for (int state = 0; state < member.states().size(); state++) {
                    ViewClass view = views.get(batchMember).get(state);
                    BytecodeExpression newView = boundMethodHandle(view.constructor()).invoke(slab, base, groupId, ownerVariables.get(stateIndex));
                    if (view.pendingAdds().isEmpty()) {
                        inputArguments.add(newView);
                    }
                    else {
                        Variable viewVariable = memberBody.declare("view" + stateIndex, newView);
                        inputArguments.add(viewVariable);
                        for (PendingAdd pendingAdd : view.pendingAdds()) {
                            Variable sum = body.declare("pending" + pendingSums.size(), constantLong(0));
                            pendingSums.add(new PendingSum(sum, pendingAdd.addToOwner(), ownerVariables.get(stateIndex)));
                            readPendingSums.add(sum.set(boundMethodHandle(pendingAdd.pending()).invoke(viewVariable)));
                        }
                    }
                    stateIndex++;
                }
                for (int argument = 0; argument < member.argumentCount(); argument++) {
                    ArgumentAccess access = argumentAccesses.get(argumentIndex);
                    inputArguments.add(access.values());
                    inputArguments.add(access.valuePosition().apply(position));
                    argumentIndex++;
                }
                BytecodeExpression input = boundMethodHandle(member.inputFunction()).invoke(inputArguments.toArray(BytecodeExpression[]::new));
                Statement update = input;
                if (!readPendingSums.isEmpty()) {
                    memberBody.append(input);
                    for (Statement readPendingSum : readPendingSums) {
                        memberBody.append(readPendingSum);
                    }
                    update = memberBody.build();
                }
                if (selected) {
                    positionBody.append(IfStatement.builder()
                            .condition(selectedMembers.bitwiseAnd(constantInt(1 << batchMember)).notEqual(constantInt(0)))
                            .then(update)
                            .build());
                }
                else {
                    positionBody.append(update);
                }
            }

            ForLoop.Builder positions = ForLoop.builder();
            if (!pendingSums.isEmpty()) {
                // A row with a pending sum ends the loop over positions, so the loop holds no call to
                // an owner: a call in the loop, even one never made, costs it strip mining and range
                // check elimination. The sums are reset for each row and ORed into a single test, which
                // a sum that is almost always zero keeps predictable.
                CodeBlock.Builder resetPendingSums = CodeBlock.blockBuilder();
                BytecodeExpression anyPendingSum = null;
                for (PendingSum pendingSum : pendingSums) {
                    resetPendingSums.append(pendingSum.sum().set(constantLong(0)));
                    anyPendingSum = anyPendingSum == null ? pendingSum.sum() : anyPendingSum.bitwiseOr(pendingSum.sum());
                }
                positionBody = CodeBlock.blockBuilder()
                        .append(resetPendingSums.build())
                        .append(positionBody.build())
                        .append(IfStatement.builder()
                                .condition(anyPendingSum.notEqual(constantLong(0)))
                                .then(positions.breakLoop())
                                .build());
            }

            if (selected) {
                // a position no member selects does not touch its row
                loopBody.append(IfStatement.builder()
                        .condition(selectedMembers.notEqual(constantInt(0)))
                        .then(positionBody.build())
                        .build());
            }
            else {
                loopBody.append(positionBody.build());
            }

            body.append(position.set(fromPosition))
                    .append(positions
                            .condition(position.lessThan(toPosition))
                            .update(position.increment())
                            .body(loopBody.build())
                            .build());
            if (!pendingSums.isEmpty()) {
                // the loop over positions stopped at a row with a pending sum: pass each sum other than
                // zero to its owner, and return the next position, where the caller continues
                CodeBlock.Builder passPendingSums = CodeBlock.blockBuilder();
                for (PendingSum pendingSum : pendingSums) {
                    passPendingSums.append(IfStatement.builder()
                            .condition(pendingSum.sum().notEqual(constantLong(0)))
                            .then(boundMethodHandle(pendingSum.addToOwner()).invoke(pendingSum.owner(), groupIds.getElement(position), pendingSum.sum()))
                            .build());
                }
                body.append(IfStatement.builder()
                        .condition(position.lessThan(toPosition))
                        .then(passPendingSums.ret(position.add(constantInt(1))).build())
                        .build());
            }
            body.ret(toPosition);
        }

        /**
         * A row's pending sum of a field that a view adds to without its owner, the method that adds
         * it to the owner ({@link PendingAdd#addToOwner}), and the owner.
         */
        private record PendingSum(Variable sum, MethodHandle addToOwner, Variable owner) {}

        /**
         * An argument's value block, and the expression for the position in that value block of a
         * position of the page.
         */
        private record ArgumentAccess(Variable values, UnaryOperator<BytecodeExpression> valuePosition) {}
    }
}
