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
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.airlift.bytecode.BytecodeBlock;
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
import io.airlift.bytecode.Scope;
import io.airlift.bytecode.Variable;
import io.airlift.bytecode.control.ForLoop;
import io.airlift.bytecode.control.IfStatement;
import io.airlift.bytecode.expression.BytecodeExpression;
import io.airlift.bytecode.instruction.LabelNode;
import io.airlift.log.Logger;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.NonEvictableLoadingCache;
import io.trino.operator.InterpretedPageSortKeyPrefixFiller;
import io.trino.operator.InterpretedSortKeyPrefixFiller;
import io.trino.operator.PageOrdering;
import io.trino.operator.PageSortKeyPrefixFiller;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexComparator;
import io.trino.operator.PagesIndexOrdering;
import io.trino.operator.SimplePageWithPositionComparator;
import io.trino.operator.SimplePagesIndexComparator;
import io.trino.operator.SortKeyPrefix;
import io.trino.operator.SortKeyPrefixFiller;
import io.trino.operator.SortKeyPrefixFiller.SortKeyPrefixLayout;
import io.trino.operator.SyntheticAddress;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;
import jakarta.annotation.Nullable;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.bytecode.expression.BytecodeExpressions.add;
import static io.airlift.bytecode.expression.BytecodeExpressions.bitwiseOr;
import static io.airlift.bytecode.expression.BytecodeExpressions.bitwiseXor;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantBoolean;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantInt;
import static io.airlift.bytecode.expression.BytecodeExpressions.constantLong;
import static io.airlift.bytecode.expression.BytecodeExpressions.invokeStatic;
import static io.airlift.bytecode.expression.BytecodeExpressions.lessThan;
import static io.airlift.bytecode.expression.BytecodeExpressions.shiftLeft;
import static io.airlift.bytecode.expression.BytecodeExpressions.shiftRightUnsigned;
import static io.airlift.bytecode.expression.BytecodeExpressions.subtract;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.sql.gen.BytecodeUtils.invoke;
import static io.trino.sql.gen.SqlTypeBytecodeExpression.constantType;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassName;
import static java.util.Objects.requireNonNull;

public class OrderingCompiler
{
    private static final Logger log = Logger.get(OrderingCompiler.class);

    private final NonEvictableLoadingCache<PagesIndexComparatorCacheKey, PagesIndexOrdering> pagesIndexOrderings = buildNonEvictableCache(
            CacheBuilder.newBuilder()
                    .recordStats()
                    .maximumSize(1000),
            CacheLoader.from(key -> internalCompilePagesIndexOrdering(key.getSortTypes(), key.getSortChannels(), key.getSortOrders())));

    private final NonEvictableLoadingCache<PagesIndexComparatorCacheKey, PageWithPositionComparator> pageWithPositionComparators = buildNonEvictableCache(
            CacheBuilder.newBuilder()
                    .recordStats()
                    .maximumSize(1000),
            CacheLoader.from(key -> internalCompilePageWithPositionComparator(key.getSortTypes(), key.getSortChannels(), key.getSortOrders())));

    private final NonEvictableLoadingCache<PagesIndexComparatorCacheKey, PageOrdering> pageOrderings = buildNonEvictableCache(
            CacheBuilder.newBuilder()
                    .recordStats()
                    .maximumSize(1000),
            CacheLoader.from(key -> internalCompilePageOrdering(key.getSortTypes(), key.getSortChannels(), key.getSortOrders())));

    private final TypeOperators typeOperators;

    @Inject
    public OrderingCompiler(TypeOperators typeOperators)
    {
        this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");
    }

    @Managed
    @Nested
    public CacheStatsMBean getPagesIndexOrderingsStats()
    {
        return new CacheStatsMBean(pagesIndexOrderings);
    }

    @Managed
    @Nested
    public CacheStatsMBean getPageWithPositionsComparatorsStats()
    {
        return new CacheStatsMBean(pageWithPositionComparators);
    }

    @Managed
    @Nested
    public CacheStatsMBean getPageOrderingsStats()
    {
        return new CacheStatsMBean(pageOrderings);
    }

    public PagesIndexOrdering compilePagesIndexOrdering(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        requireNonNull(sortTypes, "sortTypes is null");
        requireNonNull(sortChannels, "sortChannels is null");
        requireNonNull(sortOrders, "sortOrders is null");
        checkArgument(sortTypes.size() == sortChannels.size(), "sortTypes and sortChannels must be the same size");
        checkArgument(sortTypes.size() == sortOrders.size(), "sortTypes and sortOrders must be the same size");

        return pagesIndexOrderings.getUnchecked(new PagesIndexComparatorCacheKey(sortTypes, sortChannels, sortOrders));
    }

    @VisibleForTesting
    public PagesIndexOrdering internalCompilePagesIndexOrdering(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        requireNonNull(sortChannels, "sortChannels is null");
        requireNonNull(sortOrders, "sortOrders is null");

        PagesIndexComparator comparator;
        try {
            Class<? extends PagesIndexComparator> pagesHashStrategyClass = compilePagesIndexComparator(sortTypes, sortChannels, sortOrders);
            comparator = pagesHashStrategyClass.getConstructor().newInstance();
        }
        catch (Throwable e) {
            log.error(e, "Error compiling comparator for channels %s with order %s", sortChannels, sortOrders);
            comparator = new SimplePagesIndexComparator(sortTypes, sortChannels, sortOrders, typeOperators);
        }

        SortKeyPrefixLayoutPlan plan = planSortKeyPrefixLayouts(sortTypes, sortChannels, sortOrders);
        ImmutableList.Builder<SortKeyPrefixFiller> fillers = ImmutableList.builderWithExpectedSize(plan.layouts().size());
        for (int i = 0; i < plan.layouts().size(); i++) {
            fillers.add(sortKeyPrefixFiller(sortTypes.get(i), plan.layouts().get(i)));
        }

        // we may want to load a separate PagesIndexOrdering for each comparator
        return new PagesIndexOrdering(comparator, fillers.build(), plan.decidesTies());
    }

    private record SortKeyPrefixLayoutPlan(List<SortKeyPrefixLayout> layouts, boolean decidesTies) {}

    /**
     * Packs the leading sort channels into a single 64-bit sort key prefix. A channel can only be
     * followed by another packed channel when its prefix is exact within the assigned bits,
     * otherwise bits of the next channel could contradict the comparator. With multiple packed
     * channels each field reserves a null indicator bit; a single packed channel uses the whole
     * 64-bit budget and relies on nulls colliding with extreme values, which the sort resolves
     * through the comparator.
     */
    private SortKeyPrefixLayoutPlan planSortKeyPrefixLayouts(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        int candidates = 0;
        while (candidates < sortTypes.size() && typeOperators.isSortKeyPrefixSupported(sortTypes.get(candidates))) {
            boolean exact = typeOperators.isSortKeyPrefixExact(sortTypes.get(candidates));
            candidates++;
            if (!exact) {
                break;
            }
        }
        if (candidates == 0) {
            return new SortKeyPrefixLayoutPlan(ImmutableList.of(), false);
        }

        if (candidates > 1) {
            ImmutableList.Builder<SortKeyPrefixLayout> layoutsBuilder = ImmutableList.builder();
            int shift = 64;
            boolean allExact = true;
            for (int i = 0; i < candidates && shift > 1; i++) {
                Type sortType = sortTypes.get(i);
                int declaredBits = typeOperators.getSortKeyPrefixBits(sortType);
                int valueBits = Math.min(declaredBits, shift - 1);
                boolean exact = typeOperators.isSortKeyPrefixExact(sortType) && valueBits == declaredBits;
                shift -= valueBits + 1;
                layoutsBuilder.add(new SortKeyPrefixLayout(sortChannels.get(i), sortOrders.get(i), valueBits, true, shift));
                if (!exact) {
                    allExact = false;
                    break;
                }
            }
            List<SortKeyPrefixLayout> layouts = layoutsBuilder.build();
            if (layouts.size() > 1) {
                return new SortKeyPrefixLayoutPlan(layouts, allExact && layouts.size() == sortChannels.size());
            }
        }

        // A single packed channel does not need the null indicator bit and keeps the operator's
        // full top-aligned key: extracting the declared bits would be an order-preserving shift
        // with no effect on comparisons, only extra work per position.
        Type sortType = sortTypes.getFirst();
        SortKeyPrefixLayout layout = new SortKeyPrefixLayout(sortChannels.getFirst(), sortOrders.getFirst(), 64, false, 0);
        return new SortKeyPrefixLayoutPlan(
                ImmutableList.of(layout),
                typeOperators.isSortKeyPrefixExact(sortType) && sortChannels.size() == 1);
    }

    private MethodHandle getSortKeyPrefixOperator(Type sortType, SortOrder sortOrder)
    {
        return typeOperators.getSortKeyPrefixOperator(sortType, sortOrder, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL));
    }

    /**
     * Compiles a {@link PageOrdering} combining a {@link PageWithPositionComparator} with
     * composite sort key prefix fillers for the leading sort channels that support prefixes.
     */
    public PageOrdering compilePageOrdering(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        requireNonNull(sortTypes, "sortTypes is null");
        requireNonNull(sortChannels, "sortChannels is null");
        requireNonNull(sortOrders, "sortOrders is null");
        checkArgument(sortTypes.size() == sortChannels.size(), "sortTypes and sortChannels must be the same size");
        checkArgument(sortTypes.size() == sortOrders.size(), "sortTypes and sortOrders must be the same size");

        return pageOrderings.getUnchecked(new PagesIndexComparatorCacheKey(sortTypes, sortChannels, sortOrders));
    }

    private PageOrdering internalCompilePageOrdering(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        PageWithPositionComparator comparator = compilePageWithPositionComparator(sortTypes, sortChannels, sortOrders);
        SortKeyPrefixLayoutPlan plan = planSortKeyPrefixLayouts(sortTypes, sortChannels, sortOrders);
        ImmutableList.Builder<PageSortKeyPrefixFiller> fillers = ImmutableList.builderWithExpectedSize(plan.layouts().size());
        for (int i = 0; i < plan.layouts().size(); i++) {
            fillers.add(pageSortKeyPrefixFiller(sortTypes.get(i), plan.layouts().get(i)));
        }
        boolean decidesTies = plan.decidesTies() && plan.layouts().stream().noneMatch(SortKeyPrefixLayout::collideNullsWithValues);
        return new PageOrdering(comparator, fillers.build(), decidesTies);
    }

    private PageSortKeyPrefixFiller pageSortKeyPrefixFiller(Type sortType, SortKeyPrefixLayout layout)
    {
        MethodHandle operator = getSortKeyPrefixOperator(sortType, layout.sortOrder());
        try {
            return compilePageSortKeyPrefixFiller(operator, layout).getConstructor().newInstance();
        }
        catch (Throwable e) {
            log.error(e, "Error compiling page sort key prefix filler for channel %s with order %s", layout.sortChannel(), layout.sortOrder());
            return new InterpretedPageSortKeyPrefixFiller(operator, layout);
        }
    }

    private Class<? extends PageSortKeyPrefixFiller> compilePageSortKeyPrefixFiller(MethodHandle operator, SortKeyPrefixLayout layout)
    {
        CallSiteBinder callSiteBinder = new CallSiteBinder();

        ClassDefinition classDefinition = new ClassDefinition(
                a(PUBLIC, FINAL),
                makeClassName("PageSortKeyPrefixFiller"),
                type(Object.class),
                type(PageSortKeyPrefixFiller.class));
        classDefinition.declareDefaultConstructor(a(PUBLIC));

        Parameter page = arg("page", Page.class);
        Parameter prefixes = arg("prefixes", long[].class);
        MethodDefinition method = classDefinition.declareMethod(a(PUBLIC), "fill", type(void.class), page, prefixes);
        Scope scope = method.getScope();
        BytecodeBlock body = method.getBody();

        Variable block = scope.declareVariable(Block.class, "block");
        body.append(block.set(page.invoke("getBlock", Block.class, constantInt(layout.sortChannel()))));
        Variable positionCount = scope.declareVariable(int.class, "positionCount");
        body.append(positionCount.set(page.invoke("getPositionCount", int.class)));

        Variable position = scope.declareVariable(int.class, "position");
        Variable encodedSubKey = scope.declareVariable(long.class, "encodedSubKey");

        BytecodeBlock loopBody = new BytecodeBlock()
                .append(emitEncodedSubKey(callSiteBinder, operator, layout, block, position, encodedSubKey, null))
                .append(prefixes.setElement(position, bitwiseOr(prefixes.getElement(position), encodedSubKey)));

        body.append(new ForLoop()
                .initialize(position.set(constantInt(0)))
                .condition(lessThan(position, positionCount))
                .update(position.increment())
                .body(loopBody));

        body.ret();

        return defineHiddenClass(classDefinition, PageSortKeyPrefixFiller.class, callSiteBinder.getClassData());
    }

    private SortKeyPrefixFiller sortKeyPrefixFiller(Type sortType, SortKeyPrefixLayout layout)
    {
        MethodHandle operator = getSortKeyPrefixOperator(sortType, layout.sortOrder());
        try {
            return compileSortKeyPrefixFiller(operator, layout).getConstructor().newInstance();
        }
        catch (Throwable e) {
            log.error(e, "Error compiling sort key prefix filler for channel %s with order %s", layout.sortChannel(), layout.sortOrder());
            return new InterpretedSortKeyPrefixFiller(operator, layout);
        }
    }

    private Class<? extends SortKeyPrefixFiller> compileSortKeyPrefixFiller(MethodHandle operator, SortKeyPrefixLayout layout)
    {
        CallSiteBinder callSiteBinder = new CallSiteBinder();

        ClassDefinition classDefinition = new ClassDefinition(
                a(PUBLIC, FINAL),
                makeClassName("SortKeyPrefixFiller"),
                type(Object.class),
                type(SortKeyPrefixFiller.class));
        classDefinition.declareDefaultConstructor(a(PUBLIC));

        Parameter pagesIndex = arg("pagesIndex", PagesIndex.class);
        Parameter startPosition = arg("startPosition", int.class);
        Parameter endPosition = arg("endPosition", int.class);
        Parameter keys = arg("keys", long[].class);
        Parameter keysOffset = arg("keysOffset", int.class);
        MethodDefinition method = classDefinition.declareMethod(a(PUBLIC), "fill", type(boolean.class), pagesIndex, startPosition, endPosition, keys, keysOffset);
        Scope scope = method.getScope();
        BytecodeBlock body = method.getBody();

        Variable valueAddresses = scope.declareVariable(LongArrayList.class, "valueAddresses");
        body.append(valueAddresses.set(pagesIndex.invoke("getValueAddresses", LongArrayList.class)));
        Variable blocks = scope.declareVariable(ObjectArrayList.class, "blocks");
        body.append(blocks.set(pagesIndex.invoke("getChannel", ObjectArrayList.class, constantInt(layout.sortChannel()))));
        Variable collidingNulls = scope.declareVariable(boolean.class, "collidingNulls");
        body.append(collidingNulls.set(constantBoolean(false)));

        Variable position = scope.declareVariable(int.class, "position");
        Variable pageAddress = scope.declareVariable(long.class, "pageAddress");
        Variable block = scope.declareVariable(Block.class, "block");
        Variable blockPosition = scope.declareVariable(int.class, "blockPosition");
        Variable encodedSubKey = scope.declareVariable(long.class, "encodedSubKey");
        Variable keyIndex = scope.declareVariable(int.class, "keyIndex");

        BytecodeBlock loopBody = new BytecodeBlock()
                .append(pageAddress.set(valueAddresses.invoke("getLong", long.class, position)))
                .append(block.set(blocks.invoke("get", Object.class, invokeStatic(SyntheticAddress.class, "decodeSliceIndex", int.class, pageAddress)).cast(Block.class)))
                .append(blockPosition.set(invokeStatic(SyntheticAddress.class, "decodePosition", int.class, pageAddress)))
                .append(emitEncodedSubKey(callSiteBinder, operator, layout, block, blockPosition, encodedSubKey, collidingNulls))
                .append(keyIndex.set(add(keysOffset, subtract(position, startPosition))))
                .append(keys.setElement(keyIndex, bitwiseOr(keys.getElement(keyIndex), encodedSubKey)));

        body.append(new ForLoop()
                .initialize(position.set(startPosition))
                .condition(lessThan(position, endPosition))
                .update(position.increment())
                .body(loopBody));

        body.append(collidingNulls.ret());

        return defineHiddenClass(classDefinition, SortKeyPrefixFiller.class, callSiteBinder.getClassData());
    }

    private static IfStatement emitEncodedSubKey(
            CallSiteBinder callSiteBinder,
            MethodHandle operator,
            SortKeyPrefixLayout layout,
            Variable block,
            Variable blockPosition,
            Variable encodedSubKey,
            @Nullable Variable collidingNulls)
    {
        BytecodeExpression encoded = invoke(callSiteBinder.bind(operator), "sortKeyPrefix", block, blockPosition);
        if (layout.descending()) {
            encoded = bitwiseXor(encoded, constantLong(-1));
        }
        if (layout.extractShift() != 0) {
            encoded = shiftRightUnsigned(encoded, constantInt(layout.extractShift()));
        }
        if (layout.valueBase() != 0) {
            encoded = bitwiseOr(constantLong(layout.valueBase()), encoded);
        }
        if (layout.shift() != 0) {
            encoded = shiftLeft(encoded, constantInt(layout.shift()));
        }

        IfStatement ifNull = new IfStatement()
                .condition(block.invoke("isNull", boolean.class, blockPosition))
                .ifFalse(encodedSubKey.set(encoded));
        if (collidingNulls != null && layout.collideNullsWithValues()) {
            ifNull.ifTrue(new BytecodeBlock()
                    .append(encodedSubKey.set(constantLong(layout.encodeNull())))
                    .append(collidingNulls.set(constantBoolean(true))));
        }
        else {
            ifNull.ifTrue(encodedSubKey.set(constantLong(layout.encodeNull())));
        }
        return ifNull;
    }

    private Class<? extends PagesIndexComparator> compilePagesIndexComparator(
            List<Type> sortTypes,
            List<Integer> sortChannels,
            List<SortOrder> sortOrders)
    {
        CallSiteBinder callSiteBinder = new CallSiteBinder();

        ClassDefinition classDefinition = new ClassDefinition(
                a(PUBLIC, FINAL),
                makeClassName("PagesIndexComparator"),
                type(Object.class),
                type(PagesIndexComparator.class));

        classDefinition.declareDefaultConstructor(a(PUBLIC));
        generatePageIndexCompareTo(classDefinition, callSiteBinder, sortTypes, sortChannels, sortOrders);

        return defineHiddenClass(classDefinition, PagesIndexComparator.class, callSiteBinder.getClassData());
    }

    private void generatePageIndexCompareTo(ClassDefinition classDefinition, CallSiteBinder callSiteBinder, List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        checkArgument(sortTypes.size() == sortChannels.size(), "sortTypes and sortChannels must be the same size");
        checkArgument(sortTypes.size() == sortOrders.size(), "sortTypes and sortOrders must be the same size");

        Parameter pagesIndex = arg("pagesIndex", PagesIndex.class);
        Parameter leftPosition = arg("leftPosition", int.class);
        Parameter rightPosition = arg("rightPosition", int.class);
        MethodDefinition compareToMethod = classDefinition.declareMethod(a(PUBLIC), "compareTo", type(int.class), pagesIndex, leftPosition, rightPosition);
        Scope scope = compareToMethod.getScope();

        Variable valueAddresses = scope.declareVariable(LongArrayList.class, "valueAddresses");
        compareToMethod
                .getBody()
                .comment("LongArrayList valueAddresses = pagesIndex.valueAddresses")
                .append(valueAddresses.set(pagesIndex.invoke("getValueAddresses", LongArrayList.class)));

        Variable leftPageAddress = scope.declareVariable(long.class, "leftPageAddress");
        compareToMethod
                .getBody()
                .comment("long leftPageAddress = valueAddresses.getLong(leftPosition)")
                .append(leftPageAddress.set(valueAddresses.invoke("getLong", long.class, leftPosition)));

        Variable leftBlockIndex = scope.declareVariable(int.class, "leftBlockIndex");
        compareToMethod
                .getBody()
                .comment("int leftBlockIndex = decodeSliceIndex(leftPageAddress)")
                .append(leftBlockIndex.set(invokeStatic(SyntheticAddress.class, "decodeSliceIndex", int.class, leftPageAddress)));

        Variable leftBlockPosition = scope.declareVariable(int.class, "leftBlockPosition");
        compareToMethod
                .getBody()
                .comment("int leftBlockPosition = decodePosition(leftPageAddress)")
                .append(leftBlockPosition.set(invokeStatic(SyntheticAddress.class, "decodePosition", int.class, leftPageAddress)));

        Variable rightPageAddress = scope.declareVariable(long.class, "rightPageAddress");
        compareToMethod
                .getBody()
                .comment("long rightPageAddress = valueAddresses.getLong(rightPosition);")
                .append(rightPageAddress.set(valueAddresses.invoke("getLong", long.class, rightPosition)));

        Variable rightBlockIndex = scope.declareVariable(int.class, "rightBlockIndex");
        compareToMethod
                .getBody()
                .comment("int rightBlockIndex = decodeSliceIndex(rightPageAddress)")
                .append(rightBlockIndex.set(invokeStatic(SyntheticAddress.class, "decodeSliceIndex", int.class, rightPageAddress)));

        Variable rightBlockPosition = scope.declareVariable(int.class, "rightBlockPosition");
        compareToMethod
                .getBody()
                .comment("int rightBlockPosition = decodePosition(rightPageAddress)")
                .append(rightBlockPosition.set(invokeStatic(SyntheticAddress.class, "decodePosition", int.class, rightPageAddress)));

        for (int i = 0; i < sortChannels.size(); i++) {
            int sortChannel = sortChannels.get(i);
            SortOrder sortOrder = sortOrders.get(i);
            Type sortType = sortTypes.get(i);
            MethodHandle compareBlockValue = getBlockPositionOrderingOperator(sortOrder, sortType);

            BytecodeBlock block = new BytecodeBlock()
                    .setDescription("compare channel " + sortChannel + " " + sortOrder);

            BytecodeExpression leftBlock = pagesIndex
                    .invoke("getChannel", ObjectArrayList.class, constantInt(sortChannel))
                    .invoke("get", Object.class, leftBlockIndex)
                    .cast(Block.class);

            BytecodeExpression rightBlock = pagesIndex
                    .invoke("getChannel", ObjectArrayList.class, constantInt(sortChannel))
                    .invoke("get", Object.class, rightBlockIndex)
                    .cast(Block.class);

            block.append(invoke(callSiteBinder.bind(compareBlockValue), "compareBlockValue", leftBlock, leftBlockPosition, rightBlock, rightBlockPosition));

            LabelNode equal = new LabelNode("equal");
            block.comment("if (compare != 0) return compare")
                    .dup()
                    .ifZeroGoto(equal)
                    .retInt()
                    .visitLabel(equal)
                    .pop(int.class);

            compareToMethod.getBody().append(block);
        }

        // values are equal
        compareToMethod.getBody()
                .push(0)
                .retInt();
    }

    private MethodHandle getBlockPositionOrderingOperator(SortOrder sortOrder, Type sortType)
    {
        return typeOperators.getOrderingOperator(sortType, sortOrder, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION, BLOCK_POSITION));
    }

    public PageWithPositionComparator compilePageWithPositionComparator(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        requireNonNull(sortTypes, "sortTypes is null");
        requireNonNull(sortChannels, "sortChannels is null");
        requireNonNull(sortOrders, "sortOrders is null");
        checkArgument(sortTypes.size() == sortChannels.size(), "sortTypes and sortChannels must be the same size");
        checkArgument(sortTypes.size() == sortOrders.size(), "sortTypes and sortOrders must be the same size");

        return pageWithPositionComparators.getUnchecked(new PagesIndexComparatorCacheKey(sortTypes, sortChannels, sortOrders));
    }

    private PageWithPositionComparator internalCompilePageWithPositionComparator(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        PageWithPositionComparator comparator;
        try {
            Class<? extends PageWithPositionComparator> pageWithPositionsComparatorClass = generatePageWithPositionComparatorClass(sortTypes, sortChannels, sortOrders);
            comparator = pageWithPositionsComparatorClass.getConstructor().newInstance();
        }
        catch (Throwable t) {
            log.error(t, "Error compiling comparator for channels %s with order %s", sortChannels, sortOrders);
            comparator = new SimplePageWithPositionComparator(sortTypes, sortChannels, sortOrders, typeOperators);
        }
        return comparator;
    }

    private Class<? extends PageWithPositionComparator> generatePageWithPositionComparatorClass(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        CallSiteBinder callSiteBinder = new CallSiteBinder();

        ClassDefinition classDefinition = new ClassDefinition(
                a(PUBLIC, FINAL),
                makeClassName("PageWithPositionComparator"),
                type(Object.class),
                type(PageWithPositionComparator.class));

        classDefinition.declareDefaultConstructor(a(PUBLIC));

        generateMergeSortCompareTo(classDefinition, callSiteBinder, sortTypes, sortChannels, sortOrders);
        if (!sortChannels.isEmpty()) {
            generateSortKeyPrefix(classDefinition, callSiteBinder, sortTypes.getFirst(), sortChannels.getFirst(), sortOrders.getFirst());
        }

        return defineHiddenClass(classDefinition, PageWithPositionComparator.class, callSiteBinder.getClassData());
    }

    private static void generateSortKeyPrefix(ClassDefinition classDefinition, CallSiteBinder callSiteBinder, Type sortType, int sortChannel, SortOrder sortOrder)
    {
        Optional<SortKeyPrefix.Encoding> prefixEncoding = SortKeyPrefix.prefixEncoding(sortType);
        if (prefixEncoding.isEmpty()) {
            // the default implementation returns the same prefix for every row
            return;
        }

        Parameter page = arg("page", Page.class);
        Parameter position = arg("position", int.class);
        MethodDefinition sortKeyPrefixMethod = classDefinition.declareMethod(a(PUBLIC), "sortKeyPrefix", type(long.class), page, position);
        Variable block = sortKeyPrefixMethod.getScope().declareVariable(Block.class, "block");

        BytecodeExpression prefix = switch (prefixEncoding.orElseThrow()) {
            case LONG -> constantType(callSiteBinder, sortType).invoke("getLong", long.class, block, position);
            case BYTES -> invokeStatic(SortKeyPrefix.class, "bytesPrefix", long.class, block, position);
        };
        if (!sortOrder.isAscending()) {
            prefix = invokeStatic(SortKeyPrefix.class, "descending", long.class, prefix);
        }

        sortKeyPrefixMethod.getBody()
                .append(block.set(page.invoke("getBlock", Block.class, constantInt(sortChannel))))
                .append(new IfStatement()
                        .condition(block.invoke("isNull", boolean.class, position))
                        .ifTrue(constantLong(SortKeyPrefix.nullPrefix(sortOrder)).ret()))
                .append(prefix.ret());
    }

    private void generateMergeSortCompareTo(ClassDefinition classDefinition, CallSiteBinder callSiteBinder, List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        checkArgument(sortTypes.size() == sortChannels.size(), "sortTypes and sortChannels must be the same size");
        checkArgument(sortTypes.size() == sortOrders.size(), "sortTypes and sortOrders must be the same size");

        Parameter leftPage = arg("leftPage", Page.class);
        Parameter leftPosition = arg("leftPosition", int.class);
        Parameter rightPage = arg("rightPage", Page.class);
        Parameter rightPosition = arg("rightPosition", int.class);
        MethodDefinition compareToMethod = classDefinition.declareMethod(a(PUBLIC), "compareTo", type(int.class), leftPage, leftPosition, rightPage, rightPosition);

        for (int i = 0; i < sortChannels.size(); i++) {
            int sortChannel = sortChannels.get(i);
            SortOrder sortOrder = sortOrders.get(i);
            Type sortType = sortTypes.get(i);
            MethodHandle compareBlockValue = getBlockPositionOrderingOperator(sortOrder, sortType);

            BytecodeBlock block = new BytecodeBlock()
                    .setDescription("compare channel " + sortChannel + " " + sortOrder);

            BytecodeExpression leftBlock = leftPage
                    .invoke("getBlock", Block.class, constantInt(sortChannel));

            BytecodeExpression rightBlock = rightPage
                    .invoke("getBlock", Block.class, constantInt(sortChannel));

            block.append(invoke(callSiteBinder.bind(compareBlockValue), "compareBlockValue", leftBlock, leftPosition, rightBlock, rightPosition));

            LabelNode equal = new LabelNode("equal");
            block.comment("if (compare != 0) return compare")
                    .dup()
                    .ifZeroGoto(equal)
                    .retInt()
                    .visitLabel(equal)
                    .pop(int.class);

            compareToMethod.getBody().append(block);
        }

        // values are equal
        compareToMethod.getBody()
                .push(0)
                .retInt();
    }

    private static final class PagesIndexComparatorCacheKey
    {
        private final List<Type> sortTypes;
        private final List<Integer> sortChannels;
        private final List<SortOrder> sortOrders;

        private PagesIndexComparatorCacheKey(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
        {
            this.sortTypes = ImmutableList.copyOf(sortTypes);
            this.sortChannels = ImmutableList.copyOf(sortChannels);
            this.sortOrders = ImmutableList.copyOf(sortOrders);
            checkArgument(sortTypes.size() == sortChannels.size(), "sortTypes and sortChannels must be the same size");
            checkArgument(sortTypes.size() == sortOrders.size(), "sortTypes and sortOrders must be the same size");
        }

        public List<Type> getSortTypes()
        {
            return sortTypes;
        }

        public List<Integer> getSortChannels()
        {
            return sortChannels;
        }

        public List<SortOrder> getSortOrders()
        {
            return sortOrders;
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(sortTypes, sortChannels, sortOrders);
        }

        @Override
        public boolean equals(Object obj)
        {
            if (this == obj) {
                return true;
            }
            if (obj == null || getClass() != obj.getClass()) {
                return false;
            }
            PagesIndexComparatorCacheKey other = (PagesIndexComparatorCacheKey) obj;
            return Objects.equals(this.sortTypes, other.sortTypes) &&
                    Objects.equals(this.sortChannels, other.sortChannels) &&
                    Objects.equals(this.sortOrders, other.sortOrders);
        }
    }
}
