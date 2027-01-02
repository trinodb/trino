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
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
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

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.operator.SimplePageWithPositionComparator.nullSortKeyPrefix;
import static io.trino.operator.SimplePageWithPositionComparator.sortKeyPrefixXorMask;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

public class OrderingCompiler
{
    private static final Logger log = Logger.get(OrderingCompiler.class);

    private final NonEvictableLoadingCache<PagesIndexComparatorCacheKey, PagesIndexOrdering> pagesIndexOrderings = buildNonEvictableCache(
            CacheBuilder.newBuilder()
                    .recordStats()
                    .maximumSize(1000),
            CacheLoader.from(key -> internalCompilePagesIndexOrdering(key.sortTypes(), key.sortChannels(), key.sortOrders())));

    private final NonEvictableLoadingCache<PagesIndexComparatorCacheKey, PageWithPositionComparator> pageWithPositionComparators = buildNonEvictableCache(
            CacheBuilder.newBuilder()
                    .recordStats()
                    .maximumSize(1000),
            CacheLoader.from(key -> internalCompilePageWithPositionComparator(key.sortTypes(), key.sortChannels(), key.sortOrders())));

    private final NonEvictableLoadingCache<PagesIndexComparatorCacheKey, PageOrdering> pageOrderings = buildNonEvictableCache(
            CacheBuilder.newBuilder()
                    .recordStats()
                    .maximumSize(1000),
            CacheLoader.from(key -> internalCompilePageOrdering(key.sortTypes(), key.sortChannels(), key.sortOrders())));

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
        requireNonNull(sortTypes, "sortTypes is null");
        requireNonNull(sortChannels, "sortChannels is null");
        requireNonNull(sortOrders, "sortOrders is null");
        checkArgument(sortTypes.size() == sortChannels.size(), "sortTypes and sortChannels must be the same size");
        checkArgument(sortTypes.size() == sortOrders.size(), "sortTypes and sortOrders must be the same size");

        PagesIndexComparator comparator;
        try {
            Class<? extends PagesIndexComparator> pagesHashStrategyClass = compilePagesIndexComparator(sortTypes, sortChannels, sortOrders);
            comparator = pagesHashStrategyClass.getDeclaredConstructor().newInstance();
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
        return new PageOrdering(comparator, fillers.build(), decidesTies, plan.decidesTies() && sortChannels.size() == 1);
    }

    @VisibleForTesting
    PageSortKeyPrefixFiller pageSortKeyPrefixFiller(Type sortType, SortKeyPrefixLayout layout)
    {
        MethodHandle operator = getSortKeyPrefixOperator(sortType, layout.sortOrder());
        try {
            return compilePageSortKeyPrefixFiller(operator, layout).getDeclaredConstructor().newInstance();
        }
        catch (Throwable e) {
            log.error(e, "Error compiling page sort key prefix filler for channel %s with order %s", layout.sortChannel(), layout.sortOrder());
            return new InterpretedPageSortKeyPrefixFiller(operator, layout);
        }
    }

    private Class<? extends PageSortKeyPrefixFiller> compilePageSortKeyPrefixFiller(MethodHandle operator, SortKeyPrefixLayout layout)
    {
        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc("PageSortKeyPrefixFiller"))
                .access(PUBLIC, FINAL)
                .addInterface(PageSortKeyPrefixFiller.class);
        classDefinition.defaultConstructor().access(PUBLIC);

        Parameter page = arg("page", Page.class);
        Parameter prefixes = arg("prefixes", long[].class);
        MethodDefinition method = classDefinition.method("fill", void.class, page, prefixes)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();

        Variable block = body.declare("block", page.invoke("getBlock", Block.class, constantInt(layout.sortChannel())));
        Variable positionCount = body.declare("positionCount", page.invoke("getPositionCount", int.class));
        Variable position = body.declare(int.class, "position");

        CodeBlock.Builder loopBody = blockBuilder();
        Variable encodedSubKey = loopBody.declare(long.class, "encodedSubKey");
        loopBody.append(emitEncodedSubKey(operator, layout, block, position, encodedSubKey, null));
        loopBody.append(prefixes.setElement(position, prefixes.getElement(position).bitwiseOr(encodedSubKey)));

        body.append(ForLoop.builder()
                .initialize(position.set(constantInt(0)))
                .condition(position.lessThan(positionCount))
                .update(position.increment())
                .body(loopBody.build())
                .build());
        body.ret();

        return defineHiddenClass(classDefinition.build(), PageSortKeyPrefixFiller.class);
    }

    @VisibleForTesting
    SortKeyPrefixFiller sortKeyPrefixFiller(Type sortType, SortKeyPrefixLayout layout)
    {
        MethodHandle operator = getSortKeyPrefixOperator(sortType, layout.sortOrder());
        try {
            return compileSortKeyPrefixFiller(operator, layout).getDeclaredConstructor().newInstance();
        }
        catch (Throwable e) {
            log.error(e, "Error compiling sort key prefix filler for channel %s with order %s", layout.sortChannel(), layout.sortOrder());
            return new InterpretedSortKeyPrefixFiller(operator, layout);
        }
    }

    private Class<? extends SortKeyPrefixFiller> compileSortKeyPrefixFiller(MethodHandle operator, SortKeyPrefixLayout layout)
    {
        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc("SortKeyPrefixFiller"))
                .access(PUBLIC, FINAL)
                .addInterface(SortKeyPrefixFiller.class);
        classDefinition.defaultConstructor().access(PUBLIC);

        Parameter pagesIndex = arg("pagesIndex", PagesIndex.class);
        Parameter startPosition = arg("startPosition", int.class);
        Parameter endPosition = arg("endPosition", int.class);
        Parameter keys = arg("keys", long[].class);
        Parameter keysOffset = arg("keysOffset", int.class);
        MethodDefinition method = classDefinition.method("fill", boolean.class, pagesIndex, startPosition, endPosition, keys, keysOffset)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();

        Variable valueAddresses = body.declare("valueAddresses", pagesIndex.invoke("getValueAddresses", LongArrayList.class));
        Variable blocks = body.declare("blocks", pagesIndex.invoke("getChannel", ObjectArrayList.class, constantInt(layout.sortChannel())));
        Variable collidingNulls = layout.collideNullsWithValues() ? body.declare("collidingNulls", constantFalse()) : null;
        Variable position = body.declare(int.class, "position");

        CodeBlock.Builder loopBody = blockBuilder();
        Variable pageAddress = loopBody.declare("pageAddress", valueAddresses.invoke("getLong", long.class, position));
        Variable block = loopBody.declare("block", blocks.invoke("get", Object.class, invokeStatic(SyntheticAddress.class, "decodeSliceIndex", int.class, pageAddress)).cast(Block.class));
        Variable blockPosition = loopBody.declare("blockPosition", invokeStatic(SyntheticAddress.class, "decodePosition", int.class, pageAddress));
        Variable encodedSubKey = loopBody.declare(long.class, "encodedSubKey");
        loopBody.append(emitEncodedSubKey(operator, layout, block, blockPosition, encodedSubKey, collidingNulls));
        Variable keyIndex = loopBody.declare("keyIndex", keysOffset.add(position.subtract(startPosition)));
        loopBody.append(keys.setElement(keyIndex, keys.getElement(keyIndex).bitwiseOr(encodedSubKey)));

        body.append(ForLoop.builder()
                .initialize(position.set(startPosition))
                .condition(position.lessThan(endPosition))
                .update(position.increment())
                .body(loopBody.build())
                .build());
        body.ret(collidingNulls != null ? collidingNulls : constantFalse());

        return defineHiddenClass(classDefinition.build(), SortKeyPrefixFiller.class);
    }

    private static IfStatement emitEncodedSubKey(
            MethodHandle operator,
            SortKeyPrefixLayout layout,
            Variable block,
            Variable blockPosition,
            Variable encodedSubKey,
            @Nullable Variable collidingNulls)
    {
        BytecodeExpression encoded = boundMethodHandle(operator).invoke(block, blockPosition);
        if (layout.descending()) {
            encoded = encoded.bitwiseXor(constantLong(-1));
        }
        if (layout.extractShift() != 0) {
            encoded = encoded.shiftRightUnsigned(constantInt(layout.extractShift()));
        }
        if (layout.valueBase() != 0) {
            encoded = constantLong(layout.valueBase()).bitwiseOr(encoded);
        }
        if (layout.shift() != 0) {
            encoded = encoded.shiftLeft(constantInt(layout.shift()));
        }

        IfStatement.Builder ifNull = IfStatement.builder()
                .condition(block.invoke("isNull", boolean.class, blockPosition))
                .otherwise(block(encodedSubKey.set(encoded)));
        if (collidingNulls != null) {
            ifNull.then(blockBuilder()
                    .append(encodedSubKey.set(constantLong(layout.encodeNull())))
                    .append(collidingNulls.set(constantTrue()))
                    .build());
        }
        else {
            ifNull.then(block(encodedSubKey.set(constantLong(layout.encodeNull()))));
        }
        return ifNull.build();
    }

    private Class<? extends PagesIndexComparator> compilePagesIndexComparator(
            List<Type> sortTypes,
            List<Integer> sortChannels,
            List<SortOrder> sortOrders)
    {
        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc("PagesIndexComparator"))
                .access(PUBLIC, FINAL)
                .addInterface(PagesIndexComparator.class);

        classDefinition.defaultConstructor().access(PUBLIC);
        generatePageIndexCompareTo(classDefinition, sortTypes, sortChannels, sortOrders);

        return defineHiddenClass(classDefinition.build(), PagesIndexComparator.class);
    }

    private void generatePageIndexCompareTo(ClassDefinition classDefinition, List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        checkArgument(sortTypes.size() == sortChannels.size(), "sortTypes and sortChannels must be the same size");
        checkArgument(sortTypes.size() == sortOrders.size(), "sortTypes and sortOrders must be the same size");

        Parameter pagesIndex = arg("pagesIndex", PagesIndex.class);
        Parameter leftPosition = arg("leftPosition", int.class);
        Parameter rightPosition = arg("rightPosition", int.class);
        MethodDefinition compareToMethod = classDefinition.method("compareTo", int.class, pagesIndex, leftPosition, rightPosition)
                .access(PUBLIC);
        CodeBlock.Builder body = compareToMethod.body();

        if (sortChannels.isEmpty()) {
            body.ret(constantInt(0));
            return;
        }

        Variable valueAddresses = body.declare("valueAddresses", pagesIndex.invoke("getValueAddresses", LongArrayList.class));
        Variable leftPageAddress = body.declare("leftPageAddress", valueAddresses.invoke("getLong", long.class, leftPosition));
        Variable leftBlockIndex = body.declare("leftBlockIndex", invokeStatic(SyntheticAddress.class, "decodeSliceIndex", int.class, leftPageAddress));
        Variable leftBlockPosition = body.declare("leftBlockPosition", invokeStatic(SyntheticAddress.class, "decodePosition", int.class, leftPageAddress));
        Variable rightPageAddress = body.declare("rightPageAddress", valueAddresses.invoke("getLong", long.class, rightPosition));
        Variable rightBlockIndex = body.declare("rightBlockIndex", invokeStatic(SyntheticAddress.class, "decodeSliceIndex", int.class, rightPageAddress));
        Variable rightBlockPosition = body.declare("rightBlockPosition", invokeStatic(SyntheticAddress.class, "decodePosition", int.class, rightPageAddress));

        for (int i = 0; i < sortChannels.size(); i++) {
            int sortChannel = sortChannels.get(i);
            SortOrder sortOrder = sortOrders.get(i);
            Type sortType = sortTypes.get(i);
            MethodHandle compareBlockValue = getBlockPositionOrderingOperator(sortOrder, sortType);

            BytecodeExpression leftBlock = pagesIndex
                    .invoke("getChannel", ObjectArrayList.class, constantInt(sortChannel))
                    .invoke("get", Object.class, leftBlockIndex)
                    .cast(Block.class);

            BytecodeExpression rightBlock = pagesIndex
                    .invoke("getChannel", ObjectArrayList.class, constantInt(sortChannel))
                    .invoke("get", Object.class, rightBlockIndex)
                    .cast(Block.class);

            appendComparison(body, boundMethodHandle(compareBlockValue).invoke(
                    leftBlock,
                    leftBlockPosition,
                    rightBlock,
                    rightBlockPosition));
        }

        // values are equal
        body.ret(constantInt(0));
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
            comparator = pageWithPositionsComparatorClass.getDeclaredConstructor().newInstance();
        }
        catch (Throwable t) {
            log.error(t, "Error compiling comparator for channels %s with order %s", sortChannels, sortOrders);
            comparator = new SimplePageWithPositionComparator(sortTypes, sortChannels, sortOrders, typeOperators);
        }
        return comparator;
    }

    private Class<? extends PageWithPositionComparator> generatePageWithPositionComparatorClass(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc("PageWithPositionComparator"))
                .access(PUBLIC, FINAL)
                .addInterface(PageWithPositionComparator.class);

        classDefinition.defaultConstructor().access(PUBLIC);

        generateMergeSortCompareTo(classDefinition, sortTypes, sortChannels, sortOrders);
        if (!sortChannels.isEmpty()) {
            generateSortKeyPrefix(classDefinition, sortTypes.getFirst(), sortChannels.getFirst(), sortOrders.getFirst());
        }

        return defineHiddenClass(classDefinition.build(), PageWithPositionComparator.class);
    }

    private void generateSortKeyPrefix(ClassDefinition classDefinition, Type sortType, int sortChannel, SortOrder sortOrder)
    {
        if (!typeOperators.isSortKeyPrefixSupported(sortType)) {
            // the default implementation returns the same prefix for every row
            return;
        }

        MethodHandle prefixOperator = getSortKeyPrefixOperator(sortType, sortOrder);

        Parameter page = arg("page", Page.class);
        Parameter position = arg("position", int.class);
        MethodDefinition sortKeyPrefixMethod = classDefinition.method("sortKeyPrefix", long.class, page, position)
                .access(PUBLIC);
        CodeBlock.Builder body = sortKeyPrefixMethod.body();

        Variable block = body.declare("block", page.invoke("getBlock", Block.class, constantInt(sortChannel)));
        body.append(IfStatement.builder()
                .condition(block.invoke("isNull", boolean.class, position))
                .then(block(constantLong(nullSortKeyPrefix(sortOrder)).ret()))
                .build());
        body.ret(boundMethodHandle(prefixOperator)
                .invoke(block, position)
                .bitwiseXor(constantLong(sortKeyPrefixXorMask(sortOrder))));
    }

    private void generateMergeSortCompareTo(ClassDefinition classDefinition, List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        checkArgument(sortTypes.size() == sortChannels.size(), "sortTypes and sortChannels must be the same size");
        checkArgument(sortTypes.size() == sortOrders.size(), "sortTypes and sortOrders must be the same size");

        Parameter leftPage = arg("leftPage", Page.class);
        Parameter leftPosition = arg("leftPosition", int.class);
        Parameter rightPage = arg("rightPage", Page.class);
        Parameter rightPosition = arg("rightPosition", int.class);
        MethodDefinition compareToMethod = classDefinition.method("compareTo", int.class, leftPage, leftPosition, rightPage, rightPosition)
                .access(PUBLIC);
        CodeBlock.Builder body = compareToMethod.body();

        for (int i = 0; i < sortChannels.size(); i++) {
            int sortChannel = sortChannels.get(i);
            SortOrder sortOrder = sortOrders.get(i);
            Type sortType = sortTypes.get(i);
            MethodHandle compareBlockValue = getBlockPositionOrderingOperator(sortOrder, sortType);

            BytecodeExpression leftBlock = leftPage
                    .invoke("getBlock", Block.class, constantInt(sortChannel));

            BytecodeExpression rightBlock = rightPage
                    .invoke("getBlock", Block.class, constantInt(sortChannel));

            appendComparison(body, boundMethodHandle(compareBlockValue).invoke(
                    leftBlock,
                    leftPosition,
                    rightBlock,
                    rightPosition));
        }

        // values are equal
        body.ret(constantInt(0));
    }

    private static void appendComparison(CodeBlock.Builder body, BytecodeExpression comparisonExpression)
    {
        CodeBlock.Builder comparisonBlock = blockBuilder();
        Variable comparison = comparisonBlock.declare("comparison", comparisonExpression);
        comparisonBlock.append(IfStatement.builder()
                .condition(comparison.notEqual(constantInt(0)))
                .then(block(comparison.ret()))
                .build());
        body.append(comparisonBlock.build());
    }

    private record PagesIndexComparatorCacheKey(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        private PagesIndexComparatorCacheKey
        {
            sortTypes = ImmutableList.copyOf(sortTypes);
            sortChannels = ImmutableList.copyOf(sortChannels);
            sortOrders = ImmutableList.copyOf(sortOrders);
            checkArgument(sortTypes.size() == sortChannels.size(), "sortTypes and sortChannels must be the same size");
            checkArgument(sortTypes.size() == sortOrders.size(), "sortTypes and sortOrders must be the same size");
        }
    }
}
