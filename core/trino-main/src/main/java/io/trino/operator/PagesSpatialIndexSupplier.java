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
package io.trino.operator;

import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.geospatial.Rectangle;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate;
import io.trino.operator.SpatialRTreeBuilder.SpatialRTree;
import io.trino.spi.block.Block;
import io.trino.sql.gen.JoinFilterFunctionCompiler;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;
import jakarta.annotation.Nullable;
import org.locationtech.jts.index.strtree.AbstractNode;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.function.Supplier;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.operator.PagesSpatialIndex.EMPTY_INDEX;
import static java.util.Objects.requireNonNull;

public class PagesSpatialIndexSupplier
        implements Supplier<PagesSpatialIndex>
{
    private static final int INSTANCE_SIZE = instanceSize(PagesSpatialIndexSupplier.class);

    private final Session session;
    private final LongArrayList addresses;
    private final List<Integer> outputChannels;
    private final List<ObjectArrayList<Block>> channels;
    private final OptionalInt radiusChannel;
    private final OptionalDouble constantRadius;
    private final SpatialPredicate spatialPredicate;
    private final Optional<JoinFilterFunctionCompiler.JoinFilterFunctionFactory> filterFunctionFactory;
    @Nullable
    private final AbstractNode rtreeRoot;
    private final SpatialIndexSridState sridState;
    private final Map<Integer, Rectangle> partitions;
    private final LocalMemoryContext pointLocatorMemoryContext;
    private final long memorySizeInBytes;

    public PagesSpatialIndexSupplier(
            Session session,
            LongArrayList addresses,
            List<Integer> outputChannels,
            List<ObjectArrayList<Block>> channels,
            SpatialRTree rtree,
            OptionalInt radiusChannel,
            OptionalDouble constantRadius,
            SpatialPredicate spatialPredicate,
            Optional<JoinFilterFunctionCompiler.JoinFilterFunctionFactory> filterFunctionFactory,
            Map<Integer, Rectangle> partitions,
            LocalMemoryContext pointLocatorMemoryContext)
    {
        this.session = session;
        this.addresses = addresses;
        this.outputChannels = outputChannels;
        this.channels = channels;
        this.spatialPredicate = spatialPredicate;
        this.filterFunctionFactory = filterFunctionFactory;
        this.partitions = partitions;
        this.pointLocatorMemoryContext = requireNonNull(pointLocatorMemoryContext, "pointLocatorMemoryContext is null");

        this.rtreeRoot = rtree.root();
        this.sridState = rtree.sridState();
        this.radiusChannel = radiusChannel;
        this.constantRadius = constantRadius;
        this.memorySizeInBytes = INSTANCE_SIZE + rtree.sizeInBytes();
    }

    // doesn't include memory used by channels and addresses which are shared with PagesIndex
    public DataSize getEstimatedSize()
    {
        return DataSize.ofBytes(memorySizeInBytes);
    }

    @Override
    public PagesSpatialIndex get()
    {
        if (rtreeRoot == null) {
            return EMPTY_INDEX;
        }
        return new PagesRTreeIndex(session, addresses, outputChannels, channels, rtreeRoot, sridState, radiusChannel, constantRadius, spatialPredicate, filterFunctionFactory, partitions, pointLocatorMemoryContext);
    }
}
