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
package io.trino.plugin.datasketches.state;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.array.IntBigArray;
import io.trino.array.LongBigArray;
import io.trino.array.ObjectBigArray;
import io.trino.spi.function.AccumulatorStateFactory;
import io.trino.spi.function.GroupedAccumulatorState;
import org.apache.datasketches.theta.ThetaSetOperation;
import org.apache.datasketches.theta.ThetaSketch;
import org.apache.datasketches.theta.ThetaUnion;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.plugin.datasketches.theta.ThetaSketches.wrapSketch;

public class SketchStateFactory
        implements AccumulatorStateFactory<SketchState>
{
    @Override
    public SketchState createSingleState()
    {
        return new SingleSketchState();
    }

    @Override
    public SketchState createGroupedState()
    {
        return new GroupedSketchState();
    }

    public static class GroupedSketchState
            implements GroupedAccumulatorState, SketchState
    {
        private static final long INSTANCE_SIZE = instanceSize(GroupedSketchState.class);
        private final IntBigArray nominalEntries = new IntBigArray();
        private final LongBigArray seeds = new LongBigArray();
        private final ObjectBigArray<ThetaUnion> unions = new ObjectBigArray<>();
        private long groupId;
        private long totalUnionSize;

        @Override
        public void ensureCapacity(int size)
        {
            nominalEntries.ensureCapacity(size);
            seeds.ensureCapacity(size);
            unions.ensureCapacity(size);
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE + totalUnionSize + nominalEntries.sizeOf() + seeds.sizeOf() + unions.sizeOf();
        }

        @Override
        public boolean hasSketch()
        {
            return getUnion() != null;
        }

        @Override
        public Slice getSketch()
        {
            ThetaUnion union = getUnion();
            if (union == null) {
                return null;
            }
            return Slices.wrappedBuffer(union.getResult().toByteArray());
        }

        @Override
        public int getNominalEntries()
        {
            return nominalEntries.get(groupId);
        }

        @Override
        public long getSeed()
        {
            return seeds.get(groupId);
        }

        public ThetaUnion getUnion()
        {
            return unions.get(groupId);
        }

        @Override
        public void setGroupId(int groupId)
        {
            this.groupId = groupId;
        }

        @Override
        public void setNominalEntries(int value)
        {
            nominalEntries.set(groupId, value);
        }

        @Override
        public void setSeed(long value)
        {
            seeds.set(groupId, value);
        }

        @Override
        public void addSketch(Slice value)
        {
            if (value == null) {
                return;
            }

            addSketchToUnion(value, getNominalEntries());
        }

        @Override
        public void setSketch(Slice value)
        {
            ThetaUnion previousUnion = getUnion();
            if (previousUnion != null) {
                totalUnionSize -= previousUnion.getCurrentBytes();
                unions.set(groupId, null);
            }
            addSketch(value);
        }

        @Override
        public void merge(SketchState otherState)
        {
            if (!otherState.hasSketch()) {
                return;
            }
            addSketchToUnion(otherState.getSketch(), otherState.getNominalEntries());
        }

        private void addSketchToUnion(Slice value, int nominalEntries)
        {
            checkState(value != null, "sketch is null");
            checkState(nominalEntries > 0, "nominalEntries is not set");
            long seed = getSeed();
            ThetaSketch sketch = wrapSketch(value, seed);
            ThetaUnion groupedUnion = getUnion();
            int previousSize = groupedUnion == null ? 0 : groupedUnion.getCurrentBytes();
            if (groupedUnion == null) {
                groupedUnion = ThetaSetOperation.builder()
                        .setSeed(seed)
                        .setNominalEntries(nominalEntries)
                        .buildUnion();
                groupedUnion.union(sketch);
                unions.set(groupId, groupedUnion);
            }
            else {
                groupedUnion.union(sketch);
            }
            updateMemoryUsage(groupedUnion, previousSize);
        }

        private void updateMemoryUsage(ThetaUnion union, int previousSize)
        {
            int newSize = union.getCurrentBytes();
            totalUnionSize += newSize - previousSize;
        }
    }

    public static class SingleSketchState
            implements SketchState
    {
        private static final long INSTANCE_SIZE = instanceSize(SingleSketchState.class);
        private ThetaUnion union;
        private int nominalEntries;
        private long seed;

        @Override
        public boolean hasSketch()
        {
            return union != null;
        }

        @Override
        public Slice getSketch()
        {
            if (union == null) {
                return null;
            }
            ThetaSketch result = union.getResult();
            return Slices.wrappedBuffer(result.toByteArray());
        }

        @Override
        public int getNominalEntries()
        {
            return nominalEntries;
        }

        @Override
        public long getSeed()
        {
            return seed;
        }

        @Override
        public void addSketch(Slice value)
        {
            if (value == null) {
                return;
            }

            checkState(nominalEntries > 0, "nominalEntries is not set");
            addSketchToUnion(value, nominalEntries);
        }

        @Override
        public void setSketch(Slice value)
        {
            union = null;
            addSketch(value);
        }

        @Override
        public void setNominalEntries(int value)
        {
            nominalEntries = value;
        }

        @Override
        public void setSeed(long value)
        {
            seed = value;
        }

        @Override
        public long getEstimatedSize()
        {
            int sketchSize = union == null ? 0 : union.getCurrentBytes();
            return INSTANCE_SIZE + sketchSize;
        }

        @Override
        public void merge(SketchState otherState)
        {
            if (!otherState.hasSketch()) {
                return;
            }

            addSketchToUnion(otherState.getSketch(), otherState.getNominalEntries());
        }

        private void addSketchToUnion(Slice value, int nominalEntries)
        {
            checkState(value != null, "sketch is null");
            checkState(nominalEntries > 0, "nominalEntries is not set");
            ThetaSketch sketch = wrapSketch(value, seed);
            if (union == null) {
                union = ThetaSetOperation.builder()
                        .setSeed(seed)
                        .setNominalEntries(nominalEntries)
                        .buildUnion();
                union.union(sketch);
                return;
            }
            union.union(sketch);
        }
    }
}
