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
package io.trino.plugin.iceberg;

import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.theta.CompactThetaSketch;
import org.apache.datasketches.theta.ThetaSetOperation;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;

import static io.trino.plugin.iceberg.aggregation.IcebergHllSketchForStats.union;
import static java.util.Objects.requireNonNull;

public sealed interface NdvSketch
        permits NdvSketch.Theta, NdvSketch.Hll
{
    long estimate();

    ByteBuffer serialize();

    NdvSketchAlgorithm algorithm();

    NdvSketch mergeWith(NdvSketch other);

    static NdvSketch deserialize(NdvSketchAlgorithm algorithm, ByteBuffer buffer)
    {
        return switch (algorithm) {
            case THETA -> new Theta(CompactThetaSketch.wrap(MemorySegment.ofBuffer(buffer)));
            case HLL -> new Hll(HllSketch.heapify(MemorySegment.ofBuffer(buffer)));
        };
    }

    record Theta(CompactThetaSketch sketch)
            implements NdvSketch
    {
        public Theta
        {
            requireNonNull(sketch, "sketch is null");
        }

        @SuppressWarnings("NumericCastThatLosesPrecision")
        @Override
        public long estimate()
        {
            return (long) sketch.getEstimate();
        }

        @Override
        public ByteBuffer serialize()
        {
            return ByteBuffer.wrap(sketch.toByteArray());
        }

        @Override
        public NdvSketchAlgorithm algorithm()
        {
            return NdvSketchAlgorithm.THETA;
        }

        @Override
        public NdvSketch mergeWith(NdvSketch other)
        {
            if (!(other instanceof Theta(CompactThetaSketch otherSketch))) {
                throw new IllegalArgumentException("Cannot merge a Theta sketch with " + other.algorithm());
            }
            return new Theta(ThetaSetOperation.builder().buildUnion().union(sketch, otherSketch));
        }
    }

    record Hll(HllSketch sketch)
            implements NdvSketch
    {
        public Hll
        {
            requireNonNull(sketch, "sketch is null");
        }

        @SuppressWarnings("NumericCastThatLosesPrecision")
        @Override
        public long estimate()
        {
            return (long) sketch.getEstimate();
        }

        @Override
        public ByteBuffer serialize()
        {
            return ByteBuffer.wrap(sketch.toCompactByteArray());
        }

        @Override
        public NdvSketchAlgorithm algorithm()
        {
            return NdvSketchAlgorithm.HLL;
        }

        @Override
        public NdvSketch mergeWith(NdvSketch other)
        {
            if (!(other instanceof Hll(HllSketch otherSketch))) {
                throw new IllegalArgumentException("Cannot merge an HLL sketch with " + other.algorithm());
            }
            return new Hll(union(sketch, otherSketch));
        }
    }
}
