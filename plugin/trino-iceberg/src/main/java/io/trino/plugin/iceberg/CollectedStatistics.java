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

import com.google.common.collect.ImmutableMap;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static java.util.Objects.requireNonNull;

public record CollectedStatistics(Map<Integer, NdvSketch> ndvSketches)
{
    public CollectedStatistics
    {
        ndvSketches = ImmutableMap.copyOf(requireNonNull(ndvSketches, "ndvSketches is null"));
        Set<NdvSketchAlgorithm> algorithms = ndvSketches.values().stream()
                .map(NdvSketch::algorithm)
                .collect(toImmutableSet());
        checkArgument(algorithms.size() <= 1, "NDV sketches must use a single algorithm: %s", algorithms);
    }

    public Optional<NdvSketchAlgorithm> ndvSketchAlgorithm()
    {
        return ndvSketches.values().stream()
                .map(NdvSketch::algorithm)
                .findFirst();
    }
}
