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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.SizeOf;

import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static java.util.stream.Collectors.joining;

/// A field of a variant column, such as `v['a']['b']`.
///
/// @param fieldNames the names of the nested object fields, which are case-sensitive
public record VariantPath(List<String> fieldNames)
{
    private static final int INSTANCE_SIZE = instanceSize(VariantPath.class);

    public VariantPath
    {
        fieldNames = ImmutableList.copyOf(fieldNames);
        checkArgument(!fieldNames.isEmpty(), "fieldNames is empty");
    }

    /// Returns the paths that are not inside another one.
    static Set<VariantPath> removeNestedPaths(Collection<VariantPath> paths)
    {
        Set<List<String>> names = paths.stream()
                .map(VariantPath::fieldNames)
                .collect(toImmutableSet());
        return paths.stream()
                .filter(path -> IntStream.range(1, path.fieldNames.size())
                        .noneMatch(length -> names.contains(path.fieldNames.subList(0, length))))
                .collect(toImmutableSet());
    }

    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + estimatedSizeOf(fieldNames, SizeOf::estimatedSizeOf);
    }

    /// Returns the subscripts of the path in SQL, such as `['a']['b']`.
    @Override
    public String toString()
    {
        return fieldNames.stream()
                .map(name -> "['" + name.replace("'", "''") + "']")
                .collect(joining());
    }
}
