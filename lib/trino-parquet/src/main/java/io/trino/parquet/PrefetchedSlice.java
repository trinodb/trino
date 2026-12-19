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
package io.trino.parquet;

import io.airlift.slice.Slice;

import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public record PrefetchedSlice(long offset, Slice data)
{
    public PrefetchedSlice
    {
        checkArgument(offset >= 0, "offset is negative");
        requireNonNull(data, "data is null");
    }

    public Optional<Slice> slice(long start, int length)
    {
        if (length <= 0 || start < offset) {
            return Optional.empty();
        }
        long relativeStart = start - offset;
        if (relativeStart > data.length() - length) {
            return Optional.empty();
        }
        return Optional.of(data.slice(toIntExact(relativeStart), length));
    }
}
