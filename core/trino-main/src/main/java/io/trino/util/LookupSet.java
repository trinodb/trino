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
package io.trino.util;

import com.google.common.collect.ImmutableCollection;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.Immutable;

import java.util.Collection;

/// Supports repeated membership tests without building a hash table for short lists.
/// The threshold trades off the cost of hashing against scanning the input.
@Immutable(containerOf = "T")
public final class LookupSet<T>
{
    static final int LINEAR_SCAN_THRESHOLD = 8;

    private final ImmutableCollection<T> elements;

    private LookupSet(ImmutableCollection<T> elements)
    {
        this.elements = elements;
    }

    public static <T> LookupSet<T> copyOf(Collection<? extends T> elements)
    {
        if (elements.size() <= LINEAR_SCAN_THRESHOLD && !(elements instanceof ImmutableSet<?>)) {
            return new LookupSet<>(ImmutableList.copyOf(elements));
        }
        return new LookupSet<>(ImmutableSet.copyOf(elements));
    }

    public boolean contains(T element)
    {
        return elements.contains(element);
    }
}
