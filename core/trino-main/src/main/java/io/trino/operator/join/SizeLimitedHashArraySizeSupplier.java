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
package io.trino.operator.join;

import io.trino.operator.HashArraySizeSupplier;
import io.trino.spi.TrinoException;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.util.Objects.requireNonNull;

/**
 * Reports a hash table that would be too large as a query failure. It is public because JoinCompiler loads the
 * copies of {@link JoinHashSupplier} that use it in class loaders of their own.
 */
public record SizeLimitedHashArraySizeSupplier(HashArraySizeSupplier delegate)
        implements HashArraySizeSupplier
{
    public SizeLimitedHashArraySizeSupplier
    {
        requireNonNull(delegate, "delegate is null");
    }

    @Override
    public int getHashArraySize(int expectedCount)
    {
        try {
            return delegate.getHashArraySize(expectedCount);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to determine hash table size: " + e.getMessage(), e);
        }
    }
}
