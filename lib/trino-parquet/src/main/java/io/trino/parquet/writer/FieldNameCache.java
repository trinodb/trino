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
package io.trino.parquet.writer;

import io.airlift.slice.Slice;
import io.trino.spi.variant.Metadata;
import jakarta.annotation.Nullable;

import java.util.Arrays;

import static java.lang.Math.max;

/// Keeps the field names of the last metadata by field id, because reading and hashing a name is slow, and rows that follow
/// each other often have the same metadata.
///
/// All objects of a variant must share one cache, because it has no size limit. The metadata of a row with many different keys
/// can have many more names than each of its objects, so a cache for every object can take far more memory than the row.
final class FieldNameCache
{
    @Nullable
    private Metadata lastMetadata;
    private Slice[] names = new Slice[0];

    public Slice getName(Metadata metadata, int fieldId)
    {
        if (metadata != lastMetadata) {
            if (names.length < metadata.dictionarySize()) {
                names = new Slice[max(metadata.dictionarySize(), names.length * 2)];
            }
            else if (lastMetadata != null) {
                Arrays.fill(names, 0, lastMetadata.dictionarySize(), null);
            }
            lastMetadata = metadata;
        }
        Slice name = names[fieldId];
        if (name == null) {
            name = metadata.get(fieldId);
            names[fieldId] = name;
        }
        return name;
    }
}
