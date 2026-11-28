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
package io.trino.parquet.cache;

import io.trino.parquet.metadata.ParquetMetadata;

import java.io.IOException;

/**
 * Cache of parsed Parquet footers. Only use it for files that are never
 * modified in place, because entries are identified by location and size.
 * Cached metadata is shared between readers, so it must not be used for
 * encrypted files, whose metadata carries per-reader decryption state.
 */
public interface ParquetMetadataCache
{
    ParquetMetadata get(ParquetFooterCacheKey key, ParquetMetadataLoader loader)
            throws IOException;

    static ParquetMetadataCache noop()
    {
        return (_, loader) -> loader.load();
    }

    @FunctionalInterface
    interface ParquetMetadataLoader
    {
        ParquetMetadata load()
                throws IOException;
    }
}
