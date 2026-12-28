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
package io.trino.plugin.iceberg.cache;

import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.cache.CacheKeyProvider;
import io.trino.spi.cache.CacheKey;

import java.util.Optional;

public class IcebergCacheKeyProvider
        implements CacheKeyProvider
{
    @Override
    public Optional<CacheKey> getCacheKey(TrinoInputFile inputFile)
    {
        String path = inputFile.location().path();
        if (path.endsWith(".trinoSchema") || path.contains("/.trinoPermissions/")) {
            // Needed to avoid caching files from FileHiveMetastore on coordinator during tests
            return Optional.empty();
        }
        // Key by the location's path components (scheme + authority + segments), so that two
        // files with the same path in different buckets/accounts do not collide, and so that a
        // file's key starts with the key of any directory containing it, letting a directory's
        // entries be invalidated on drop or rename. Iceberg data and metadata files are
        // immutable, so the location is a stable identifier.
        return Optional.of(CacheKeyProvider.locationKey(inputFile.location()));
    }

    @Override
    public boolean canRememberLength(TrinoInputFile inputFile)
    {
        // Iceberg data and metadata files are immutable and uniquely named, so a remembered
        // length stays correct for as long as the file exists
        return true;
    }
}
