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
package io.trino.blob.cache.local;

import com.google.common.collect.ImmutableMap;
import io.trino.spi.Plugin;
import io.trino.spi.cache.BlobCacheManager;
import io.trino.spi.cache.BlobCacheManagerFactory;
import io.trino.spi.cache.CacheManagerContext;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.trino.blob.cache.local.LocalBlobCacheConfig.CACHE_DIRECTORIES;

/**
 * Gives every server its own subdirectory of the configured cache directory. A query runner
 * configures all of its servers the same way, but a cache directory can only be used by one server.
 */
public class TestingLocalBlobCachePlugin
        implements Plugin
{
    @Override
    public Iterable<BlobCacheManagerFactory> getBlobCacheManagerFactories()
    {
        return List.of(new LocalBlobCacheManagerFactory()
        {
            @Override
            public BlobCacheManager create(Map<String, String> config, CacheManagerContext context)
            {
                Path directory = Path.of(config.get(CACHE_DIRECTORIES)).resolve(UUID.randomUUID().toString());
                return super.create(
                        ImmutableMap.<String, String>builder()
                                .putAll(config)
                                .put(CACHE_DIRECTORIES, directory.toString())
                                .buildKeepingLast(),
                        context);
            }
        });
    }
}
