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
package io.trino.plugin.deltalake;

import com.google.common.collect.ImmutableMap;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;

/**
 * Delta Lake connector smoke test exercising Hive metastore and MinIO storage with local file system caching.
 */
public class TestDeltaLakeLocalCacheFlociAndHmsConnectorSmokeTest
        extends TestDeltaLakeFlociAndHmsConnectorSmokeTest
{
    @Override
    protected Map<String, String> deltaStorageConfiguration()
    {
        return ImmutableMap.<String, String>builder()
                .putAll(super.deltaStorageConfiguration())
                .put("fs.cache.enabled", "true")
                .buildOrThrow();
    }

    @Override
    protected Optional<Map<String, String>> getBlobCacheProperties()
    {
        Path cacheDirectory;
        try {
            cacheDirectory = Files.createTempDirectory("cache");
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        // Registered before the query runner, so it runs after the query runner is closed
        closeAfterClass(() -> deleteRecursively(cacheDirectory, ALLOW_INSECURE));
        return Optional.of(ImmutableMap.<String, String>builder()
                .put("fs.cache.directories", cacheDirectory.toAbsolutePath().toString())
                .put("fs.cache.max-sizes", "100MB")
                .buildOrThrow());
    }
}
