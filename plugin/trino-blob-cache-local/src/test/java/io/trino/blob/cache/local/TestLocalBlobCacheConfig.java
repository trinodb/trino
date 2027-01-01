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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import jakarta.validation.constraints.AssertTrue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.blob.cache.local.PageProtectionMode.CHECKSUM;
import static io.trino.blob.cache.local.PageProtectionMode.ENCRYPTED;
import static io.trino.blob.cache.local.PageProtectionMode.NONE;
import static org.assertj.core.api.Assertions.assertThat;

final class TestLocalBlobCacheConfig
{
    private static final String KEY = Base64.getEncoder().encodeToString(new byte[32]);

    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(LocalBlobCacheConfig.class)
                .setCacheDirectories(ImmutableList.of())
                .setMaxCacheSizes(ImmutableList.of())
                .setMaxCacheDiskUsagePercentages(ImmutableList.of())
                .setCacheTtl(Duration.valueOf("7d"))
                .setCachePageSize(DataSize.valueOf("1MB"))
                .setMaxMappedPages(0)
                .setMaxIdleFileChannels(0)
                .setPageProtection(NONE)
                .setEncryptionKey(null));
    }

    @Test
    void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("fs.cache.directories", "/cache1,/cache2")
                .put("fs.cache.max-sizes", "1GB,2GB")
                .put("fs.cache.ttl", "1d")
                .put("fs.cache.page-size", "7MB")
                .put("fs.cache.max-mapped-pages", "1024")
                .put("fs.cache.max-idle-file-channels", "32")
                .put("fs.cache.page-protection", "ENCRYPTED")
                .put("fs.cache.encryption-key", KEY)
                .buildOrThrow();

        LocalBlobCacheConfig expected = new LocalBlobCacheConfig()
                .setCacheDirectories(ImmutableList.of("/cache1", "/cache2"))
                .setMaxCacheSizes(ImmutableList.of(DataSize.valueOf("1GB"), DataSize.valueOf("2GB")))
                .setCacheTtl(Duration.valueOf("1d"))
                .setCachePageSize(DataSize.valueOf("7MB"))
                .setMaxMappedPages(1024)
                .setMaxIdleFileChannels(32)
                .setPageProtection(ENCRYPTED)
                .setEncryptionKey(KEY);

        assertFullMapping(properties, expected, ImmutableSet.of("fs.cache.max-disk-usage-percentages"));
    }

    @Test
    void testMaxDiskUsagePercentagesExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.of(
                "fs.cache.directories", "/cache1,/cache2",
                "fs.cache.max-disk-usage-percentages", "50,60");

        LocalBlobCacheConfig expected = new LocalBlobCacheConfig()
                .setCacheDirectories(ImmutableList.of("/cache1", "/cache2"))
                .setMaxCacheDiskUsagePercentages(ImmutableList.of(50, 60));

        assertFullMapping(properties, expected, ImmutableSet.of(
                "fs.cache.max-sizes",
                "fs.cache.ttl",
                "fs.cache.page-size",
                "fs.cache.max-mapped-pages",
                "fs.cache.max-idle-file-channels",
                "fs.cache.page-protection",
                "fs.cache.encryption-key"));
    }

    @Test
    void testEncryptionKey()
    {
        assertValidates(new LocalBlobCacheConfig()
                .setCacheDirectories(ImmutableList.of("/cache"))
                .setMaxCacheSizes(ImmutableList.of(DataSize.valueOf("1GB")))
                .setPageProtection(ENCRYPTED));
        assertFailsValidation(
                new LocalBlobCacheConfig().setPageProtection(ENCRYPTED).setEncryptionKey(Base64.getEncoder().encodeToString(new byte[16])),
                "encryptionKeyAes256",
                "fs.cache.encryption-key must be 256 bits long",
                AssertTrue.class);
        assertFailsValidation(
                new LocalBlobCacheConfig().setPageProtection(CHECKSUM).setEncryptionKey(KEY),
                "encryptionKeyUsed",
                "fs.cache.encryption-key can only be used when fs.cache.page-protection is ENCRYPTED",
                AssertTrue.class);
    }

    @Test
    void testLimitsMustMatchDirectories()
    {
        List<DataSize> oneSize = ImmutableList.of(DataSize.valueOf("1GB"));
        List<DataSize> twoSizes = ImmutableList.of(DataSize.valueOf("1GB"), DataSize.valueOf("2GB"));
        String exactlyOneLimit = "Either fs.cache.max-sizes or fs.cache.max-disk-usage-percentages must be specified, but not both";
        assertInvalidLimits(ImmutableList.of(), ImmutableList.of(), "exactlyOneLimitSpecified", exactlyOneLimit);
        assertInvalidLimits(twoSizes, ImmutableList.of(50, 60), "exactlyOneLimitSpecified", exactlyOneLimit);
        assertInvalidLimits(oneSize, ImmutableList.of(), "maxCacheSizeSpecifiedForEveryDirectory", "fs.cache.max-sizes must have one value for each of fs.cache.directories");
        assertInvalidLimits(ImmutableList.of(), ImmutableList.of(50), "maxCacheDiskUsagePercentageSpecifiedForEveryDirectory", "fs.cache.max-disk-usage-percentages must have one value for each of fs.cache.directories");
    }

    private static void assertInvalidLimits(List<DataSize> maxSizes, List<Integer> maxPercentages, String field, String message)
    {
        assertFailsValidation(
                new LocalBlobCacheConfig()
                        .setCacheDirectories(ImmutableList.of("/cache1", "/cache2"))
                        .setMaxCacheSizes(maxSizes)
                        .setMaxCacheDiskUsagePercentages(maxPercentages),
                field,
                message,
                AssertTrue.class);
    }

    @Test
    void testMaxDiskUsagePercentage(@TempDir Path directory)
            throws Exception
    {
        LocalBlobCache cache = new LocalBlobCache(noopTracer(), new LocalBlobCacheConfig()
                .setCacheDirectories(ImmutableList.of(directory.toString()))
                .setMaxCacheDiskUsagePercentages(ImmutableList.of(50)));
        assertThat(cache.getMaxCachedBytes()).isBetween(directory.toFile().getTotalSpace() / 2 - 1, directory.toFile().getTotalSpace() / 2 + 1);
        cache.shutdown();
    }
}
