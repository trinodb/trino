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
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigSecuritySensitive;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxDataSize;
import io.airlift.units.MinDataSize;
import io.airlift.units.MinDuration;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;

import java.util.List;
import java.util.Optional;

import static java.util.Base64.getDecoder;

public class LocalBlobCacheConfig
{
    static final String CACHE_DIRECTORIES = "fs.cache.directories";
    private static final String CACHE_MAX_SIZES = "fs.cache.max-sizes";
    private static final String CACHE_MAX_PERCENTAGES = "fs.cache.max-disk-usage-percentages";

    private List<String> cacheDirectories = ImmutableList.of();
    private List<DataSize> maxCacheSizes = ImmutableList.of();
    private List<Integer> maxCacheDiskUsagePercentages = ImmutableList.of();
    private Duration cacheTtl = Duration.valueOf("7d");
    private DataSize cachePageSize = DataSize.valueOf("1MB");
    private int maxMappedPages;
    private int maxIdleFileChannels;
    private PageProtectionMode pageProtection = PageProtectionMode.NONE;
    private Optional<SecretKey> encryptionKey = Optional.empty();

    @NotEmpty
    public List<String> getCacheDirectories()
    {
        return cacheDirectories;
    }

    @Config(CACHE_DIRECTORIES)
    @ConfigDescription("Base directory to cache data. Use a comma-separated list to cache data in multiple directories.")
    public LocalBlobCacheConfig setCacheDirectories(List<String> cacheDirectories)
    {
        this.cacheDirectories = ImmutableList.copyOf(cacheDirectories);
        return this;
    }

    public List<@MinDataSize("1B") DataSize> getMaxCacheSizes()
    {
        return maxCacheSizes;
    }

    @Config(CACHE_MAX_SIZES)
    @ConfigDescription("The maximum cache size for a cache directory. Use a comma-separated list of sizes to specify allowed maximum values for each directory.")
    public LocalBlobCacheConfig setMaxCacheSizes(List<DataSize> maxCacheSizes)
    {
        this.maxCacheSizes = ImmutableList.copyOf(maxCacheSizes);
        return this;
    }

    public List<@Min(1) @Max(100) Integer> getMaxCacheDiskUsagePercentages()
    {
        return maxCacheDiskUsagePercentages;
    }

    @Config(CACHE_MAX_PERCENTAGES)
    @ConfigDescription("The maximum percentage (1-100) of total disk size the cache can use. Use a comma-separated list of percentage values if supplying several cache directories.")
    public LocalBlobCacheConfig setMaxCacheDiskUsagePercentages(List<Integer> maxCacheDiskUsagePercentages)
    {
        this.maxCacheDiskUsagePercentages = ImmutableList.copyOf(maxCacheDiskUsagePercentages);
        return this;
    }

    @NotNull
    @MinDuration("0s")
    public Duration getCacheTtl()
    {
        return cacheTtl;
    }

    @Config("fs.cache.ttl")
    @ConfigDescription("Duration to keep files in the cache prior to eviction, or 0s to turn off caching")
    public LocalBlobCacheConfig setCacheTtl(Duration cacheTtl)
    {
        this.cacheTtl = cacheTtl;
        return this;
    }

    @NotNull
    @MaxDataSize("15MB")
    @MinDataSize("64kB")
    public DataSize getCachePageSize()
    {
        return cachePageSize;
    }

    @Config("fs.cache.page-size")
    @ConfigDescription("Page size for cache")
    public LocalBlobCacheConfig setCachePageSize(DataSize cachePageSize)
    {
        this.cachePageSize = cachePageSize;
        return this;
    }

    @Min(0)
    @Max(65536)
    public int getMaxMappedPages()
    {
        return maxMappedPages;
    }

    @Config("fs.cache.max-mapped-pages")
    @ConfigDescription("Maximum number of unencrypted pages to keep memory mapped per directory, or zero to disable mapping")
    public LocalBlobCacheConfig setMaxMappedPages(int maxMappedPages)
    {
        this.maxMappedPages = maxMappedPages;
        return this;
    }

    @Min(0)
    public int getMaxIdleFileChannels()
    {
        return maxIdleFileChannels;
    }

    @Config("fs.cache.max-idle-file-channels")
    @ConfigDescription("Maximum number of idle page file channels to keep open per cache directory, or zero to disable reuse")
    public LocalBlobCacheConfig setMaxIdleFileChannels(int maxIdleFileChannels)
    {
        this.maxIdleFileChannels = maxIdleFileChannels;
        return this;
    }

    @NotNull
    public PageProtectionMode getPageProtection()
    {
        return pageProtection;
    }

    @Config("fs.cache.page-protection")
    @ConfigDescription("Protection of cached data on disk: NONE, CHECKSUM, or ENCRYPTED")
    public LocalBlobCacheConfig setPageProtection(PageProtectionMode pageProtection)
    {
        this.pageProtection = pageProtection;
        return this;
    }

    @NotNull
    public Optional<SecretKey> getEncryptionKey()
    {
        return encryptionKey;
    }

    @Config("fs.cache.encryption-key")
    @ConfigDescription("256 bit, base64-encoded secret key used to encrypt cached data. Without it, encrypted data can not be used after a restart.")
    @ConfigSecuritySensitive
    public LocalBlobCacheConfig setEncryptionKey(String encryptionKey)
    {
        this.encryptionKey = Optional.ofNullable(encryptionKey)
                .map(key -> new SecretKeySpec(getDecoder().decode(key), "AES"));
        return this;
    }

    @AssertTrue(message = "Either " + CACHE_MAX_SIZES + " or " + CACHE_MAX_PERCENTAGES + " must be specified, but not both")
    public boolean isExactlyOneLimitSpecified()
    {
        return maxCacheSizes.isEmpty() ^ maxCacheDiskUsagePercentages.isEmpty();
    }

    @AssertTrue(message = CACHE_MAX_SIZES + " must have one value for each of " + CACHE_DIRECTORIES)
    public boolean isMaxCacheSizeSpecifiedForEveryDirectory()
    {
        return maxCacheSizes.isEmpty() || maxCacheSizes.size() == cacheDirectories.size();
    }

    @AssertTrue(message = CACHE_MAX_PERCENTAGES + " must have one value for each of " + CACHE_DIRECTORIES)
    public boolean isMaxCacheDiskUsagePercentageSpecifiedForEveryDirectory()
    {
        return maxCacheDiskUsagePercentages.isEmpty() || maxCacheDiskUsagePercentages.size() == cacheDirectories.size();
    }

    @AssertTrue(message = "fs.cache.encryption-key must be 256 bits long")
    public boolean isEncryptionKeyAes256()
    {
        return encryptionKey.isEmpty() || encryptionKey.get().getEncoded().length == EncryptionProtection.KEY_SIZE;
    }

    @AssertTrue(message = "fs.cache.encryption-key can only be used when fs.cache.page-protection is ENCRYPTED")
    public boolean isEncryptionKeyUsed()
    {
        return encryptionKey.isEmpty() || pageProtection == PageProtectionMode.ENCRYPTED;
    }
}
