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
package io.trino.plugin.duckdb;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.Duration;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestDuckDbJdbcConfig
{
    @Test
    void testDefaults()
    {
        DuckDbJdbcConfig defaults = recordDefaults(DuckDbJdbcConfig.class);
        defaults.setAdditionalAllowedUrlOptions(ImmutableSet.of());
        defaults.setConnectionUrl(null);
        defaults.setJdbcTypesMappedToVarchar(ImmutableSet.of());
        defaults.setMetadataCacheTtl(new Duration(0, SECONDS));
        defaults.setSchemaNamesCacheTtl(null);
        defaults.setTableNamesCacheTtl(null);
        defaults.setStatisticsCacheTtl(null);
        defaults.setCacheMissing(false);
        defaults.setCacheMaximumSize(10000);
        assertRecordedDefaults(defaults);
    }

    @Test
    void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("duckdb.connection-url.additional-allowed-options", "preserve_insertion_order,default_order")
                .put("connection-url", "jdbc:duckdb:/tmp/test.db")
                .put("jdbc-types-mapped-to-varchar", "mytype")
                .put("metadata.cache-ttl", "1s")
                .put("metadata.schemas.cache-ttl", "2s")
                .put("metadata.tables.cache-ttl", "3s")
                .put("metadata.statistics.cache-ttl", "7s")
                .put("metadata.cache-missing", "true")
                .put("metadata.cache-maximum-size", "5000")
                .buildOrThrow();

        DuckDbJdbcConfig expected = new DuckDbJdbcConfig()
                .setAdditionalAllowedUrlOptions(ImmutableSet.of("preserve_insertion_order", "default_order"));
        expected.setConnectionUrl("jdbc:duckdb:/tmp/test.db");
        expected.setJdbcTypesMappedToVarchar(ImmutableSet.of("mytype"));
        expected.setMetadataCacheTtl(new Duration(1, SECONDS));
        expected.setSchemaNamesCacheTtl(new Duration(2, SECONDS));
        expected.setTableNamesCacheTtl(new Duration(3, SECONDS));
        expected.setStatisticsCacheTtl(new Duration(7, SECONDS));
        expected.setCacheMissing(true);
        expected.setCacheMaximumSize(5000);

        assertFullMapping(properties, expected);
    }

    @Test
    void testDisallowedOptionsRejected()
    {
        assertUrlRejected("jdbc:duckdb:;preserve_insertion_order=false");
        assertUrlRejected("jdbc:duckdb:;enable_external_access=true");
        assertUrlRejected("jdbc:duckdb:;secret_directory=/");
        // Grants file access despite enable_external_access=false
        assertUrlRejected("jdbc:duckdb:/data/test.db;temp_directory=/");
        assertUrlRejected("jdbc:duckdb:;jdbc_ignore_unsupported_options=true");
        assertUrlRejected("jdbc:duckdb:;access_mode=READ_ONLY;threads=1;temp_directory=/");
        assertUrlRejected("jdbc:duckdb:; temp_directory = / ");
        assertUrlRejected("jdbc:duckdb:;\u0000temp_directory=/");
        // An entry without a value is still rejected
        assertUrlRejected("jdbc:duckdb:;temp_directory");
    }

    @Test
    void testAllowedOptions()
    {
        assertValidates(config("jdbc:duckdb:"));
        assertValidates(config("jdbc:duckdb:/tmp/test.db"));
        assertValidates(config("jdbc:duckdb:/tmp/test.db;access_mode=READ_ONLY"));
        assertValidates(config("jdbc:duckdb:/tmp/test.db; ACCESS_MODE = READ_ONLY ;duckdb.read_only=true"));
        assertValidates(config("jdbc:duckdb:/tmp/test.db;threads=4; Memory_Limit = 8GB "));
        // The driver ignores entries that are empty after String.trim
        assertValidates(config("jdbc:duckdb:/tmp/test.db;"));
        assertValidates(config("jdbc:duckdb:;; ;\u0000"));
    }

    @Test
    void testAdditionalAllowedOptions()
    {
        assertValidates(config("jdbc:duckdb:;preserve_insertion_order=false; Default_Order = DESC;threads=4", ImmutableSet.of(" PRESERVE_INSERTION_ORDER ", "default_order")));
        assertFailsValidation(
                config("jdbc:duckdb:;preserve_insertion_order=false;temp_directory=/", ImmutableSet.of("preserve_insertion_order")),
                "urlWithAllowedOptionsOnly",
                "connection-url can only set the DuckDB options access_mode, duckdb.read_only, threads, memory_limit, and those in duckdb.connection-url.additional-allowed-options",
                AssertTrue.class);
        assertThat(new DuckDbJdbcConfig().setAdditionalAllowedUrlOptions(ImmutableSet.of(" Preserve_Insertion_Order ")).getAdditionalAllowedUrlOptions())
                .containsExactly("preserve_insertion_order");
    }

    @Test
    void testMissingUrl()
    {
        // Only @NotNull reports a missing connection-url
        assertFailsValidation(config(null), "connectionUrl", "must not be null", NotNull.class);
    }

    private static void assertUrlRejected(String url)
    {
        assertFailsValidation(
                config(url),
                "urlWithAllowedOptionsOnly",
                "connection-url can only set the DuckDB options access_mode, duckdb.read_only, threads, memory_limit, and those in duckdb.connection-url.additional-allowed-options",
                AssertTrue.class);
    }

    private static DuckDbJdbcConfig config(String url)
    {
        return config(url, ImmutableSet.of());
    }

    private static DuckDbJdbcConfig config(String url, Set<String> additionalAllowedOptions)
    {
        DuckDbJdbcConfig config = new DuckDbJdbcConfig().setAdditionalAllowedUrlOptions(additionalAllowedOptions);
        config.setConnectionUrl(url);
        return config;
    }
}
