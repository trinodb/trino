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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableSet;
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import jakarta.validation.constraints.AssertTrue;

import java.util.Set;

import static com.google.common.base.Strings.nullToEmpty;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static java.util.Locale.ENGLISH;

public class DuckDbJdbcConfig
        extends BaseJdbcConfig
{
    // DuckDB options in the URL override the connection properties, and some, such as temp_directory, grant file access
    // despite enable_external_access=false. Only allow options that make the connection read-only or limit its resources,
    // unless the operator allows more.
    static final Set<String> ALLOWED_URL_OPTIONS = ImmutableSet.of("access_mode", "duckdb.read_only", "threads", "memory_limit");

    private Set<String> additionalAllowedUrlOptions = ImmutableSet.of();

    public Set<String> getAdditionalAllowedUrlOptions()
    {
        return additionalAllowedUrlOptions;
    }

    @Config("duckdb.connection-url.additional-allowed-options")
    @ConfigDescription("DuckDB options that connection-url can set in addition to access_mode, duckdb.read_only, threads and memory_limit. Some options, such as temp_directory, give DuckDB SQL access to files")
    public DuckDbJdbcConfig setAdditionalAllowedUrlOptions(Set<String> additionalAllowedUrlOptions)
    {
        this.additionalAllowedUrlOptions = additionalAllowedUrlOptions.stream()
                .map(DuckDbJdbcConfig::normalizeOption)
                .collect(toImmutableSet());
        return this;
    }

    @AssertTrue(message = "connection-url can only set the DuckDB options access_mode, duckdb.read_only, threads, memory_limit, and those in duckdb.connection-url.additional-allowed-options")
    public boolean isUrlWithAllowedOptionsOnly()
    {
        // Validation also runs when connection-url is missing, which @NotNull on the getter reports
        // The first entry is the database path. Like the driver, trim entries and keys with String.trim and ignore empty entries
        return Splitter.on(';').splitToStream(nullToEmpty(getConnectionUrl()))
                .skip(1)
                .map(String::trim)
                .filter(entry -> !entry.isEmpty())
                .map(entry -> normalizeOption(Splitter.on('=').limit(2).splitToList(entry).getFirst()))
                .allMatch(option -> ALLOWED_URL_OPTIONS.contains(option) || additionalAllowedUrlOptions.contains(option));
    }

    private static String normalizeOption(String option)
    {
        return option.trim().toLowerCase(ENGLISH);
    }
}
