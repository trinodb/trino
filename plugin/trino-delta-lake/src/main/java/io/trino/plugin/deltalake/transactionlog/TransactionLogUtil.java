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
package io.trino.plugin.deltalake.transactionlog;

import io.trino.filesystem.Location;

import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.filesystem.Locations.appendPath;
import static java.lang.Long.parseLong;

public final class TransactionLogUtil
{
    private TransactionLogUtil() {}

    public static final String TRANSACTION_LOG_DIRECTORY = "_delta_log";

    private static final Pattern TRANSACTION_LOG_PATTERN = Pattern.compile("^(\\d{20})\\.json$");
    private static final Pattern CHECKSUM_PATTERN = Pattern.compile("^(\\d{20})\\.crc$");

    public static String getTransactionLogDir(String tableLocation)
    {
        return appendPath(tableLocation, TRANSACTION_LOG_DIRECTORY);
    }

    public static Location getTransactionLogJsonEntryPath(String transactionLogDir, long entryNumber)
    {
        return Location.of(transactionLogDir).appendPath("%020d.json".formatted(entryNumber));
    }

    public static Location getTransactionLogChecksumEntryPath(String transactionLogDir, long entryNumber)
    {
        return Location.of(transactionLogDir).appendPath("%020d.crc".formatted(entryNumber));
    }

    public static OptionalLong extractCommitVersion(String fileName)
    {
        return extractVersion(TRANSACTION_LOG_PATTERN, fileName);
    }

    public static OptionalLong extractChecksumVersion(String fileName)
    {
        return extractVersion(CHECKSUM_PATTERN, fileName);
    }

    private static OptionalLong extractVersion(Pattern pattern, String fileName)
    {
        Matcher matcher = pattern.matcher(fileName);
        if (!matcher.matches()) {
            return OptionalLong.empty();
        }
        try {
            return OptionalLong.of(parseLong(matcher.group(1)));
        }
        catch (NumberFormatException e) {
            // 20-digit strings can overflow long (max is 19 digits); treat as non-commit file
            return OptionalLong.empty();
        }
    }

    public static Map<String, Optional<String>> canonicalizePartitionValues(Map<String, String> partitionValues)
    {
        return partitionValues.entrySet().stream()
                .collect(toImmutableMap(
                        Map.Entry::getKey,
                        entry -> {
                            String value = entry.getValue();
                            if (value == null || value.isEmpty()) {
                                // For VARCHAR based partitions null and "" are treated the same
                                return Optional.empty();
                            }
                            return Optional.of(value);
                        }));
    }
}
