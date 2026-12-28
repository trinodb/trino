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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableMap;
import dev.failsafe.Failsafe;
import dev.failsafe.Fallback;
import dev.failsafe.RetryPolicy;
import io.airlift.json.JsonMapperProvider;
import io.airlift.log.Logger;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.plugin.base.util.JsonUtils;
import io.trino.plugin.deltalake.DeltaLakeColumnHandle;
import io.trino.plugin.deltalake.transactionlog.checkpoint.LastCheckpoint;
import io.trino.spi.TrinoException;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.core.exc.JacksonIOException;
import tools.jackson.databind.json.JsonMapper;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZonedDateTime;
import java.time.chrono.IsoChronology;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongConsumer;

import static com.google.common.base.Verify.verify;
import static com.google.common.math.LongMath.divide;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.TRANSACTION_LOG_DIRECTORY;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.extractChecksumVersion;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.extractCommitVersion;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogChecksumEntryPath;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogDir;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogJsonEntryPath;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Double.parseDouble;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.parseFloat;
import static java.lang.Integer.parseInt;
import static java.lang.Long.parseLong;
import static java.lang.String.format;
import static java.math.RoundingMode.UNNECESSARY;
import static java.time.ZoneOffset.UTC;
import static java.time.format.DateTimeFormatter.ISO_LOCAL_TIME;
import static java.time.format.DateTimeFormatter.ISO_ZONED_DATE_TIME;
import static java.time.temporal.ChronoField.DAY_OF_MONTH;
import static java.time.temporal.ChronoField.MONTH_OF_YEAR;
import static java.time.temporal.ChronoField.YEAR;

public final class TransactionLogParser
{
    private static final Logger log = Logger.get(TransactionLogParser.class);

    // Before 1900, Java Time and Joda Time are not consistent with java.sql.Date and java.util.Calendar
    // Since January 1, 1900 UTC is still December 31, 1899 in other zones, we are adding a 1 day margin.
    private static final LocalDate START_OF_MODERN_ERA_DATE = LocalDate.of(1900, 1, 2);
    public static final long START_OF_MODERN_ERA_EPOCH_DAY = START_OF_MODERN_ERA_DATE.toEpochDay();
    public static final long START_OF_MODERN_ERA_EPOCH_MICROS = LocalDateTime.of(START_OF_MODERN_ERA_DATE, LocalTime.MIN).toEpochSecond(UTC) * MICROSECONDS_PER_SECOND;

    public static final String LAST_CHECKPOINT_FILENAME = "_last_checkpoint";

    private TransactionLogParser() {}

    private static final JsonMapper JSON_MAPPER = new JsonMapperProvider().get();

    // partition timestamp values are represented as yyyy-MM-dd HH:mm:ss.SSSSSSSSS, where the fractional seconds part can have 0-9 digits
    public static final DateTimeFormatter PARTITION_TIMESTAMP_FORMATTER = new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            .appendValue(YEAR, 4, 10, SignStyle.NORMAL)
            .appendLiteral('-')
            .appendValue(MONTH_OF_YEAR, 2)
            .appendLiteral('-')
            .appendValue(DAY_OF_MONTH, 2)
            .appendLiteral(' ')
            .appendValue(ChronoField.HOUR_OF_DAY, 2).appendLiteral(':')
            .appendValue(ChronoField.MINUTE_OF_HOUR, 2).appendLiteral(':')
            .appendValue(ChronoField.SECOND_OF_MINUTE, 2)
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
            .toFormatter(Locale.ENGLISH)
            .withChronology(IsoChronology.INSTANCE)
            .withResolverStyle(ResolverStyle.STRICT);
    public static final DateTimeFormatter JSON_STATISTICS_TIMESTAMP_FORMATTER = new DateTimeFormatterBuilder()
            .parseCaseInsensitive()
            // Using optional format because the format differ among Delta Lake versions.
            // For instance, newer versions use '+' sign when year is more than 4 digits, but older versions don't write the sign.
            .optionalStart()
            .appendLiteral('+')
            .optionalEnd()
            .appendValue(YEAR, 4, 10, SignStyle.NORMAL)
            .appendLiteral('-')
            .appendValue(MONTH_OF_YEAR, 2)
            .appendLiteral('-')
            .appendValue(DAY_OF_MONTH, 2)
            .appendLiteral('T')
            .append(ISO_LOCAL_TIME)
            .appendOffsetId()
            .optionalStart()
            .appendLiteral('[')
            .parseCaseSensitive()
            .appendZoneRegionId()
            .appendLiteral(']')
            .toFormatter(Locale.ENGLISH)
            .withChronology(IsoChronology.INSTANCE)
            .withResolverStyle(ResolverStyle.STRICT);

    public static DeltaLakeTransactionLogEntry parseJson(String json)
    {
        // lines are json strings followed by 'x' in some Databricks versions of Delta
        if (json.endsWith("x")) {
            json = json.substring(0, json.length() - 1);
        }
        return JsonUtils.parseJson(JSON_MAPPER, json, DeltaLakeTransactionLogEntry.class);
    }

    private static Object parseDecimal(DecimalType type, String valueString)
    {
        BigDecimal bigDecimal = new BigDecimal(valueString).setScale(type.getScale());
        if (type.isShort()) {
            return bigDecimal.unscaledValue().longValueExact();
        }
        return Decimals.valueOf(bigDecimal.unscaledValue());
    }

    @Nullable
    public static Object deserializePartitionValue(DeltaLakeColumnHandle column, Optional<String> valueString)
    {
        return valueString.map(value -> deserializeColumnValue(column, value, TransactionLogParser::readPartitionTimestamp, TransactionLogParser::readPartitionTimestampWithZone)).orElse(null);
    }

    private static Long readPartitionTimestamp(String timestamp)
    {
        LocalDateTime localDateTime;
        try {
            localDateTime = LocalDateTime.parse(timestamp, PARTITION_TIMESTAMP_FORMATTER);
        }
        catch (DateTimeParseException ignored) {
            // TODO: avoid this exception-driven logic
            // type widening date->timestamp has occurred and this value is of date format
            localDateTime = LocalDate.parse(timestamp).atTime(LocalTime.MIN);
        }
        return localDateTime.toEpochSecond(UTC) * MICROSECONDS_PER_SECOND + divide(localDateTime.getNano(), NANOSECONDS_PER_MICROSECOND, UNNECESSARY);
    }

    @VisibleForTesting
    static LongTimestampWithTimeZone readPartitionTimestampWithZone(String timestamp)
    {
        ZonedDateTime zonedDateTime;
        try {
            zonedDateTime = LocalDateTime.parse(timestamp, PARTITION_TIMESTAMP_FORMATTER).atZone(UTC);
        }
        catch (DateTimeParseException _) {
            // TODO: avoid this exception-driven logic
            zonedDateTime = ZonedDateTime.parse(timestamp, ISO_ZONED_DATE_TIME);
        }
        Instant instant = zonedDateTime.toInstant();
        long fractionMicros = instant.getNano() / NANOSECONDS_PER_MICROSECOND;
        return LongTimestampWithTimeZone.fromEpochSecondsAndFraction(instant.getEpochSecond(), fractionMicros * PICOSECONDS_PER_MICROSECOND, UTC_KEY);
    }

    public static Object deserializeColumnValue(DeltaLakeColumnHandle column, String valueString, Function<String, Long> timestampReader, Function<String, LongTimestampWithTimeZone> timestampWithZoneReader)
    {
        verify(column.isBaseColumn(), "Unexpected dereference: %s", column);
        Type type = column.baseType();
        try {
            if (type.equals(BOOLEAN)) {
                if (valueString.equalsIgnoreCase("true")) {
                    return true;
                }
                if (valueString.equalsIgnoreCase("false")) {
                    return false;
                }
            }
            if (type.equals(INTEGER)) {
                return (long) parseInt(valueString);
            }
            if (type.equals(SMALLINT)) {
                return (long) parseInt(valueString);
            }
            if (type.equals(TINYINT)) {
                return (long) parseInt(valueString);
            }
            if (type.equals(BIGINT)) {
                return parseLong(valueString);
            }
            if (type instanceof DecimalType decimalType) {
                return parseDecimal(decimalType, valueString);
            }
            if (type.equals(REAL)) {
                return (long) floatToRawIntBits(parseFloat(valueString));
            }
            if (type.equals(DOUBLE)) {
                return parseDouble(valueString);
            }
            if (type.equals(DATE)) {
                // date values are represented as yyyy-MM-dd
                return LocalDate.parse(valueString).toEpochDay();
            }
            if (type.equals(TIMESTAMP_MICROS)) {
                return timestampReader.apply(valueString);
            }
            if (type.equals(TIMESTAMP_TZ_MICROS)) {
                return timestampWithZoneReader.apply(valueString);
            }
            if (VARCHAR.equals(type)) {
                return utf8Slice(valueString);
            }
        }
        catch (RuntimeException e) {
            throw new TrinoException(
                    GENERIC_INTERNAL_ERROR,
                    format("Unable to parse value [%s] from column %s with type %s", valueString, column.baseColumnName(), column.baseType()),
                    e);
        }
        // Anything else is not a supported DeltaLake column
        throw new TrinoException(
                GENERIC_INTERNAL_ERROR,
                format("Unable to parse value [%s] from column %s with type %s", valueString, column.baseColumnName(), column.baseType()));
    }

    public static Optional<LastCheckpoint> readLastCheckpoint(TrinoFileSystem fileSystem, String tableLocation)
    {
        return Failsafe.with(
                        Fallback.<Optional<LastCheckpoint>>builder(Optional.empty())
                                .handle(JacksonException.class)
                                .onFailedAttempt(event -> log.warn(event.getLastException(), "Malformed last checkpoint file in %s, falling back to manual checkpoint discovery", tableLocation))
                                .build(),
                        RetryPolicy.<Optional<LastCheckpoint>>builder()
                                .withMaxRetries(5)
                                .withDelay(Duration.ofSeconds(1))
                                .onRetry(event -> {
                                    // The _last_checkpoint file is malformed, it's probably in the middle of a rewrite (file rewrites on Azure are NOT atomic)
                                    // Retry several times with a short delay, and if that fails, fall back to manually finding latest checkpoint.
                                    log.debug(event.getLastException(), "Failure when accessing last checkpoint information, will be retried");
                                })
                                .build())
                .get(() -> tryReadLastCheckpoint(fileSystem, tableLocation));
    }

    private static Optional<LastCheckpoint> tryReadLastCheckpoint(TrinoFileSystem fileSystem, String tableLocation)
    {
        Location checkpointPath = Location.of(getTransactionLogDir(tableLocation)).appendPath(LAST_CHECKPOINT_FILENAME);
        TrinoInputFile inputFile = fileSystem.newInputFile(checkpointPath);
        try (InputStream lastCheckpointInput = inputFile.newStream()) {
            // Note: there apparently is 8K buffering applied and _last_checkpoint should be much smaller.
            return Optional.of(JsonUtils.parseJson(JSON_MAPPER, lastCheckpointInput, LastCheckpoint.class));
        }
        catch (IOException | UncheckedIOException | JacksonIOException e) {
            // _last_checkpoint file was not found, we need to find latest checkpoint manually
            // ideally, we'd detect the condition by catching FileNotFoundException, but some file system implementations
            // will throw different exceptions if the checkpoint is not found
            if (isFileNotFoundException(e)) {
                return Optional.empty();
            }
            // it could be situation, like access deny or other permission failure error, which actually should not trigger manual check point read
            // because we can not be sure, which exceptions could appear here, at least we should not silently hide them
            // TODO after we collect more of such situations we could add exclusion rules here
            log.warn(e, "Failed to read Delta Lake last checkpoint file %s, falling back to manual checkpoint discovery", checkpointPath);
            return Optional.empty();
        }
    }

    private static boolean isFileNotFoundException(Throwable throwable)
    {
        return Throwables.getCausalChain(throwable).stream()
                .anyMatch(cause -> cause instanceof FileNotFoundException || cause instanceof NoSuchFileException);
    }

    public static long getMandatoryCurrentVersion(TrinoFileSystem fileSystem, String tableLocation, long readVersion)
            throws IOException
    {
        long version = readVersion;

        String transactionLogDir = getTransactionLogDir(tableLocation);
        while (true) {
            Location entryPath = getTransactionLogJsonEntryPath(transactionLogDir, version + 1);
            if (!fileSystem.newInputFile(entryPath).exists()) {
                return version;
            }
            version++;
        }
    }

    public static OptionalLong findLatestCommitVersion(TrinoFileSystem fileSystem, String tableLocation)
            throws IOException
    {
        return listCommits(fileSystem, tableLocation, readLastCheckpoint(fileSystem, tableLocation))
                .map(commits -> OptionalLong.of(commits.lastVersion()))
                .orElse(OptionalLong.empty());
    }

    public static Optional<TransactionLogCommits> listCommits(TrinoFileSystem fileSystem, String tableLocation, Optional<LastCheckpoint> lastCheckpoint)
            throws IOException
    {
        // When a checkpoint exists, skip over commits older than the checkpoint: the latest commit
        // is either the checkpoint itself or a later commit, never an earlier one.
        long firstVersion = lastCheckpoint.map(LastCheckpoint::version).orElse(0L);
        Set<Long> checksumVersions = new HashSet<>();
        Map<Long, FileEntry> commitFiles = listCommitFiles(fileSystem, getTransactionLogDir(tableLocation), firstVersion, Long.MAX_VALUE, checksumVersions::add);
        long lastVersion = commitFiles.keySet().stream().mapToLong(Long::longValue).max().orElse(lastCheckpoint.map(LastCheckpoint::version).orElse(-1L));
        if (lastVersion == -1) {
            return Optional.empty();
        }
        return Optional.of(new TransactionLogCommits(firstVersion, lastVersion, commitFiles, checksumVersions.contains(lastVersion)));
    }

    public static Map<Long, FileEntry> listCommitFiles(TrinoFileSystem fileSystem, String transactionLogDir, long firstVersion, long lastVersion)
            throws IOException
    {
        return listCommitFiles(fileSystem, transactionLogDir, firstVersion, lastVersion, _ -> {});
    }

    private static Map<Long, FileEntry> listCommitFiles(TrinoFileSystem fileSystem, String transactionLogDir, long firstVersion, long lastVersion, LongConsumer checksumVersions)
            throws IOException
    {
        ImmutableMap.Builder<Long, FileEntry> commitFiles = ImmutableMap.builder();
        FileIterator files = fileSystem.listFilesStartingFrom(Location.of(transactionLogDir), "%020d".formatted(firstVersion));
        // Stop once every version in a bounded range is found, so that reading an old version does not page through the rest of the log
        long found = 0;
        while (found <= lastVersion - firstVersion && files.hasNext()) {
            FileEntry file = files.next();
            // Listing is recursive, so skip files in subdirectories such as _sidecars
            if (!file.location().parentDirectory().fileName().equals(TRANSACTION_LOG_DIRECTORY)) {
                continue;
            }
            OptionalLong commitVersion = extractCommitVersion(file.location().fileName());
            if (commitVersion.isPresent() && commitVersion.orElseThrow() >= firstVersion && commitVersion.orElseThrow() <= lastVersion) {
                commitFiles.put(commitVersion.orElseThrow(), file);
                found++;
            }
            extractChecksumVersion(file.location().fileName()).ifPresent(checksumVersions);
        }
        return commitFiles.buildOrThrow();
    }

    public static Optional<DeltaLakeVersionChecksum> readVersionChecksumFile(TrinoFileSystem fileSystem, String tableLocation, long version)
            throws IOException
    {
        TrinoInputFile inputFile = fileSystem.newInputFile(getTransactionLogChecksumEntryPath(getTransactionLogDir(tableLocation), version));
        try (InputStream checksumInput = inputFile.newStream()) {
            return Optional.of(JsonUtils.parseJson(JSON_MAPPER, checksumInput, DeltaLakeVersionChecksum.class));
        }
        catch (JacksonIOException e) {
            // Checksum files are optional; missing checksum files fall back to scanning the Delta log
            if (isFileNotFoundException(e)) {
                return Optional.empty();
            }
            throw e.getCause();
        }
        catch (JacksonException e) {
            // Checksum files are optional; malformed checksum files fall back to scanning the Delta log
            return Optional.empty();
        }
        catch (IOException | UncheckedIOException e) {
            // Checksum files are optional; missing checksum files fall back to scanning the Delta log
            if (isFileNotFoundException(e)) {
                return Optional.empty();
            }
            throw e;
        }
    }
}
