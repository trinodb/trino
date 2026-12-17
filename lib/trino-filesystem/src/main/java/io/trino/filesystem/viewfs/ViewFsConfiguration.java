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
package io.trino.filesystem.viewfs;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.Location;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

import static io.trino.filesystem.viewfs.ViewFsMountTable.normalizeTargetLocation;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public final class ViewFsConfiguration
{
    public static final String VIEWFS_SCHEME = "viewfs";
    public static final String VIEWFS_MOUNT_TABLE_PREFIX = "fs.viewfs.mounttable.";
    public static final String VIEWFS_OVERLOAD_SCHEME_CLASS = "org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme";
    public static final String VIEWFS_DISTRIBUTED_CLASS = "org.apache.hadoop.hdfs.ViewDistributedFileSystem";

    private static final String DEFAULT_MOUNT_TABLE_NAME_KEY = "fs.viewfs.mounttable.default.name.key";
    private static final String DEFAULT_MOUNT_TABLE_NAME = "default";
    private static final String NESTED_MOUNT_POINT_SUPPORTED_KEY = "fs.viewfs.mounttable.nested.mount.point.supported";
    private static final String IGNORE_PORT_KEY = "fs.viewfs.ignore.port.in.mount.table.name";
    private static final String RENAME_STRATEGY_KEY = "fs.viewfs.rename.strategy";
    private static final String MOUNT_TABLE_PATH_KEY = "fs.viewfs.mounttable.path";
    private static final String MOUNT_TABLE_LOADER_KEY = "fs.viewfs.mounttable.config.loader.impl";
    private static final String DEFAULT_FS_KEY = "fs.defaultFS";

    private static final Set<String> GLOBAL_MOUNT_TABLE_KEYS = ImmutableSet.of(
            DEFAULT_MOUNT_TABLE_NAME_KEY,
            NESTED_MOUNT_POINT_SUPPORTED_KEY,
            MOUNT_TABLE_PATH_KEY,
            MOUNT_TABLE_LOADER_KEY);

    private static final String LINK_MARKER = ".link.";
    private static final String LINK_FALLBACK_SUFFIX = ".linkFallback";
    private static final String LINK_MERGE_SLASH_SUFFIX = ".linkMergeSlash";
    private static final String LINK_REGEX_MARKER = ".linkRegex.";
    private static final String LINK_MERGE_MARKER = ".linkMerge.";
    private static final String LINK_NFLY_MARKER = ".linkNfly.";
    private static final String HOMEDIR_SUFFIX = ".homedir";
    private static final String REGEX_INTERCEPTOR_SEPARATOR = "#.";

    private final Map<String, MountTableEntry> mountTables;
    private final Set<String> overloadedSchemes;
    private final String defaultMountTableName;
    private final Optional<Boolean> explicitIgnorePort;
    private final Optional<Location> defaultFs;

    private ViewFsConfiguration(
            Map<String, MountTableEntry> mountTables,
            Set<String> overloadedSchemes,
            String defaultMountTableName,
            Optional<Boolean> explicitIgnorePort,
            Optional<Location> defaultFs)
    {
        this.mountTables = ImmutableMap.copyOf(requireNonNull(mountTables, "mountTables is null"));
        this.overloadedSchemes = ImmutableSet.copyOf(requireNonNull(overloadedSchemes, "overloadedSchemes is null"));
        this.defaultMountTableName = requireNonNull(defaultMountTableName, "defaultMountTableName is null");
        this.explicitIgnorePort = requireNonNull(explicitIgnorePort, "explicitIgnorePort is null");
        this.defaultFs = requireNonNull(defaultFs, "defaultFs is null");
    }

    public static ParseResult parse(Map<String, String> properties)
    {
        requireNonNull(properties, "properties is null");

        ImmutableSet.Builder<String> overloadedSchemes = ImmutableSet.builder();
        for (Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            if (value == null) {
                continue;
            }
            if (key.startsWith("fs.") && key.endsWith(".impl")) {
                String scheme = key.substring("fs.".length(), key.length() - ".impl".length());
                if (!scheme.isEmpty() && !scheme.contains(".") && !scheme.equalsIgnoreCase(VIEWFS_SCHEME)) {
                    String trimmedValue = value.trim();
                    if (trimmedValue.equals(VIEWFS_OVERLOAD_SCHEME_CLASS) || trimmedValue.equals(VIEWFS_DISTRIBUTED_CLASS)) {
                        overloadedSchemes.add(scheme.toLowerCase(ENGLISH));
                    }
                }
            }
        }

        // Check for unsupported external mount table loader settings
        String mountTablePath = trimToNull(properties.get(MOUNT_TABLE_PATH_KEY));
        if (mountTablePath != null) {
            return ParseResult.unsupported("Property '%s' is not supported by native ViewFS".formatted(MOUNT_TABLE_PATH_KEY));
        }
        String loaderImpl = trimToNull(properties.get(MOUNT_TABLE_LOADER_KEY));
        if (loaderImpl != null && !loaderImpl.equals("org.apache.hadoop.fs.viewfs.HCFSMountTableConfigLoader")) {
            return ParseResult.unsupported("Custom mount table config loader '%s' is not supported by native ViewFS".formatted(loaderImpl));
        }

        String defaultMountTableName = Optional.ofNullable(trimToNull(properties.get(DEFAULT_MOUNT_TABLE_NAME_KEY)))
                .orElse(DEFAULT_MOUNT_TABLE_NAME);
        boolean nestedMountPointSupported = Optional.ofNullable(trimToNull(properties.get(NESTED_MOUNT_POINT_SUPPORTED_KEY)))
                .map(Boolean::parseBoolean)
                .orElse(true);
        Optional<Boolean> explicitIgnorePort = Optional.ofNullable(trimToNull(properties.get(IGNORE_PORT_KEY)))
                .map(Boolean::parseBoolean);

        ViewFsRenameStrategy renameStrategy = ViewFsRenameStrategy.SAME_MOUNTPOINT;
        String renameStrategyError = null;
        String rawRenameStrategy = trimToNull(properties.get(RENAME_STRATEGY_KEY));
        if (rawRenameStrategy != null) {
            try {
                renameStrategy = ViewFsRenameStrategy.valueOf(rawRenameStrategy);
            }
            catch (IllegalArgumentException _) {
                renameStrategyError = "Invalid value '%s' for property '%s'".formatted(rawRenameStrategy, RENAME_STRATEGY_KEY);
            }
        }

        Map<String, ViewFsMountTable.Builder> builders = new LinkedHashMap<>();
        Map<String, String> unsupportedTables = new LinkedHashMap<>();
        Map<String, String> invalidTables = new LinkedHashMap<>();

        for (Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey();
            String value = trimToNull(entry.getValue());
            if (!key.startsWith(VIEWFS_MOUNT_TABLE_PREFIX) || GLOBAL_MOUNT_TABLE_KEYS.contains(key)) {
                continue;
            }
            if (value == null) {
                continue;
            }

            String suffix = key.substring(VIEWFS_MOUNT_TABLE_PREFIX.length());

            // Match marker-based directives by earliest occurrence so mount paths or regexes
            // containing ".homedir", ".linkFallback", ".link.", etc. are not misclassified.
            DirectiveMatch earliestMarker = findEarliestMarker(suffix);
            if (earliestMarker != null) {
                String tableName = suffix.substring(0, earliestMarker.index());
                String argument = suffix.substring(earliestMarker.index() + earliestMarker.marker().length());
                switch (earliestMarker.marker()) {
                    case LINK_NFLY_MARKER -> unsupportedTables.putIfAbsent(
                            tableName,
                            "ViewFS linkNfly property '%s' is not supported by native ViewFS".formatted(key));
                    case LINK_MERGE_MARKER -> unsupportedTables.putIfAbsent(
                            tableName,
                            "ViewFS linkMerge property '%s' is not supported by native ViewFS".formatted(key));
                    case LINK_MARKER -> {
                        try {
                            builderFor(builders, tableName, nestedMountPointSupported, renameStrategy)
                                    .addLink(argument, normalizeTargetLocation(value));
                        }
                        catch (IllegalArgumentException e) {
                            invalidTables.putIfAbsent(tableName, "Invalid ViewFS property '%s': %s".formatted(key, e.getMessage()));
                        }
                    }
                    case LINK_REGEX_MARKER -> {
                        if (argument.contains(REGEX_INTERCEPTOR_SEPARATOR)) {
                            unsupportedTables.putIfAbsent(
                                    tableName,
                                    "ViewFS linkRegex interceptor property '%s' is not supported by native ViewFS".formatted(key));
                        }
                        else {
                            try {
                                builderFor(builders, tableName, nestedMountPointSupported, renameStrategy)
                                        .addRegexLink(argument, value);
                            }
                            catch (IllegalArgumentException e) {
                                invalidTables.putIfAbsent(tableName, "Invalid ViewFS property '%s': %s".formatted(key, e.getMessage()));
                            }
                        }
                    }
                }
                continue;
            }

            if (suffix.endsWith(HOMEDIR_SUFFIX)) {
                continue;
            }
            if (suffix.endsWith(LINK_FALLBACK_SUFFIX)) {
                String tableName = suffix.substring(0, suffix.length() - LINK_FALLBACK_SUFFIX.length());
                if (tableName.isEmpty()) {
                    invalidTables.putIfAbsent(defaultMountTableName, "Invalid ViewFS mount table property '%s': missing mount table name".formatted(key));
                }
                else {
                    try {
                        builderFor(builders, tableName, nestedMountPointSupported, renameStrategy)
                                .setFallback(normalizeTargetLocation(value));
                    }
                    catch (IllegalArgumentException e) {
                        invalidTables.putIfAbsent(tableName, "Invalid ViewFS property '%s': %s".formatted(key, e.getMessage()));
                    }
                }
                continue;
            }
            if (suffix.endsWith(LINK_MERGE_SLASH_SUFFIX)) {
                String tableName = suffix.substring(0, suffix.length() - LINK_MERGE_SLASH_SUFFIX.length());
                if (tableName.isEmpty()) {
                    invalidTables.putIfAbsent(defaultMountTableName, "Invalid ViewFS mount table property '%s': missing mount table name".formatted(key));
                }
                else {
                    try {
                        builderFor(builders, tableName, nestedMountPointSupported, renameStrategy)
                                .setMergeSlash(normalizeTargetLocation(value));
                    }
                    catch (IllegalArgumentException e) {
                        invalidTables.putIfAbsent(tableName, "Invalid ViewFS property '%s': %s".formatted(key, e.getMessage()));
                    }
                }
                continue;
            }

            String tableName = extractUnknownTableName(suffix);
            invalidTables.putIfAbsent(tableName, "Invalid ViewFS mount table property '%s'".formatted(key));
        }

        Set<String> overloaded = overloadedSchemes.build();
        if (builders.isEmpty() && unsupportedTables.isEmpty() && invalidTables.isEmpty() && overloaded.isEmpty()) {
            return ParseResult.none();
        }

        // Parse fs.defaultFS leniently only after ViewFS or an overloaded scheme is detected, so legacy
        // non-URI values (e.g. "local", "nn:9000", or unexpanded placeholders) never break unrelated catalogs.
        Optional<Location> defaultFs = parseDefaultFs(properties.get(DEFAULT_FS_KEY));

        ImmutableMap.Builder<String, MountTableEntry> mountTables = ImmutableMap.builder();
        int validCount = 0;
        for (Entry<String, ViewFsMountTable.Builder> entry : builders.entrySet()) {
            String tableName = entry.getKey();
            if (unsupportedTables.containsKey(tableName) || invalidTables.containsKey(tableName)) {
                continue;
            }
            if (renameStrategyError != null) {
                invalidTables.put(tableName, renameStrategyError);
                continue;
            }
            try {
                mountTables.put(tableName, new MountTableEntry.Valid(entry.getValue().build()));
                validCount++;
            }
            catch (IllegalArgumentException e) {
                invalidTables.put(tableName, "Invalid ViewFS mount table '%s': %s".formatted(tableName, e.getMessage()));
            }
        }

        // Fall back to Hadoop ViewFS if every table is unsupported, or if any table is unsupported while
        // an overloaded scheme is active (since unwrapping fs.<scheme>.impl applies across all authorities).
        if (!unsupportedTables.isEmpty() && (!overloaded.isEmpty() || (validCount == 0 && invalidTables.isEmpty()))) {
            return ParseResult.unsupported(unsupportedTables.values().iterator().next());
        }

        for (Entry<String, String> entry : unsupportedTables.entrySet()) {
            mountTables.put(entry.getKey(), new MountTableEntry.Unsupported(entry.getValue()));
        }
        for (Entry<String, String> entry : invalidTables.entrySet()) {
            if (!unsupportedTables.containsKey(entry.getKey())) {
                mountTables.put(entry.getKey(), new MountTableEntry.Error(entry.getValue()));
            }
        }

        return ParseResult.supported(new ViewFsConfiguration(
                mountTables.buildOrThrow(),
                overloaded,
                defaultMountTableName,
                explicitIgnorePort,
                defaultFs));
    }

    private static Optional<Location> parseDefaultFs(String rawDefaultFs)
    {
        String value = trimToNull(rawDefaultFs);
        if (value == null || value.equals("file:///")) {
            return Optional.empty();
        }
        try {
            return Optional.of(normalizeTargetLocation(value));
        }
        catch (IllegalArgumentException _) {
            return Optional.empty();
        }
    }

    private record DirectiveMatch(String marker, int index) {}

    private static DirectiveMatch findEarliestMarker(String suffix)
    {
        DirectiveMatch earliest = null;
        for (String marker : new String[] {LINK_MARKER, LINK_REGEX_MARKER, LINK_NFLY_MARKER, LINK_MERGE_MARKER}) {
            int index = suffix.indexOf(marker);
            if (index > 0 && (earliest == null || index < earliest.index())) {
                earliest = new DirectiveMatch(marker, index);
            }
        }
        return earliest;
    }

    private static String extractUnknownTableName(String suffix)
    {
        int pathMarker = suffix.indexOf("./");
        if (pathMarker > 0) {
            int dotBeforeDirective = suffix.lastIndexOf('.', pathMarker - 1);
            if (dotBeforeDirective > 0) {
                return suffix.substring(0, dotBeforeDirective);
            }
        }
        int lastDot = suffix.lastIndexOf('.');
        if (lastDot > 0) {
            return suffix.substring(0, lastDot);
        }
        return suffix;
    }

    private static ViewFsMountTable.Builder builderFor(
            Map<String, ViewFsMountTable.Builder> builders,
            String tableName,
            boolean nestedMountPointSupported,
            ViewFsRenameStrategy renameStrategy)
    {
        return builders.computeIfAbsent(tableName, name -> ViewFsMountTable.builder(name)
                .setNestedMountPointSupported(nestedMountPointSupported)
                .setRenameStrategy(renameStrategy));
    }

    private static String trimToNull(String value)
    {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    public Set<String> overloadedSchemes()
    {
        return overloadedSchemes;
    }

    public Map<String, String> mountTableErrors()
    {
        ImmutableMap.Builder<String, String> errors = ImmutableMap.builder();
        for (Entry<String, MountTableEntry> entry : mountTables.entrySet()) {
            if (entry.getValue() instanceof MountTableEntry.Error error) {
                errors.put(entry.getKey(), error.reason());
            }
        }
        return errors.buildOrThrow();
    }

    /**
     * Looks up the mount table applicable to {@code location}, if any.
     * For {@code viewfs://} locations without a configured mount table, returns a {@link MountTableMatch}
     * with an empty entry so the caller can fail clearly.
     * For overloaded schemes whose authority has no mount table, returns empty (pass-through to unwrapped target FS).
     */
    public Optional<MountTableMatch> match(Location location)
    {
        requireNonNull(location, "location is null");

        Location effectiveLocation = location;
        if (location.scheme().isEmpty()) {
            if (defaultFs.isEmpty()) {
                return Optional.empty();
            }
            Location base = defaultFs.get();
            if (!isViewFsOrOverloaded(base)) {
                return Optional.empty();
            }
            effectiveLocation = withAbsolutePath(base, "/" + location.path());
        }
        else if (location.host().isEmpty() && defaultFs.isPresent()) {
            Location base = defaultFs.get();
            if (base.host().isPresent()
                    && base.scheme().map(s -> s.equalsIgnoreCase(location.scheme().get())).orElse(false)) {
                effectiveLocation = withAbsolutePath(base, "/" + location.path());
            }
        }

        String scheme = effectiveLocation.scheme().orElseThrow().toLowerCase(ENGLISH);
        if (scheme.equals(VIEWFS_SCHEME)) {
            boolean ignorePort = explicitIgnorePort.orElse(false);
            String tableName = extractMountTableName(effectiveLocation, ignorePort);
            MountTableEntry entry = mountTables.get(tableName);
            if (entry instanceof MountTableEntry.Unsupported) {
                // fs.viewfs.impl is never unwrapped, so unsupported viewfs:// tables pass through to Hadoop ViewFS
                return Optional.empty();
            }
            return Optional.of(new MountTableMatch(
                    effectiveLocation,
                    tableName,
                    Optional.ofNullable(entry)));
        }

        if (overloadedSchemes.contains(scheme)) {
            boolean ignorePort = explicitIgnorePort.orElse(true);
            String tableName = extractMountTableName(effectiveLocation, ignorePort);
            MountTableEntry entry = mountTables.get(tableName);
            if (entry == null) {
                // Both ViewDistributedFileSystem and ViewFileSystemOverloadScheme fall back to the target FS
                // when no mount table is configured for the URI authority.
                return Optional.empty();
            }
            return Optional.of(new MountTableMatch(
                    effectiveLocation,
                    tableName,
                    Optional.of(entry)));
        }

        return Optional.empty();
    }

    private boolean isViewFsOrOverloaded(Location location)
    {
        return location.scheme()
                .map(scheme -> scheme.toLowerCase(ENGLISH))
                .map(scheme -> scheme.equals(VIEWFS_SCHEME) || overloadedSchemes.contains(scheme))
                .orElse(false);
    }

    private String extractMountTableName(Location location, boolean ignorePort)
    {
        if (location.host().isEmpty()) {
            return defaultMountTableName;
        }
        String host = location.host().get();
        if (!ignorePort && location.port().isPresent()) {
            return host + ":" + location.port().orElseThrow();
        }
        return host;
    }

    public static Location withAbsolutePath(Location template, String absolutePath)
    {
        String normalizedPath = absolutePath.startsWith("/") ? absolutePath : "/" + absolutePath;
        if (template.scheme().isEmpty()) {
            return Location.of(normalizedPath);
        }
        StringBuilder builder = new StringBuilder();
        builder.append(template.scheme().get()).append("://");
        template.userInfo().ifPresent(userInfo -> builder.append(userInfo).append('@'));
        template.host().ifPresent(builder::append);
        if (template.port().isPresent()) {
            builder.append(':').append(template.port().orElseThrow());
        }
        builder.append(normalizedPath);
        return Location.of(builder.toString());
    }

    public sealed interface MountTableEntry
            permits MountTableEntry.Error,
                    MountTableEntry.Unsupported,
                    MountTableEntry.Valid
    {
        record Valid(ViewFsMountTable mountTable)
                implements MountTableEntry
        {
            public Valid
            {
                requireNonNull(mountTable, "mountTable is null");
            }
        }

        record Unsupported(String reason)
                implements MountTableEntry
        {
            public Unsupported
            {
                requireNonNull(reason, "reason is null");
            }
        }

        record Error(String reason)
                implements MountTableEntry
        {
            public Error
            {
                requireNonNull(reason, "reason is null");
            }
        }
    }

    public record MountTableMatch(
            Location effectiveLocation,
            String mountTableName,
            Optional<MountTableEntry> entry)
    {
        public MountTableMatch
        {
            requireNonNull(effectiveLocation, "effectiveLocation is null");
            requireNonNull(mountTableName, "mountTableName is null");
            requireNonNull(entry, "entry is null");
        }
    }

    public sealed interface ParseResult
            permits ParseResult.None,
                    ParseResult.Supported,
                    ParseResult.Unsupported
    {
        static ParseResult none()
        {
            return new None();
        }

        static ParseResult supported(ViewFsConfiguration configuration)
        {
            return new Supported(configuration);
        }

        static ParseResult unsupported(String reason)
        {
            return new Unsupported(reason);
        }

        record None()
                implements ParseResult {}

        record Supported(ViewFsConfiguration configuration)
                implements ParseResult
        {
            public Supported
            {
                requireNonNull(configuration, "configuration is null");
            }
        }

        record Unsupported(String reason)
                implements ParseResult
        {
            public Unsupported
            {
                requireNonNull(reason, "reason is null");
            }
        }
    }
}
