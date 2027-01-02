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
package io.trino.filesystem.hdfs;

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.filesystem.Location;
import io.trino.hdfs.HdfsConfigurationInitializer;
import io.trino.hdfs.authentication.ForHdfs;
import io.trino.hdfs.authentication.HadoopAuthentication;
import io.trino.spi.classloader.ThreadContextClassLoader;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.viewfs.ViewFileSystem;
import org.apache.hadoop.fs.viewfs.ViewFileSystem.MountPoint;
import org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme;
import org.apache.hadoop.hdfs.ViewDistributedFileSystem;
import org.apache.hadoop.util.ReflectionUtils;
import org.gaul.modernizer_maven_annotations.SuppressModernizer;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static io.trino.hdfs.ConfigurationUtils.getInitialConfiguration;
import static java.util.Objects.requireNonNull;
import static org.apache.hadoop.fs.viewfs.ConfigUtil.getDefaultMountTableName;
import static org.apache.hadoop.fs.viewfs.Constants.CONFIG_VIEWFS_IGNORE_PORT_IN_MOUNT_TABLE_NAME;
import static org.apache.hadoop.fs.viewfs.Constants.CONFIG_VIEWFS_LINK_MERGE;
import static org.apache.hadoop.fs.viewfs.Constants.CONFIG_VIEWFS_LINK_NFLY;
import static org.apache.hadoop.fs.viewfs.Constants.CONFIG_VIEWFS_LINK_REGEX;
import static org.apache.hadoop.fs.viewfs.Constants.CONFIG_VIEWFS_MOUNTTABLE_PATH;
import static org.apache.hadoop.fs.viewfs.Constants.CONFIG_VIEWFS_PREFIX;

/// Resolves locations in Hadoop ViewFS mount links (`viewfs://` or an overloaded scheme
/// such as `hdfs://` using `ViewDistributedFileSystem`) to the mount root and target location.
/// Hadoop reads the mount table, but no target file system is created.
final class ViewFsMountTable
{
    private static final Logger log = Logger.get(ViewFsMountTable.class);
    private static final Splitter PATH_SPLITTER = Splitter.on('/');
    private static final int MAX_CACHED_TABLES = 1000;
    private static final long FAILURE_RETRY_NANOS = Duration.ofMinutes(1).toNanos();

    private final HadoopAuthentication hadoopAuthentication;
    private final Configuration configuration;
    private final Map<String, MountTableEntry> mountLinks = new ConcurrentHashMap<>();

    @Inject
    public ViewFsMountTable(@ForHdfs HadoopAuthentication hadoopAuthentication, HdfsConfigurationInitializer initializer)
    {
        this.hadoopAuthentication = requireNonNull(hadoopAuthentication, "hadoopAuthentication is null");
        configuration = getInitialConfiguration();
        initializer.initializeConfiguration(configuration);
    }

    /// Returns the virtual mount root and target location if the location is in a mount link
    /// with a single target. Otherwise, the location must be accessed using Hadoop.
    public Optional<Entry<Location, Location>> resolve(Location location)
    {
        String path = location.path();
        String schemeAndAuthority = location.toString().substring(0, location.toString().length() - path.length());
        Map<String, MountLink> links = getMountLinks(schemeAndAuthority);
        if (links.isEmpty()) {
            return Optional.empty();
        }

        // linkMergeSlash mounts the root ("") and cannot coexist with other links
        MountLink rootLink = links.get("");
        if (rootLink != null) {
            return rootLink.resolve(path);
        }

        // nested mount links are excluded, so at most one prefix matches
        int index = path.indexOf('/');
        while (index >= 0) {
            MountLink link = links.get(path.substring(0, index));
            if (link != null) {
                return link.resolve(path);
            }
            index = path.indexOf('/', index + 1);
        }
        MountLink link = links.get(path);
        return link != null ? link.resolve(path) : Optional.empty();
    }

    private Map<String, MountLink> getMountLinks(String schemeAndAuthority)
    {
        long now = System.nanoTime();
        MountTableEntry entry = mountLinks.get(schemeAndAuthority);
        if (entry != null && !entry.isExpired(now)) {
            return entry.links();
        }
        if (entry == null && mountLinks.size() >= MAX_CACHED_TABLES) {
            return loadMountLinks(schemeAndAuthority).links();
        }
        return mountLinks.compute(schemeAndAuthority, (_, existing) -> {
            if (existing != null && !existing.isExpired(System.nanoTime())) {
                return existing;
            }
            return loadMountLinks(schemeAndAuthority);
        }).links();
    }

    @SuppressModernizer // the file system is created here and not shared, so it must be closed
    private MountTableEntry loadMountLinks(String schemeAndAuthority)
    {
        URI uri;
        try {
            uri = URI.create(schemeAndAuthority);
        }
        catch (IllegalArgumentException e) {
            return MountTableEntry.of(ImmutableMap.of());
        }

        // same as FileSystem.get(), use the default file system for a location without an authority
        URI defaultUri = FileSystem.getDefaultUri(configuration);
        if ((uri.getScheme() == null) || ((uri.getAuthority() == null) && uri.getScheme().equals(defaultUri.getScheme()) && (defaultUri.getAuthority() != null))) {
            uri = defaultUri;
        }

        try (var _ = new ThreadContextClassLoader(getClass().getClassLoader())) {
            Optional<Class<?>> clazz = findViewFsClass(uri);
            if (clazz.isEmpty()) {
                return MountTableEntry.of(ImmutableMap.of());
            }

            // copy the configuration, because initialization can load a separate mount table file
            Configuration config = new Configuration(configuration);
            boolean overload = ViewDistributedFileSystem.class.isAssignableFrom(clazz.get()) || ViewFileSystemOverloadScheme.class.isAssignableFrom(clazz.get());
            String tableName = getMountTableName(uri, config, overload);
            if (hasUnsupportedLinks(tableName, config)) {
                return MountTableEntry.of(ImmutableMap.of());
            }

            // Use ViewFileSystemOverloadScheme directly for ViewDistributedFileSystem to read
            // the mount table without initializing a DFSClient connection to the NameNode.
            try {
                ViewFileSystem fileSystem = createViewFileSystem(clazz.get(), config);
                initializeViewFileSystem(fileSystem, uri, config);
                try (fileSystem) {
                    // re-check after initialization in case an external mount table file was loaded
                    if (hasUnsupportedLinks(tableName, config)) {
                        return MountTableEntry.of(ImmutableMap.of());
                    }

                    MountPoint[] mountPoints = fileSystem.getMountPoints();
                    if (mountPoints == null) {
                        return MountTableEntry.of(ImmutableMap.of());
                    }
                    return MountTableEntry.of(extractMountLinks(schemeAndAuthority, ImmutableList.copyOf(mountPoints)));
                }
            }
            catch (IOException | RuntimeException e) {
                log.warn(e, "Failed to load ViewFS mount table for %s", schemeAndAuthority);
                return MountTableEntry.failed(System.nanoTime() + FAILURE_RETRY_NANOS);
            }
        }
    }

    private Optional<Class<?>> findViewFsClass(URI uri)
    {
        Class<?> clazz;
        try {
            clazz = FileSystem.getFileSystemClass(uri.getScheme(), configuration);
        }
        catch (IOException e) {
            // not a Hadoop file system
            return Optional.empty();
        }
        catch (RuntimeException e) {
            if (e.getCause() instanceof ClassNotFoundException) {
                // configured Hadoop file system implementation is not on the classpath (e.g. S3AFileSystem)
                return Optional.empty();
            }
            throw e;
        }
        if (!ViewFileSystem.class.isAssignableFrom(clazz) && !ViewDistributedFileSystem.class.isAssignableFrom(clazz)) {
            return Optional.empty();
        }
        return Optional.of(clazz);
    }

    private static Map<String, MountLink> extractMountLinks(String schemeAndAuthority, List<MountPoint> mountPoints)
    {
        Set<String> nestedPaths = findNestedPaths(mountPoints);
        ImmutableMap.Builder<String, MountLink> links = ImmutableMap.builder();
        for (MountPoint mountPoint : mountPoints) {
            String path = mountPath(mountPoint);
            if (nestedPaths.contains(path)) {
                continue;
            }
            String[] targets = mountPoint.getTargetFileSystemPaths();
            // merge and nfly links can have multiple targets
            if (targets.length != 1 || !isSupportedTarget(targets[0])) {
                continue;
            }
            links.put(path, new MountLink(path, Location.of(schemeAndAuthority + path), removeTrailingSlash(decodeTarget(targets[0]))));
        }
        return links.buildKeepingLast();
    }

    private static Set<String> findNestedPaths(List<MountPoint> mountPoints)
    {
        Set<String> allPaths = new HashSet<>();
        for (MountPoint mountPoint : mountPoints) {
            allPaths.add(mountPath(mountPoint));
        }
        Set<String> nested = new HashSet<>();
        if (allPaths.contains("") && allPaths.size() > 1) {
            return allPaths;
        }
        for (String path : allPaths) {
            int index = path.indexOf('/');
            while (index >= 0) {
                String ancestor = path.substring(0, index);
                if (allPaths.contains(ancestor)) {
                    nested.add(ancestor);
                    nested.add(path);
                }
                index = path.indexOf('/', index + 1);
            }
        }
        return nested;
    }

    private static String mountPath(MountPoint mountPoint)
    {
        return mountPoint.getMountedOnPath().toUri().getPath().substring(1);
    }

    private void initializeViewFileSystem(ViewFileSystem fileSystem, URI uri, Configuration config)
            throws IOException
    {
        if (config.get(CONFIG_VIEWFS_MOUNTTABLE_PATH) == null) {
            fileSystem.initialize(uri, config);
            return;
        }
        try {
            hadoopAuthentication.getUserGroupInformation().callAs(() -> {
                fileSystem.initialize(uri, config);
                return null;
            });
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException();
        }
    }

    private static ViewFileSystem createViewFileSystem(Class<?> clazz, Configuration config)
            throws IOException
    {
        if (ViewDistributedFileSystem.class.isAssignableFrom(clazz)) {
            return new ViewFileSystemOverloadScheme();
        }
        return (ViewFileSystem) ReflectionUtils.newInstance(clazz, config);
    }

    private static boolean hasUnsupportedLinks(String tableName, Configuration config)
    {
        // regex mount points take precedence over all other links in the table,
        // and merge/nfly mount points eagerly initialize target file systems
        String prefix = CONFIG_VIEWFS_PREFIX + "." + tableName + ".";
        return !config.getPropsWithPrefix(prefix + CONFIG_VIEWFS_LINK_REGEX + ".").isEmpty() ||
                !config.getPropsWithPrefix(prefix + CONFIG_VIEWFS_LINK_MERGE + ".").isEmpty() ||
                !config.getPropsWithPrefix(prefix + CONFIG_VIEWFS_LINK_NFLY + ".").isEmpty();
    }

    private static String getMountTableName(URI uri, Configuration config, boolean defaultIgnorePort)
    {
        String authority = uri.getAuthority();
        if (authority == null) {
            return getDefaultMountTableName(config);
        }
        if (uri.getPort() != -1 && config.getBoolean(CONFIG_VIEWFS_IGNORE_PORT_IN_MOUNT_TABLE_NAME, defaultIgnorePort)) {
            return uri.getHost();
        }
        return authority;
    }

    private static boolean isSupportedTarget(String target)
    {
        try {
            URI uri = URI.create(target);
            if (uri.getScheme() == null || uri.isOpaque() || uri.getQuery() != null || uri.getFragment() != null) {
                return false;
            }
            String path = uri.getPath();
            if (path == null || path.isEmpty() || path.equals("/")) {
                return true;
            }
            String trimmed = removeTrailingSlash(path.startsWith("/") ? path.substring(1) : path);
            return !trimmed.isEmpty() && !hasNonCanonicalSegments(trimmed);
        }
        catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static boolean hasNonCanonicalSegments(String path)
    {
        return PATH_SPLITTER.splitToStream(path).anyMatch(name -> name.isEmpty() || name.equals(".") || name.equals(".."));
    }

    private static String decodeTarget(String target)
    {
        URI uri = URI.create(target);
        if (Objects.equals(uri.getRawPath(), uri.getPath())) {
            return target;
        }
        if (uri.getRawAuthority() != null) {
            return uri.getScheme() + "://" + uri.getRawAuthority() + uri.getPath();
        }
        return uri.getScheme() + ":" + uri.getPath();
    }

    private static String removeTrailingSlash(String value)
    {
        if (value.endsWith("/")) {
            return value.substring(0, value.length() - 1);
        }
        return value;
    }

    /// Cached mount table result. Successful loads (`retryAfterNanos == 0`) stay cached until
    /// evicted; failed loads expire after `FAILURE_RETRY_NANOS` so transient errors can recover
    /// without retrying on every operation.
    private record MountTableEntry(Map<String, MountLink> links, long retryAfterNanos)
    {
        static MountTableEntry of(Map<String, MountLink> links)
        {
            return new MountTableEntry(links, 0);
        }

        static MountTableEntry failed(long retryAfterNanos)
        {
            return new MountTableEntry(ImmutableMap.of(), retryAfterNanos);
        }

        boolean isExpired(long nowNanos)
        {
            return retryAfterNanos != 0 && nowNanos >= retryAfterNanos;
        }
    }

    /// @param path mount path without the leading slash (empty for the root)
    /// @param mountRoot virtual location of the mount point
    /// @param target decoded target URI without a trailing slash
    private record MountLink(String path, Location mountRoot, String target)
    {
        public Optional<Entry<Location, Location>> resolve(String path)
        {
            String relative = path;
            if (!this.path.isEmpty()) {
                relative = path.substring(Math.min(path.length(), this.path.length() + 1));
            }

            // Hadoop normalizes these paths, so they cannot be mapped to the target as is
            if (relative.startsWith("/")) {
                return Optional.empty();
            }
            String trimmed = removeTrailingSlash(relative);
            if (!trimmed.isEmpty() && hasNonCanonicalSegments(trimmed)) {
                return Optional.empty();
            }

            Location resolvedTarget = Location.of(target + "/" + relative);
            return Optional.of(Map.entry(mountRoot, resolvedTarget));
        }
    }
}
