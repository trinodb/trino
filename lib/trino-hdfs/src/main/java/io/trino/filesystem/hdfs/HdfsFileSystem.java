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

import com.google.common.collect.ImmutableSet;
import io.airlift.stats.TimeStat;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.hdfs.HdfsContext;
import io.trino.hdfs.HdfsEnvironment;
import io.trino.hdfs.TrinoHdfsFileSystemStats;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.viewfs.ViewFileSystem;
import org.apache.hadoop.fs.viewfs.ViewFileSystem.MountPoint;
import org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.ViewDistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.EncryptionZone;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.filesystem.hdfs.HadoopPaths.hadoopPath;
import static io.trino.filesystem.hdfs.HdfsFileIterator.listedLocation;
import static io.trino.hdfs.FileSystemUtils.getRawFileSystem;
import static java.util.Comparator.comparingInt;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.mapping;
import static java.util.stream.Collectors.toList;

class HdfsFileSystem
        implements TrinoFileSystem
{
    private final HdfsEnvironment environment;
    private final HdfsContext context;
    private final TrinoHdfsFileSystemStats stats;

    private final Map<HierarchicalCacheKey, Boolean> hierarchicalFileSystemCache = new HashMap<>();
    private final IdentityHashMap<FileSystem, Boolean> regexMountLinksCache = new IdentityHashMap<>();

    public HdfsFileSystem(HdfsEnvironment environment, HdfsContext context, TrinoHdfsFileSystemStats stats)
    {
        this.environment = requireNonNull(environment, "environment is null");
        this.context = requireNonNull(context, "context is null");
        this.stats = requireNonNull(stats, "stats is null");
    }

    @Override
    public TrinoInputFile newInputFile(Location location)
    {
        return new HdfsInputFile(location, null, null, environment, context, stats.getOpenFileCalls());
    }

    @Override
    public TrinoInputFile newInputFile(Location location, long length)
    {
        return new HdfsInputFile(location, length, null, environment, context, stats.getOpenFileCalls());
    }

    @Override
    public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
    {
        return new HdfsInputFile(location, length, lastModified, environment, context, stats.getOpenFileCalls());
    }

    @Override
    public TrinoOutputFile newOutputFile(Location location)
    {
        return new HdfsOutputFile(location, environment, context, stats.getCreateFileCalls());
    }

    @Override
    public void deleteFile(Location location)
            throws IOException
    {
        location.verifyValidFileLocation();
        stats.getDeleteFileCalls().newCall();
        Path file = hadoopPath(location);
        FileSystem fileSystem = environment.getFileSystem(context, file);
        environment.doAs(context.getIdentity(), () -> {
            try (TimeStat.BlockTimer _ = stats.getDeleteFileCalls().time()) {
                if (hierarchical(fileSystem, location) && !fileSystem.getFileStatus(file).isFile()) {
                    throw new IOException("Location is not a file");
                }
                if (!fileSystem.delete(file, false)) {
                    throw new IOException("delete failed");
                }
                return null;
            }
            catch (FileNotFoundException _) {
                return null;
            }
            catch (IOException e) {
                stats.getDeleteFileCalls().recordException(e);
                throw new IOException("Delete file %s failed: %s".formatted(location, e.getMessage()), e);
            }
        });
    }

    @Override
    public void deleteFiles(Collection<Location> locations)
            throws IOException
    {
        Map<Path, List<Path>> pathsGroupedByDirectory = locations.stream().collect(
                groupingBy(
                        location -> hadoopPath(location.parentDirectory()),
                        mapping(HadoopPaths::hadoopPath, toList())));
        for (Entry<Path, List<Path>> directoryWithPaths : pathsGroupedByDirectory.entrySet()) {
            FileSystem rawFileSystem = getRawFileSystem(environment.getFileSystem(context, directoryWithPaths.getKey()));
            environment.doAs(context.getIdentity(), () -> {
                for (Path path : directoryWithPaths.getValue()) {
                    stats.getDeleteFileCalls().newCall();
                    try (TimeStat.BlockTimer _ = stats.getDeleteFileCalls().time()) {
                        rawFileSystem.delete(path, false);
                    }
                    catch (IOException e) {
                        stats.getDeleteFileCalls().recordException(e);
                        throw e;
                    }
                }
                return null;
            });
        }
    }

    @Override
    public void deleteDirectory(Location location)
            throws IOException
    {
        stats.getDeleteDirectoryCalls().newCall();
        Path directory = hadoopPath(location);
        FileSystem fileSystem = environment.getFileSystem(context, directory);
        environment.doAs(context.getIdentity(), () -> {
            try (TimeStat.BlockTimer _ = stats.getDeleteDirectoryCalls().time()) {
                // recursive delete on the root directory must be handled manually
                if (location.path().isEmpty()) {
                    for (FileStatus status : fileSystem.listStatus(directory)) {
                        if (!fileSystem.delete(status.getPath(), true) && fileSystem.exists(status.getPath())) {
                            throw new IOException("delete failed");
                        }
                    }
                    return null;
                }
                if (hierarchical(fileSystem, location) && !fileSystem.getFileStatus(directory).isDirectory()) {
                    throw new IOException("Location is not a directory");
                }
                if (!fileSystem.delete(directory, true) && fileSystem.exists(directory)) {
                    throw new IOException("delete failed");
                }
                return null;
            }
            catch (FileNotFoundException e) {
                return null;
            }
            catch (IOException e) {
                stats.getDeleteDirectoryCalls().recordException(e);
                throw new IOException("Delete directory %s failed %s".formatted(location, e.getMessage()), e);
            }
        });
    }

    @Override
    public void renameFile(Location source, Location target)
            throws IOException
    {
        source.verifyValidFileLocation();
        target.verifyValidFileLocation();

        stats.getRenameFileCalls().newCall();
        Path sourcePath = hadoopPath(source);
        Path targetPath = hadoopPath(target);
        FileSystem fileSystem = environment.getFileSystem(context, sourcePath);

        environment.doAs(context.getIdentity(), () -> {
            try (TimeStat.BlockTimer _ = stats.getRenameFileCalls().time()) {
                if (!fileSystem.getFileStatus(sourcePath).isFile()) {
                    throw new IOException("Source location is not a file");
                }
                // local file system allows renaming onto an existing file
                if (fileSystem.exists(targetPath)) {
                    throw new IOException("Target location already exists");
                }
                if (!fileSystem.rename(sourcePath, targetPath)) {
                    throw new IOException("rename failed");
                }
                return null;
            }
            catch (IOException e) {
                stats.getRenameFileCalls().recordException(e);
                throw new IOException("File rename from %s to %s failed: %s".formatted(source, target, e.getMessage()), e);
            }
        });
    }

    @Override
    // Warning: HDFS does not guarantee order of the returned files for local ViewFS which breaks the contract of this method.
    public FileIterator listFiles(Location location)
            throws IOException
    {
        stats.getListFilesCalls().newCall();
        Path directory = hadoopPath(location);
        FileSystem fileSystem = environment.getFileSystem(context, directory);
        return environment.doAs(context.getIdentity(), () -> {
            try (TimeStat.BlockTimer _ = stats.getListFilesCalls().time()) {
                return new HdfsFileIterator(location, directory, fileSystem.listFiles(directory, true));
            }
            catch (FileNotFoundException e) {
                return FileIterator.empty();
            }
            catch (IOException e) {
                stats.getListFilesCalls().recordException(e);
                throw new IOException("List files for %s failed: %s".formatted(location, e.getMessage()), e);
            }
        });
    }

    @Override
    public Optional<Boolean> directoryExists(Location location)
            throws IOException
    {
        stats.getDirectoryExistsCalls().newCall();
        Path directory = hadoopPath(location);
        FileSystem fileSystem = environment.getFileSystem(context, directory);

        if (location.path().isEmpty()) {
            return Optional.of(true);
        }

        return environment.doAs(context.getIdentity(), () -> {
            try (TimeStat.BlockTimer _ = stats.getDirectoryExistsCalls().time()) {
                if (!hierarchical(fileSystem, location)) {
                    try {
                        if (fileSystem.listStatusIterator(directory).hasNext()) {
                            return Optional.of(true);
                        }
                        return Optional.empty();
                    }
                    catch (FileNotFoundException e) {
                        return Optional.empty();
                    }
                }

                FileStatus fileStatus = fileSystem.getFileStatus(directory);
                return Optional.of(fileStatus.isDirectory());
            }
            catch (FileNotFoundException e) {
                return Optional.of(false);
            }
            catch (IOException e) {
                stats.getListFilesCalls().recordException(e);
                throw new IOException("Directory exists check for %s failed: %s".formatted(location, e.getMessage()), e);
            }
        });
    }

    @Override
    public void createDirectory(Location location)
            throws IOException
    {
        stats.getCreateDirectoryCalls().newCall();
        Path directory = hadoopPath(location);
        FileSystem fileSystem = environment.getFileSystem(context, directory);

        environment.doAs(context.getIdentity(), () -> {
            if (!hierarchical(fileSystem, location)) {
                return null;
            }
            Optional<FsPermission> permission = environment.getNewDirectoryPermissions();
            try (TimeStat.BlockTimer _ = stats.getCreateDirectoryCalls().time()) {
                if (!fileSystem.mkdirs(directory, permission.orElse(null))) {
                    throw new IOException("mkdirs failed");
                }
                // explicitly set permission since the default umask overrides it on creation
                if (permission.isPresent()) {
                    fileSystem.setPermission(directory, permission.get());
                }
            }
            catch (IOException e) {
                stats.getCreateDirectoryCalls().recordException(e);
                throw new IOException("Create directory %s failed: %s".formatted(location, e.getMessage()), e);
            }
            return null;
        });
    }

    @Override
    public void renameDirectory(Location source, Location target)
            throws IOException
    {
        stats.getRenameDirectoryCalls().newCall();
        Path sourcePath = hadoopPath(source);
        Path targetPath = hadoopPath(target);
        FileSystem fileSystem = environment.getFileSystem(context, sourcePath);

        environment.doAs(context.getIdentity(), () -> {
            try (TimeStat.BlockTimer _ = stats.getRenameDirectoryCalls().time()) {
                if (!hierarchical(fileSystem, source)) {
                    throw new IOException("Non-hierarchical file system '%s' does not support directory renames".formatted(fileSystem.getScheme()));
                }
                if (!fileSystem.getFileStatus(sourcePath).isDirectory()) {
                    throw new IOException("Source location is not a directory");
                }
                if (fileSystem.exists(targetPath)) {
                    throw new IOException("Target location already exists");
                }
                if (!fileSystem.rename(sourcePath, targetPath)) {
                    throw new IOException("rename failed");
                }
                return null;
            }
            catch (IOException e) {
                stats.getRenameDirectoryCalls().recordException(e);
                throw new IOException("Directory rename from %s to %s failed: %s".formatted(source, target, e.getMessage()), e);
            }
        });
    }

    @Override
    public Set<Location> listDirectories(Location location)
            throws IOException
    {
        stats.getListDirectoriesCalls().newCall();
        Path directory = hadoopPath(location);
        FileSystem fileSystem = environment.getFileSystem(context, directory);
        return environment.doAs(context.getIdentity(), () -> {
            try (TimeStat.BlockTimer _ = stats.getListDirectoriesCalls().time()) {
                FileStatus[] files = fileSystem.listStatus(directory);
                if (files.length == 0) {
                    return ImmutableSet.of();
                }
                if (files[0].getPath().equals(directory)) {
                    throw new IOException("Location is a file, not a directory: " + location);
                }
                return Stream.of(files)
                        .filter(FileStatus::isDirectory)
                        .map(file -> listedLocation(location, directory, file.getPath()))
                        .map(file -> file.appendSuffix("/"))
                        .collect(toImmutableSet());
            }
            catch (FileNotFoundException e) {
                return ImmutableSet.of();
            }
            catch (IOException e) {
                stats.getListDirectoriesCalls().recordException(e);
                throw new IOException("List directories for %s failed: %s".formatted(location, e.getMessage()), e);
            }
        });
    }

    @Override
    public Optional<Location> createTemporaryDirectory(Location targetLocation, String temporaryPrefix, String relativePrefix)
            throws IOException
    {
        checkArgument(!relativePrefix.contains("/"), "relativePrefix must not contain slash");
        stats.getCreateTemporaryDirectoryCalls().newCall();
        Path targetPath = hadoopPath(targetLocation);
        FileSystem fileSystem = environment.getFileSystem(context, targetPath);

        return environment.doAs(context.getIdentity(), () -> {
            try (TimeStat.BlockTimer _ = stats.getCreateTemporaryDirectoryCalls().time()) {
                FileSystem rawFileSystem = getRawFileSystem(fileSystem);

                // use relative temporary directory on ViewFS
                String prefix = (rawFileSystem instanceof ViewFileSystem) ? relativePrefix : temporaryPrefix;

                // create a temporary directory on the same file system
                Path temporaryRoot = new Path(targetPath, prefix);
                Path temporaryPath = new Path(temporaryRoot, randomUUID().toString());
                Location temporaryLocation = Location.of(temporaryPath.toString());

                if (!hierarchical(fileSystem, temporaryLocation)) {
                    // Fail as with ViewDistributedFileSystem
                    if (rawFileSystem instanceof ViewFileSystemOverloadScheme) {
                        throw stagingNotSupported(targetPath, null);
                    }
                    return Optional.empty();
                }

                if (rawFileSystem instanceof DistributedFileSystem distributedFileSystem) {
                    // files cannot be moved between encryption zones
                    if (encryptionZone(distributedFileSystem, targetPath) != null) {
                        return Optional.empty();
                    }
                    // The absolute temporary prefix can resolve to a different mount link than the target, and ViewFS
                    // supports encryption zones only for mount links to HDFS. Fail before any data is written.
                    if (rawFileSystem instanceof ViewDistributedFileSystem) {
                        try {
                            distributedFileSystem.getEZForPath(temporaryRoot);
                        }
                        catch (UnsupportedOperationException e) {
                            throw stagingNotSupported(temporaryRoot, e);
                        }
                        catch (IOException _) {
                            // For example, no read access to the staging root, which creating the directory does not need
                        }
                    }
                }

                Optional<FsPermission> permission = environment.getNewDirectoryPermissions();
                if (!fileSystem.mkdirs(temporaryPath, permission.orElse(null))) {
                    throw new IOException("mkdirs failed for " + temporaryPath);
                }
                // explicitly set permission since the default umask overrides it on creation
                if (permission.isPresent()) {
                    fileSystem.setPermission(temporaryPath, permission.get());
                }

                return Optional.of(temporaryLocation);
            }
            catch (IOException e) {
                stats.getCreateTemporaryDirectoryCalls().recordException(e);
                throw new IOException("Create temporary directory for %s failed: %s".formatted(targetLocation, e.getMessage()), e);
            }
        });
    }

    private static EncryptionZone encryptionZone(DistributedFileSystem fileSystem, Path path)
            throws IOException
    {
        try {
            return fileSystem.getEZForPath(path);
        }
        catch (UnsupportedOperationException e) {
            // ViewFS overload scheme on hdfs:// does not support encryption zones for mount links to other file systems, such as object storage
            throw stagingNotSupported(path, e);
        }
    }

    private static IOException stagingNotSupported(Path path, Throwable cause)
    {
        return new IOException(
                """
                Temporary staging directory is not supported for %s, which ViewFS resolves to a file system other than HDFS. \
                Set hive.temporary-staging-directory-enabled=false to write directly to the target location""".formatted(path),
                cause);
    }

    private boolean hierarchical(FileSystem fileSystem, Location rootLocation)
    {
        // The ViewFS overload scheme (ViewFileSystemOverloadScheme) reports the hdfs scheme also for mount links to
        // other file systems, such as object storage, so probe ViewFS like other file systems
        FileSystem rawFileSystem = getRawFileSystem(fileSystem);
        if ("hdfs".equals(fileSystem.getScheme()) && !(rawFileSystem instanceof ViewFileSystem)) {
            return true;
        }

        // Cache the result for each ViewFS mount link, as they can have different target file systems
        Optional<String> mountPoint = Optional.empty();
        boolean cacheable = true;
        if (rawFileSystem instanceof ViewFileSystem viewFileSystem) {
            mountPoint = mountPoint(viewFileSystem.getMountPoints(), hadoopPath(rootLocation))
                    .map(link -> link.getMountedOnPath().toUri().getPath());
            // ViewFS does not list regex mount links, and resolves them first
            cacheable = !hasRegexMountLinks(viewFileSystem);
        }
        HierarchicalCacheKey cacheKey = new HierarchicalCacheKey(fileSystem, mountPoint);

        if (cacheable) {
            Boolean cachedResult = hierarchicalFileSystemCache.get(cacheKey);
            if (cachedResult != null) {
                return cachedResult;
            }
        }

        // Hierarchical file systems will fail to list directories which do not exist.
        // Object store file systems like S3 will allow these kinds of operations.
        // Attempt to list a path which does not exist to know which one we have.
        try {
            fileSystem.listStatus(hadoopPath(rootLocation.appendPath(UUID.randomUUID().toString())));
            if (cacheable) {
                hierarchicalFileSystemCache.putIfAbsent(cacheKey, false);
            }
            return false;
        }
        catch (IOException e) {
            // Being overly broad to avoid throwing an exception with the random UUID path in it.
            // Instead, defer to later calls to fail with a more appropriate message.
            if (cacheable) {
                hierarchicalFileSystemCache.putIfAbsent(cacheKey, true);
            }
            return true;
        }
    }

    private boolean hasRegexMountLinks(ViewFileSystem fileSystem)
    {
        return regexMountLinksCache.computeIfAbsent(fileSystem, _ ->
                !fileSystem.getConf().getValByRegex("^fs\\.viewfs\\.mounttable\\..+\\.linkRegex\\.").isEmpty());
    }

    // FileSystem does not override equals, so file systems are compared by identity
    private record HierarchicalCacheKey(FileSystem fileSystem, Optional<String> mountPoint)
    {
        private HierarchicalCacheKey
        {
            requireNonNull(fileSystem, "fileSystem is null");
            requireNonNull(mountPoint, "mountPoint is null");
        }
    }

    static <T extends Throwable> T withCause(T throwable, Throwable cause)
    {
        throwable.initCause(cause);
        return throwable;
    }

    /**
     * Returns the ViewFS mount link that serves the path, or empty if the path is outside the mount links.
     */
    private static Optional<MountPoint> mountPoint(MountPoint[] mountPoints, Path path)
    {
        if (mountPoints == null) {
            return Optional.empty();
        }
        String pathString = path.toUri().getPath();
        // The innermost of nested mount links serves the path
        return Arrays.stream(mountPoints)
                .filter(mountPoint -> isWithin(pathString, mountPoint.getMountedOnPath().toUri().getPath()))
                .max(comparingInt(mountPoint -> mountPoint.getMountedOnPath().toUri().getPath().length()));
    }

    private static boolean isWithin(String path, String directory)
    {
        if (directory.equals("/")) {
            return true;
        }
        return path.equals(directory) || path.startsWith(directory + "/");
    }
}
