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

import com.google.common.collect.ImmutableSet;
import io.airlift.units.Duration;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.UriLocation;
import io.trino.filesystem.encryption.EncryptionKey;
import io.trino.filesystem.viewfs.ViewFsConfiguration.MountTableEntry;
import io.trino.filesystem.viewfs.ViewFsConfiguration.MountTableMatch;
import io.trino.filesystem.viewfs.ViewFsMountTable.ChildMount;
import io.trino.filesystem.viewfs.ViewFsMountTable.InternalDirectory;
import io.trino.filesystem.viewfs.ViewFsMountTable.LinkType;
import io.trino.filesystem.viewfs.ViewFsMountTable.Node;
import io.trino.filesystem.viewfs.ViewFsMountTable.NotInMountPoint;
import io.trino.filesystem.viewfs.ViewFsMountTable.ResolveResult;
import io.trino.filesystem.viewfs.ViewFsMountTable.ResolvedLink;
import io.trino.spi.metrics.Metrics;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static io.trino.filesystem.TrinoFileSystem.checkStartingFrom;
import static io.trino.filesystem.viewfs.ViewFsConfiguration.withAbsolutePath;
import static io.trino.filesystem.viewfs.ViewFsMountTable.appendRelativePath;
import static io.trino.filesystem.viewfs.ViewFsMountTable.collapseRepeatedSlashes;
import static io.trino.filesystem.viewfs.ViewFsMountTable.descendantMounts;
import static io.trino.filesystem.viewfs.ViewFsMountTable.intermediateDirectoryPaths;
import static io.trino.filesystem.viewfs.ViewFsMountTable.stripTrailingSlash;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public final class ViewFileSystem
        implements TrinoFileSystem
{
    private final ViewFsConfiguration configuration;
    private final TrinoFileSystem delegate;

    public ViewFileSystem(ViewFsConfiguration configuration, TrinoFileSystem delegate)
    {
        this.configuration = requireNonNull(configuration, "configuration is null");
        this.delegate = requireNonNull(delegate, "delegate is null");
    }

    @Override
    public TrinoInputFile newInputFile(Location location)
    {
        return resolveInputFile(location, delegate::newInputFile);
    }

    @Override
    public TrinoInputFile newEncryptedInputFile(Location location, EncryptionKey key)
    {
        requireNonNull(key, "key is null");
        return resolveInputFile(location, resolved -> delegate.newEncryptedInputFile(resolved, key));
    }

    @Override
    public TrinoInputFile newInputFile(Location location, long length)
    {
        checkArgument(length >= 0, "length is negative");
        return resolveInputFile(location, resolved -> delegate.newInputFile(resolved, length));
    }

    @Override
    public TrinoInputFile newEncryptedInputFile(Location location, long length, EncryptionKey key)
    {
        checkArgument(length >= 0, "length is negative");
        requireNonNull(key, "key is null");
        return resolveInputFile(location, resolved -> delegate.newEncryptedInputFile(resolved, length, key));
    }

    @Override
    public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
    {
        checkArgument(length >= 0, "length is negative");
        requireNonNull(lastModified, "lastModified is null");
        return resolveInputFile(location, resolved -> delegate.newInputFile(resolved, length, lastModified));
    }

    @Override
    public TrinoInputFile newEncryptedInputFile(Location location, long length, Instant lastModified, EncryptionKey key)
    {
        checkArgument(length >= 0, "length is negative");
        requireNonNull(lastModified, "lastModified is null");
        requireNonNull(key, "key is null");
        return resolveInputFile(location, resolved -> delegate.newEncryptedInputFile(resolved, length, lastModified, key));
    }

    @Override
    public TrinoOutputFile newOutputFile(Location location)
    {
        return resolveOutputFile(location, delegate::newOutputFile);
    }

    @Override
    public TrinoOutputFile newEncryptedOutputFile(Location location, EncryptionKey key)
    {
        requireNonNull(key, "key is null");
        return resolveOutputFile(location, resolved -> delegate.newEncryptedOutputFile(resolved, key));
    }

    @Override
    public void deleteFile(Location location)
            throws IOException
    {
        Optional<MountTableMatch> match = configuration.match(location);
        if (match.isEmpty()) {
            delegate.deleteFile(location);
            return;
        }
        location.verifyValidFileLocation();
        ViewFsMountTable mountTable = requireMountTable(match.get(), location);
        switch (mountTable.resolve(match.get().effectiveLocation().path())) {
            case ResolvedLink resolved -> {
                if (resolved.hasChildMounts()) {
                    throw new IOException("Cannot delete ViewFS directory containing nested mount points: " + location);
                }
                if (resolved.isMountPointRoot() && resolved.mountLink().type() == LinkType.SINGLE) {
                    throw new IOException("Cannot delete ViewFS mount point: " + location);
                }
                if (isDirectoryTarget(resolved.targetLocation())) {
                    throw new IOException("Location is a ViewFS directory, not a file: " + location);
                }
                delegate.deleteFile(resolved.targetLocation());
            }
            case InternalDirectory _ -> throw new IOException("Location is a ViewFS internal directory, not a file: " + location);
            case NotInMountPoint _ -> {
                // Non-existent path: deleteFile is a no-op per TrinoFileSystem contract
            }
        }
    }

    @Override
    public void deleteFiles(Collection<Location> locations)
            throws IOException
    {
        List<Location> resolvedLocations = new ArrayList<>(locations.size());
        for (Location location : locations) {
            Optional<MountTableMatch> match = configuration.match(location);
            if (match.isEmpty()) {
                resolvedLocations.add(location);
                continue;
            }
            location.verifyValidFileLocation();
            ViewFsMountTable mountTable = requireMountTable(match.get(), location);
            switch (mountTable.resolve(match.get().effectiveLocation().path())) {
                case ResolvedLink resolved -> {
                    if (resolved.hasChildMounts()) {
                        throw new IOException("Cannot delete ViewFS directory containing nested mount points: " + location);
                    }
                    if (resolved.isMountPointRoot() && resolved.mountLink().type() == LinkType.SINGLE) {
                        throw new IOException("Cannot delete ViewFS mount point: " + location);
                    }
                    if (isDirectoryTarget(resolved.targetLocation())) {
                        throw new IOException("Location is a ViewFS directory, not a file: " + location);
                    }
                    resolvedLocations.add(resolved.targetLocation());
                }
                case InternalDirectory _ -> throw new IOException("Location is a ViewFS internal directory, not a file: " + location);
                case NotInMountPoint _ -> {
                    // Non-existent path: ignored per TrinoFileSystem contract
                }
            }
        }
        if (!resolvedLocations.isEmpty()) {
            delegate.deleteFiles(resolvedLocations);
        }
    }

    @Override
    public void deleteDirectory(Location location)
            throws IOException
    {
        Optional<MountTableMatch> match = configuration.match(location);
        if (match.isEmpty()) {
            delegate.deleteDirectory(location);
            return;
        }
        ViewFsMountTable mountTable = requireMountTable(match.get(), location);
        switch (mountTable.resolve(match.get().effectiveLocation().path())) {
            case ResolvedLink resolved -> {
                if (resolved.hasChildMounts()) {
                    throw new IOException("Cannot delete ViewFS directory containing nested mount points: " + location);
                }
                if (resolved.isMountPointRoot() && resolved.mountLink().type() == LinkType.SINGLE) {
                    throw new IOException("Cannot delete ViewFS mount point: " + location);
                }
                delegate.deleteDirectory(resolved.targetLocation());
            }
            case InternalDirectory internalDir -> {
                if (internalDir.normalizedPath().isEmpty()
                        && !internalDir.node().hasChildMounts()
                        && internalDir.fallbackTarget().isPresent()) {
                    delegate.deleteDirectory(internalDir.fallbackTarget().get());
                    return;
                }
                throw new IOException("Cannot delete ViewFS internal directory: " + location);
            }
            case NotInMountPoint _ -> {
                // Non-existent directory: deleteDirectory is a no-op per TrinoFileSystem contract
            }
        }
    }

    @Override
    public void renameFile(Location source, Location target)
            throws IOException
    {
        source.verifyValidFileLocation();
        target.verifyValidFileLocation();
        ResolvedRenamePair pair = resolveRenamePair(source, target);
        if (pair == null) {
            delegate.renameFile(source, target);
            return;
        }
        if (isDirectoryTarget(pair.sourceTarget())) {
            throw new IOException("Location is a ViewFS directory, not a file: " + source);
        }
        if (isDirectoryTarget(pair.targetTarget())) {
            throw new IOException("Location is a ViewFS directory, not a file: " + target);
        }
        try {
            delegate.renameFile(pair.sourceTarget(), pair.targetTarget());
        }
        catch (IOException e) {
            throw wrapRenameException("File", source, target, e);
        }
    }

    @Override
    public void renameDirectory(Location source, Location target)
            throws IOException
    {
        ResolvedRenamePair pair = resolveRenamePair(source, target);
        if (pair == null) {
            delegate.renameDirectory(source, target);
            return;
        }
        try {
            delegate.renameDirectory(pair.sourceTarget(), pair.targetTarget());
        }
        catch (IOException e) {
            throw wrapRenameException("Directory", source, target, e);
        }
    }

    private static IOException wrapRenameException(String kind, Location source, Location target, IOException e)
    {
        if (e instanceof FileAlreadyExistsException) {
            FileAlreadyExistsException wrapped = new FileAlreadyExistsException(source.toString(), target.toString(), e.getMessage());
            wrapped.initCause(e);
            return wrapped;
        }
        if (e instanceof FileNotFoundException) {
            FileNotFoundException wrapped = new FileNotFoundException("%s rename from %s to %s failed: %s".formatted(kind, source, target, e.getMessage()));
            wrapped.initCause(e);
            return wrapped;
        }
        if (e.getClass() == IOException.class) {
            return new IOException("%s rename from %s to %s failed: %s".formatted(kind, source, target, e.getMessage()), e);
        }
        return e;
    }

    private ResolvedRenamePair resolveRenamePair(Location source, Location target)
            throws IOException
    {
        Optional<MountTableMatch> sourceMatch = configuration.match(source);
        Optional<MountTableMatch> targetMatch = configuration.match(target);
        if (sourceMatch.isEmpty() && targetMatch.isEmpty()) {
            return null;
        }
        if (sourceMatch.isEmpty() || targetMatch.isEmpty()) {
            throw new IOException("Cannot rename across different file systems: %s -> %s".formatted(source, target));
        }

        ViewFsMountTable sourceTable = requireMountTable(sourceMatch.get(), source);
        ViewFsMountTable targetTable = requireMountTable(targetMatch.get(), target);
        if (!sourceTable.name().equals(targetTable.name())
                || !sameScheme(sourceMatch.get().effectiveLocation(), targetMatch.get().effectiveLocation())) {
            throw new IOException("Cannot rename across different ViewFS mount tables: %s -> %s".formatted(source, target));
        }

        ResolvedLink sourceResolved = requireRenamableLink(sourceTable.resolve(sourceMatch.get().effectiveLocation().path()), source);
        ResolvedLink targetResolved = requireRenamableLink(targetTable.resolve(targetMatch.get().effectiveLocation().path()), target);

        if (!sourceTable.areRenameCompatible(sourceResolved.mountLink(), targetResolved.mountLink())) {
            throw new IOException("Renames across mount points are not supported: %s -> %s".formatted(source, target));
        }
        return new ResolvedRenamePair(sourceResolved.targetLocation(), targetResolved.targetLocation());
    }

    private static ResolvedLink requireRenamableLink(ResolveResult result, Location location)
            throws IOException
    {
        return switch (result) {
            case ResolvedLink resolved -> {
                if (resolved.isMountPointRoot() && resolved.mountLink().type() == LinkType.SINGLE) {
                    throw new IOException("Cannot rename ViewFS mount point: " + location);
                }
                if (resolved.hasChildMounts()) {
                    throw new IOException("Cannot rename ViewFS directory containing nested mount points: " + location);
                }
                yield resolved;
            }
            case InternalDirectory _ -> throw new IOException("Cannot rename ViewFS internal directory: " + location);
            case NotInMountPoint _ -> throw new IOException("Location is not inside any ViewFS mount point: " + location);
        };
    }

    @Override
    public FileIterator listFiles(Location location)
            throws IOException
    {
        return listFilesStartingFrom(location, "");
    }

    @Override
    public FileIterator listFilesStartingFrom(Location location, String startingFrom)
            throws IOException
    {
        checkStartingFrom(startingFrom);
        Optional<MountTableMatch> match = configuration.match(location);
        if (match.isEmpty()) {
            return startingFrom.isEmpty() ? delegate.listFiles(location) : delegate.listFilesStartingFrom(location, startingFrom);
        }
        ViewFsMountTable mountTable = requireMountTable(match.get(), location);
        return listFilesForResult(mountTable, location, mountTable.resolve(match.get().effectiveLocation().path()), startingFrom);
    }

    private FileIterator listFilesForResult(ViewFsMountTable mountTable, Location virtualLocation, ResolveResult result, String startingFrom)
            throws IOException
    {
        return switch (result) {
            case NotInMountPoint _ -> FileIterator.empty();
            case ResolvedLink resolved -> {
                if (!resolved.hasChildMounts()) {
                    FileIterator underlying = startingFrom.isEmpty()
                            ? delegate.listFiles(resolved.targetLocation())
                            : delegate.listFilesStartingFrom(resolved.targetLocation(), startingFrom);
                    if (mountTable.hasRegexLinks()) {
                        yield new ShadowFilteringFileIterator(mountTable, virtualLocation, resolved.targetLocation(), List.of(), Set.of(), underlying);
                    }
                    yield new RewritingFileIterator(virtualLocation, resolved.targetLocation(), underlying);
                }
                yield listCompositeFiles(mountTable, virtualLocation, resolved.matchedNode().orElseThrow(), Optional.of(resolved.targetLocation()), startingFrom);
            }
            case InternalDirectory internalDir -> listCompositeFiles(mountTable, virtualLocation, internalDir.node(), internalDir.fallbackTarget(), startingFrom);
        };
    }

    private FileIterator listCompositeFiles(
            ViewFsMountTable mountTable,
            Location virtualLocation,
            Node node,
            Optional<Location> baseTarget,
            String startingFrom)
            throws IOException
    {
        List<ChildMount> childMounts = descendantMounts(node);
        List<String> shadowedPrefixes = childMounts.stream()
                .map(ChildMount::relativePath)
                .toList();
        Set<String> intermediateDirs = intermediateDirectoryPaths(node);

        List<FileIterator> iterators = new ArrayList<>();

        for (ChildMount childMount : childMounts) {
            String childRelativePath = childMount.relativePath();
            Optional<String> childStartingFrom = childStartingFrom(childRelativePath, startingFrom);
            if (childStartingFrom.isEmpty()) {
                continue;
            }
            Location childVirtualLocation = appendRelativePath(virtualLocation, childRelativePath, false);
            ResolvedLink childResolved = new ResolvedLink(
                    childMount.link(),
                    childMount.link().targetLocation(),
                    "",
                    Optional.of(childMount.node()));
            iterators.add(listFilesForResult(mountTable, childVirtualLocation, childResolved, childStartingFrom.get()));
        }

        if (baseTarget.isPresent()) {
            FileIterator baseUnderlying = startingFrom.isEmpty()
                    ? delegate.listFiles(baseTarget.get())
                    : delegate.listFilesStartingFrom(baseTarget.get(), startingFrom);
            if (!shadowedPrefixes.isEmpty() || !intermediateDirs.isEmpty() || mountTable.hasRegexLinks()) {
                iterators.add(new ShadowFilteringFileIterator(mountTable, virtualLocation, baseTarget.get(), shadowedPrefixes, intermediateDirs, baseUnderlying));
            }
            else {
                iterators.add(new RewritingFileIterator(virtualLocation, baseTarget.get(), baseUnderlying));
            }
        }

        if (iterators.isEmpty()) {
            return FileIterator.empty();
        }
        if (iterators.size() == 1) {
            return iterators.getFirst();
        }
        return new MergingFileIterator(iterators);
    }

    /**
     * Computes the {@code startingFrom} bound to pass to a child mount at {@code childRelativePath},
     * or returns empty if every path under {@code childRelativePath + "/"} is strictly less than {@code startingFrom}.
     */
    private static Optional<String> childStartingFrom(String childRelativePath, String startingFrom)
    {
        if (startingFrom.isEmpty()) {
            return Optional.of("");
        }
        String childPrefix = childRelativePath + "/";
        if (startingFrom.startsWith(childPrefix)) {
            return Optional.of(startingFrom.substring(childPrefix.length()));
        }
        if (childPrefix.compareTo(startingFrom) < 0) {
            // Every path under childPrefix starts with childPrefix, which is lexicographically before startingFrom
            return Optional.empty();
        }
        return Optional.of("");
    }

    @Override
    public Optional<Boolean> directoryExists(Location location)
            throws IOException
    {
        Optional<MountTableMatch> match = configuration.match(location);
        if (match.isEmpty()) {
            return delegate.directoryExists(location);
        }
        ViewFsMountTable mountTable = requireMountTable(match.get(), location);
        if (location.path().isEmpty()) {
            return Optional.of(true);
        }
        return switch (mountTable.resolve(match.get().effectiveLocation().path())) {
            case ResolvedLink resolved -> resolved.hasChildMounts() ? Optional.of(true) : delegate.directoryExists(resolved.targetLocation());
            case InternalDirectory _ -> Optional.of(true);
            case NotInMountPoint _ -> Optional.of(false);
        };
    }

    @Override
    public void createDirectory(Location location)
            throws IOException
    {
        Optional<MountTableMatch> match = configuration.match(location);
        if (match.isEmpty()) {
            delegate.createDirectory(location);
            return;
        }
        ViewFsMountTable mountTable = requireMountTable(match.get(), location);
        switch (mountTable.resolve(match.get().effectiveLocation().path())) {
            case ResolvedLink resolved -> delegate.createDirectory(resolved.targetLocation());
            case InternalDirectory _ -> {
                // Virtual internal directory already exists
            }
            case NotInMountPoint _ -> throw new IOException("Cannot create directory outside ViewFS mount points: " + location);
        }
    }

    @Override
    public Set<Location> listDirectories(Location location)
            throws IOException
    {
        Optional<MountTableMatch> match = configuration.match(location);
        if (match.isEmpty()) {
            return delegate.listDirectories(location);
        }
        ViewFsMountTable mountTable = requireMountTable(match.get(), location);
        return switch (mountTable.resolve(match.get().effectiveLocation().path())) {
            case NotInMountPoint _ -> ImmutableSet.of();
            case ResolvedLink resolved -> {
                ImmutableSet.Builder<Location> directories = ImmutableSet.builder();
                for (Location physicalDirectory : delegate.listDirectories(resolved.targetLocation())) {
                    directories.add(rewriteDirectoryLocation(location, resolved.targetLocation(), physicalDirectory));
                }
                if (resolved.hasChildMounts()) {
                    for (String childName : resolved.matchedNode().orElseThrow().children().keySet()) {
                        directories.add(appendRelativePath(location, childName, true));
                    }
                }
                yield directories.build();
            }
            case InternalDirectory internalDir -> {
                ImmutableSet.Builder<Location> directories = ImmutableSet.builder();
                for (String childName : internalDir.node().children().keySet()) {
                    directories.add(appendRelativePath(location, childName, true));
                }
                if (internalDir.fallbackTarget().isPresent()) {
                    for (Location physicalDirectory : delegate.listDirectories(internalDir.fallbackTarget().get())) {
                        directories.add(rewriteDirectoryLocation(location, internalDir.fallbackTarget().get(), physicalDirectory));
                    }
                }
                yield directories.build();
            }
        };
    }

    @Override
    public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
            throws IOException
    {
        checkArgument(!relativePrefix.contains("/"), "relativePrefix must not contain slash");
        Optional<MountTableMatch> match = configuration.match(targetPath);
        if (match.isEmpty()) {
            return delegate.createTemporaryDirectory(targetPath, temporaryPrefix, relativePrefix);
        }
        ViewFsMountTable mountTable = requireMountTable(match.get(), targetPath);
        ResolveResult resolvedTargetResult = mountTable.resolve(match.get().effectiveLocation().path());
        ViewFsMountTable.MountLink targetMountLink;
        Location physicalTarget;
        switch (resolvedTargetResult) {
            case ResolvedLink targetResolved -> {
                targetMountLink = targetResolved.mountLink();
                physicalTarget = targetResolved.targetLocation();
            }
            case InternalDirectory internalDir when internalDir.fallbackLink().isPresent() && internalDir.fallbackTarget().isPresent() -> {
                targetMountLink = internalDir.fallbackLink().get();
                physicalTarget = internalDir.fallbackTarget().get();
            }
            default -> throw new IOException("Cannot create temporary directory for %s: not inside a ViewFS mount point".formatted(targetPath));
        }

        // If temporaryPrefix is absolute, check whether it resolves to a rename-compatible mount point
        // (including an internal directory backed by a rename-compatible linkFallback, e.g. /tmp with /tmp/viewfs/s3_data mounted).
        if (temporaryPrefix.startsWith("/")) {
            Location virtualTempRoot = withAbsolutePath(match.get().effectiveLocation(), temporaryPrefix);
            ResolveResult tempRootResult = mountTable.resolve(virtualTempRoot.path());
            Optional<Location> compatibleTempRoot = resolveCompatibleTempRoot(mountTable, targetMountLink, tempRootResult);
            if (compatibleTempRoot.isPresent()) {
                String physicalTempPrefix = "/" + compatibleTempRoot.get().path();
                Optional<Location> physicalTempDir = delegate.createTemporaryDirectory(physicalTarget, physicalTempPrefix, relativePrefix);
                if (physicalTempDir.isEmpty()) {
                    return Optional.empty();
                }
                Location callerTempRoot = targetPath.scheme().isEmpty() ? Location.of(temporaryPrefix) : virtualTempRoot;
                return Optional.of(rewriteTemporaryDirectory(
                        physicalTempDir.get(),
                        compatibleTempRoot.get(),
                        callerTempRoot,
                        physicalTarget,
                        targetPath));
            }
        }

        // Verify that a relative staging directory under targetPath resolves to the exact physical subdirectory
        // beneath physicalTarget (guards against a nested mount redirecting targetPath/<relativePrefix> elsewhere).
        Location virtualRelativeStaging = appendRelativePath(match.get().effectiveLocation(), relativePrefix, false);
        ResolveResult relativeStagingResult = mountTable.resolve(virtualRelativeStaging.path());
        Location expectedPhysicalRelativeStaging = appendRelativePath(physicalTarget, relativePrefix, false);
        if (!(relativeStagingResult instanceof ResolvedLink relativeResolved)
                || relativeResolved.hasChildMounts()
                || !mountTable.areRenameCompatible(targetMountLink, relativeResolved.mountLink())
                || !relativeResolved.targetLocation().equals(expectedPhysicalRelativeStaging)) {
            return Optional.empty();
        }

        // Non-absolute temporaryPrefix, or absolute temporaryPrefix resolved to a different/unmounted mount point.
        // For non-hierarchical targets (S3/GCS/flat Azure), delegate returns Optional.empty() (direct write).
        // For hierarchical targets that do not yet exist (e.g., managed CTAS), creating a subdirectory inside
        // targetPath would create targetPath prematurely and break directory rename at commit, so return empty.
        Optional<Boolean> targetExists = delegate.directoryExists(physicalTarget);
        if (targetExists.isEmpty() || !targetExists.get()) {
            return Optional.empty();
        }

        // Hierarchical target already exists: stage under targetPath using relativePrefix on the same mount point
        Optional<Location> physicalTempDir = delegate.createTemporaryDirectory(physicalTarget, relativePrefix, relativePrefix);
        return physicalTempDir.map(location -> rewriteLocation(targetPath, physicalTarget, location));
    }

    private static Optional<Location> resolveCompatibleTempRoot(
            ViewFsMountTable mountTable,
            ViewFsMountTable.MountLink targetMountLink,
            ResolveResult tempRootResult)
    {
        return switch (tempRootResult) {
            case ResolvedLink tempResolved -> mountTable.areRenameCompatible(targetMountLink, tempResolved.mountLink())
                    ? Optional.of(tempResolved.targetLocation())
                    : Optional.empty();
            case InternalDirectory internalDir -> internalDir.fallbackLink().isPresent()
                    && internalDir.fallbackTarget().isPresent()
                    && mountTable.areRenameCompatible(targetMountLink, internalDir.fallbackLink().get())
                    ? internalDir.fallbackTarget()
                    : Optional.empty();
            case NotInMountPoint _ -> Optional.empty();
        };
    }

    @Override
    public Optional<UriLocation> preSignedUri(Location location, Duration ttl)
            throws IOException
    {
        Optional<MountTableMatch> match = configuration.match(location);
        if (match.isEmpty()) {
            return delegate.preSignedUri(location, ttl);
        }
        return delegate.preSignedUri(resolveFileLocationIO(match.get(), location), ttl);
    }

    @Override
    public Optional<UriLocation> encryptedPreSignedUri(Location location, Duration ttl, EncryptionKey key)
            throws IOException
    {
        Optional<MountTableMatch> match = configuration.match(location);
        if (match.isEmpty()) {
            return delegate.encryptedPreSignedUri(location, ttl, key);
        }
        return delegate.encryptedPreSignedUri(resolveFileLocationIO(match.get(), location), ttl, key);
    }

    @Override
    public Metrics getMetrics()
    {
        return delegate.getMetrics();
    }

    private TrinoInputFile resolveInputFile(Location location, Function<Location, TrinoInputFile> factory)
    {
        Optional<MountTableMatch> match = configuration.match(location);
        if (match.isEmpty()) {
            return factory.apply(location);
        }
        location.verifyValidFileLocation();
        if (match.get().entry().isEmpty()) {
            return ViewInputFile.failing(location, "No ViewFS mount table '%s' configured for location: %s".formatted(match.get().mountTableName(), location));
        }
        return switch (match.get().entry().get()) {
            case MountTableEntry.Error error -> ViewInputFile.failing(location, error.reason());
            case MountTableEntry.Unsupported unsupported -> ViewInputFile.failing(location, unsupported.reason());
            case MountTableEntry.Valid valid -> {
                ResolveResult resolvedResult;
                try {
                    resolvedResult = valid.mountTable().resolve(match.get().effectiveLocation().path());
                }
                catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Invalid ViewFS location %s: %s".formatted(location, e.getMessage()), e);
                }
                yield switch (resolvedResult) {
                    case ResolvedLink resolved -> (resolved.hasChildMounts() || isDirectoryTarget(resolved.targetLocation()))
                            ? ViewInputFile.nonExistent(location)
                            : new ViewInputFile(location, factory.apply(resolved.targetLocation()));
                    case InternalDirectory _, NotInMountPoint _ -> ViewInputFile.nonExistent(location);
                };
            }
        };
    }

    private TrinoOutputFile resolveOutputFile(Location location, Function<Location, TrinoOutputFile> factory)
    {
        Optional<MountTableMatch> match = configuration.match(location);
        if (match.isEmpty()) {
            return factory.apply(location);
        }
        location.verifyValidFileLocation();
        if (match.get().entry().isEmpty()) {
            return ViewOutputFile.failing(location, "No ViewFS mount table '%s' configured for location: %s".formatted(match.get().mountTableName(), location));
        }
        return switch (match.get().entry().get()) {
            case MountTableEntry.Error error -> ViewOutputFile.failing(location, error.reason());
            case MountTableEntry.Unsupported unsupported -> ViewOutputFile.failing(location, unsupported.reason());
            case MountTableEntry.Valid valid -> {
                ResolveResult resolvedResult;
                try {
                    resolvedResult = valid.mountTable().resolve(match.get().effectiveLocation().path());
                }
                catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Invalid ViewFS location %s: %s".formatted(location, e.getMessage()), e);
                }
                yield switch (resolvedResult) {
                    case ResolvedLink resolved -> {
                        if (resolved.hasChildMounts()) {
                            yield ViewOutputFile.failing(location, "Location is a ViewFS directory containing nested mount points: " + location);
                        }
                        if (isDirectoryTarget(resolved.targetLocation())) {
                            yield ViewOutputFile.failing(location, "Location is a ViewFS directory, not a file: " + location);
                        }
                        yield new ViewOutputFile(location, factory.apply(resolved.targetLocation()));
                    }
                    case InternalDirectory _ -> ViewOutputFile.failing(location, "Location is a ViewFS internal directory, not a file: " + location);
                    case NotInMountPoint _ -> ViewOutputFile.failing(location, "Location is not inside any ViewFS mount point: " + location);
                };
            }
        };
    }

    private static Location resolveFileLocationIO(MountTableMatch match, Location location)
            throws IOException
    {
        ViewFsMountTable mountTable = requireMountTable(match, location);
        return switch (mountTable.resolve(match.effectiveLocation().path())) {
            case ResolvedLink resolved -> {
                if (resolved.hasChildMounts()) {
                    throw new IOException("Location is a ViewFS directory containing nested mount points: " + location);
                }
                if (isDirectoryTarget(resolved.targetLocation())) {
                    throw new IOException("Location is a ViewFS directory, not a file: " + location);
                }
                yield resolved.targetLocation();
            }
            case InternalDirectory _ -> throw new IOException("Location is a ViewFS internal directory, not a file: " + location);
            case NotInMountPoint _ -> throw new IOException("Location is not inside any ViewFS mount point: " + location);
        };
    }

    private static boolean isDirectoryTarget(Location target)
    {
        return target.path().isEmpty() || target.path().endsWith("/");
    }

    private static ViewFsMountTable requireMountTable(MountTableMatch match, Location location)
            throws IOException
    {
        if (match.entry().isEmpty()) {
            throw new IOException("No ViewFS mount table '%s' configured for location: %s".formatted(match.mountTableName(), location));
        }
        return switch (match.entry().get()) {
            case MountTableEntry.Valid valid -> valid.mountTable();
            case MountTableEntry.Unsupported unsupported -> throw new IOException(unsupported.reason());
            case MountTableEntry.Error error -> throw new IOException(error.reason());
        };
    }

    private static boolean sameScheme(Location first, Location second)
    {
        return first.scheme().map(s -> s.toLowerCase(ENGLISH)).equals(second.scheme().map(s -> s.toLowerCase(ENGLISH)));
    }

    private static Location rewriteTemporaryDirectory(
            Location physicalTempDir,
            Location physicalTempRoot,
            Location virtualTempRoot,
            Location physicalTarget,
            Location virtualTarget)
    {
        String tempDirPath = stripTrailingSlash(physicalTempDir.path());
        String tempRootPath = stripTrailingSlash(physicalTempRoot.path());
        if (isPathUnder(tempDirPath, tempRootPath)) {
            return rewriteLocation(virtualTempRoot, physicalTempRoot, physicalTempDir);
        }
        return rewriteLocation(virtualTarget, physicalTarget, physicalTempDir);
    }

    private static boolean isPathUnder(String path, String root)
    {
        if (root.isEmpty()) {
            return true;
        }
        return path.equals(root) || path.startsWith(root + "/");
    }

    private static Location rewriteDirectoryLocation(Location virtualRoot, Location physicalRoot, Location physicalDirectory)
    {
        Location rewritten = rewriteLocation(virtualRoot, physicalRoot, physicalDirectory);
        if (!rewritten.path().isEmpty() && !rewritten.path().endsWith("/")) {
            rewritten = rewritten.appendSuffix("/");
        }
        return rewritten;
    }

    private static Location rewriteLocation(Location virtualRoot, Location physicalRoot, Location physicalLocation)
    {
        String physicalRootPath = physicalRoot.path();
        String physicalPath = physicalLocation.path();
        if (physicalRootPath.isEmpty()) {
            return appendRelativePath(virtualRoot, physicalPath, false);
        }
        String physicalRootPrefix = physicalRootPath.endsWith("/") ? physicalRootPath : physicalRootPath + "/";
        String relativeSuffix;
        if (physicalPath.equals(physicalRootPath) || physicalPath.equals(physicalRootPrefix)) {
            relativeSuffix = "";
        }
        else if (physicalPath.startsWith(physicalRootPrefix)) {
            relativeSuffix = physicalPath.substring(physicalRootPrefix.length());
        }
        else {
            // Hadoop Path-normalized responses (e.g. from HdfsFileSystem.createTemporaryDirectory) may collapse inner "//"
            String collapsedRoot = collapseRepeatedSlashes(physicalRootPath);
            String collapsedPrefix = collapsedRoot.endsWith("/") ? collapsedRoot : collapsedRoot + "/";
            if (physicalPath.equals(collapsedRoot) || physicalPath.equals(collapsedPrefix)) {
                relativeSuffix = "";
            }
            else {
                verify(physicalPath.startsWith(collapsedPrefix),
                        "Listed location [%s] is not under resolved root [%s] for virtual location [%s]",
                        physicalLocation,
                        physicalRoot,
                        virtualRoot);
                relativeSuffix = physicalPath.substring(collapsedPrefix.length());
            }
        }
        return appendRelativePath(virtualRoot, relativeSuffix, false);
    }

    private static String stripSingleTrailingSlash(String path)
    {
        return path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
    }

    private record ResolvedRenamePair(Location sourceTarget, Location targetTarget) {}

    private static final class RewritingFileIterator
            implements FileIterator
    {
        private final Location virtualRoot;
        private final Location physicalRoot;
        private final FileIterator delegate;

        private RewritingFileIterator(Location virtualRoot, Location physicalRoot, FileIterator delegate)
        {
            this.virtualRoot = virtualRoot;
            this.physicalRoot = physicalRoot;
            this.delegate = delegate;
        }

        @Override
        public boolean hasNext()
                throws IOException
        {
            return delegate.hasNext();
        }

        @Override
        public FileEntry next()
                throws IOException
        {
            FileEntry entry = delegate.next();
            Location rewritten = rewriteLocation(virtualRoot, physicalRoot, entry.location());
            return new FileEntry(rewritten, entry.length(), entry.lastModified(), entry.blocks(), entry.tags());
        }
    }

    private static final class ShadowFilteringFileIterator
            implements FileIterator
    {
        private final ViewFsMountTable mountTable;
        private final Location virtualRoot;
        private final Location physicalRoot;
        private final String virtualRootPath;
        private final List<String> shadowedPrefixes;
        private final Set<String> intermediateDirs;
        private final FileIterator delegate;
        private FileEntry nextEntry;

        private ShadowFilteringFileIterator(
                ViewFsMountTable mountTable,
                Location virtualRoot,
                Location physicalRoot,
                List<String> shadowedPrefixes,
                Set<String> intermediateDirs,
                FileIterator delegate)
        {
            this.mountTable = mountTable;
            this.virtualRoot = virtualRoot;
            this.physicalRoot = physicalRoot;
            this.virtualRootPath = stripSingleTrailingSlash(virtualRoot.path());
            this.shadowedPrefixes = shadowedPrefixes;
            this.intermediateDirs = intermediateDirs;
            this.delegate = delegate;
        }

        @Override
        public boolean hasNext()
                throws IOException
        {
            if (nextEntry != null) {
                return true;
            }
            while (delegate.hasNext()) {
                FileEntry physicalEntry = delegate.next();
                Location rewritten = rewriteLocation(virtualRoot, physicalRoot, physicalEntry.location());
                if (!isShadowed(rewritten, physicalEntry.location())) {
                    nextEntry = new FileEntry(rewritten, physicalEntry.length(), physicalEntry.lastModified(), physicalEntry.blocks(), physicalEntry.tags());
                    return true;
                }
            }
            return false;
        }

        @Override
        public FileEntry next()
                throws IOException
        {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            FileEntry result = nextEntry;
            nextEntry = null;
            return result;
        }

        private boolean isShadowed(Location virtualLocation, Location physicalLocation)
        {
            String path = virtualLocation.path();
            if (mountTable.hasRegexLinks()) {
                ResolveResult resolved = mountTable.resolve(path);
                if (!(resolved instanceof ResolvedLink resolvedLink) || !resolvedLink.targetLocation().equals(physicalLocation)) {
                    return true;
                }
            }
            String relative;
            if (virtualRootPath.isEmpty()) {
                relative = path;
            }
            else if (path.startsWith(virtualRootPath + "/")) {
                relative = path.substring(virtualRootPath.length() + 1);
            }
            else {
                return false;
            }
            while (relative.startsWith("/")) {
                relative = relative.substring(1);
            }
            String collapsedRelative = collapseRepeatedSlashes(relative);
            if (intermediateDirs.contains(collapsedRelative)) {
                return true;
            }
            for (String prefix : shadowedPrefixes) {
                if (collapsedRelative.equals(prefix) || collapsedRelative.startsWith(prefix + "/")) {
                    return true;
                }
            }
            return false;
        }
    }

    private static final class MergingFileIterator
            implements FileIterator
    {
        private final PriorityQueue<PeekingIterator> queue = new PriorityQueue<>(
                Comparator.comparing((PeekingIterator iterator) -> iterator.current.location().path())
                        .thenComparingInt(iterator -> iterator.priority));

        private MergingFileIterator(List<FileIterator> iterators)
                throws IOException
        {
            for (int i = 0; i < iterators.size(); i++) {
                FileIterator iterator = iterators.get(i);
                if (iterator.hasNext()) {
                    queue.add(new PeekingIterator(iterator, i, iterator.next()));
                }
            }
        }

        @Override
        public boolean hasNext()
        {
            return !queue.isEmpty();
        }

        @Override
        public FileEntry next()
                throws IOException
        {
            PeekingIterator smallest = queue.poll();
            if (smallest == null) {
                throw new NoSuchElementException();
            }
            FileEntry result = smallest.current;
            advanceAndRequeue(smallest);

            // Deduplicate identical virtual paths, keeping the highest-priority (earliest) iterator's entry
            while (!queue.isEmpty() && queue.peek().current.location().path().equals(result.location().path())) {
                advanceAndRequeue(queue.poll());
            }
            return result;
        }

        private void advanceAndRequeue(PeekingIterator iterator)
                throws IOException
        {
            if (iterator.delegate.hasNext()) {
                iterator.current = iterator.delegate.next();
                queue.add(iterator);
            }
        }

        private static final class PeekingIterator
        {
            private final FileIterator delegate;
            private final int priority;
            private FileEntry current;

            private PeekingIterator(FileIterator delegate, int priority, FileEntry current)
            {
                this.delegate = delegate;
                this.priority = priority;
                this.current = current;
            }
        }
    }
}
