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
package io.trino.filesystem.manager;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.units.Duration;
import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.FileMayHaveAlreadyExistedException;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.filesystem.UriLocation;
import io.trino.filesystem.encryption.EncryptionKey;
import io.trino.filesystem.manager.ViewFsFileSystemFactory.ResolvedLocation;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.spi.metrics.Metrics;
import jakarta.annotation.Nullable;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.filesystem.Locations.areDirectoryLocationsEquivalent;
import static java.util.Objects.requireNonNull;

/// Maps locations in ViewFS mount links to the target locations of the native delegate
/// file system, maps returned locations back to the ViewFS locations, and delegates
/// all other locations to the fallback Hadoop file system.
final class ViewFsFileSystem
        implements TrinoFileSystem
{
    private final Function<Location, Optional<ResolvedLocation>> mountTable;
    private final TrinoFileSystem delegate;
    private final TrinoFileSystem fallback;

    public ViewFsFileSystem(Function<Location, Optional<ResolvedLocation>> mountTable, TrinoFileSystem delegate, TrinoFileSystem fallback)
    {
        this.mountTable = requireNonNull(mountTable, "mountTable is null");
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.fallback = requireNonNull(fallback, "fallback is null");
    }

    @Override
    public TrinoInputFile newInputFile(Location location)
    {
        return resolveFile(location)
                .<TrinoInputFile>map(target -> new MountedInputFile(call(location, () -> delegate.newInputFile(target)), location))
                .orElseGet(() -> fallback.newInputFile(location));
    }

    @Override
    public TrinoInputFile newInputFile(Location location, long length)
    {
        return resolveFile(location)
                .<TrinoInputFile>map(target -> new MountedInputFile(call(location, () -> delegate.newInputFile(target, length)), location))
                .orElseGet(() -> fallback.newInputFile(location, length));
    }

    @Override
    public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
    {
        return resolveFile(location)
                .<TrinoInputFile>map(target -> new MountedInputFile(call(location, () -> delegate.newInputFile(target, length, lastModified)), location))
                .orElseGet(() -> fallback.newInputFile(location, length, lastModified));
    }

    @Override
    public TrinoOutputFile newOutputFile(Location location)
    {
        return resolveFile(location)
                .<TrinoOutputFile>map(target -> new MountedOutputFile(call(location, () -> delegate.newOutputFile(target)), location))
                .orElseGet(() -> fallback.newOutputFile(location));
    }

    @Override
    public TrinoInputFile newEncryptedInputFile(Location location, EncryptionKey key)
    {
        return resolveFile(location)
                .<TrinoInputFile>map(target -> new MountedInputFile(call(location, () -> delegate.newEncryptedInputFile(target, key)), location))
                .orElseGet(() -> fallback.newEncryptedInputFile(location, key));
    }

    @Override
    public TrinoInputFile newEncryptedInputFile(Location location, long length, EncryptionKey key)
    {
        return resolveFile(location)
                .<TrinoInputFile>map(target -> new MountedInputFile(call(location, () -> delegate.newEncryptedInputFile(target, length, key)), location))
                .orElseGet(() -> fallback.newEncryptedInputFile(location, length, key));
    }

    @Override
    public TrinoInputFile newEncryptedInputFile(Location location, long length, Instant lastModified, EncryptionKey key)
    {
        return resolveFile(location)
                .<TrinoInputFile>map(target -> new MountedInputFile(call(location, () -> delegate.newEncryptedInputFile(target, length, lastModified, key)), location))
                .orElseGet(() -> fallback.newEncryptedInputFile(location, length, lastModified, key));
    }

    @Override
    public TrinoOutputFile newEncryptedOutputFile(Location location, EncryptionKey key)
    {
        return resolveFile(location)
                .<TrinoOutputFile>map(target -> new MountedOutputFile(call(location, () -> delegate.newEncryptedOutputFile(target, key)), location))
                .orElseGet(() -> fallback.newEncryptedOutputFile(location, key));
    }

    @Override
    public void deleteFile(Location location)
            throws IOException
    {
        Optional<Location> target = resolveFileMutation(location);
        if (target.isEmpty()) {
            fallback.deleteFile(location);
            return;
        }
        try {
            delegate.deleteFile(target.get());
        }
        catch (IOException e) {
            throw wrapException(e, location);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, location);
        }
    }

    @Override
    public void deleteFiles(Collection<Location> locations)
            throws IOException
    {
        ImmutableList.Builder<Location> nativeLocations = ImmutableList.builder();
        ImmutableList.Builder<Location> nativeTargets = ImmutableList.builder();
        ImmutableList.Builder<Location> fallbackLocations = ImmutableList.builder();
        for (Location location : locations) {
            Optional<Location> target = resolveFileMutation(location);
            if (target.isPresent()) {
                nativeLocations.add(location);
                nativeTargets.add(target.get());
            }
            else {
                fallbackLocations.add(location);
            }
        }
        List<Location> nativeBatch = nativeTargets.build();
        if (!nativeBatch.isEmpty()) {
            List<Location> mountedLocations = nativeLocations.build();
            try {
                delegate.deleteFiles(nativeBatch);
            }
            catch (IOException e) {
                throw wrapBatchException(e, mountedLocations);
            }
            catch (IllegalArgumentException e) {
                throw wrapBatchException(e, mountedLocations);
            }
        }
        List<Location> fallbackBatch = fallbackLocations.build();
        if (!fallbackBatch.isEmpty()) {
            fallback.deleteFiles(fallbackBatch);
        }
    }

    @Override
    public void deleteDirectory(Location location)
            throws IOException
    {
        Optional<Location> target = resolveDirectoryMutation(location);
        if (target.isEmpty()) {
            fallback.deleteDirectory(location);
            return;
        }
        try {
            delegate.deleteDirectory(target.get());
        }
        catch (IOException e) {
            throw wrapException(e, location);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, location);
        }
    }

    @Override
    public void renameFile(Location source, Location target)
            throws IOException
    {
        Optional<RenameTargets> targets = resolveRename(source, target, true);
        if (targets.isEmpty()) {
            fallback.renameFile(source, target);
            return;
        }
        try {
            delegate.renameFile(targets.get().source(), targets.get().target());
        }
        catch (IOException e) {
            throw wrapException(e, source, target);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, source, target);
        }
    }

    @Override
    public FileIterator listFiles(Location location)
            throws IOException
    {
        Optional<ResolvedLocation> resolved = mountTable.apply(location);
        if (resolved.isEmpty()) {
            return fallback.listFiles(location);
        }
        Location target = resolved.get().target();
        try {
            return new MountedFileIterator(delegate.listFiles(target), location, target);
        }
        catch (IOException e) {
            throw wrapException(e, location);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, location);
        }
    }

    @Override
    public FileIterator listFilesStartingFrom(Location location, String startingFrom)
            throws IOException
    {
        Optional<ResolvedLocation> resolved = mountTable.apply(location);
        if (resolved.isEmpty()) {
            return fallback.listFilesStartingFrom(location, startingFrom);
        }
        Location target = resolved.get().target();
        try {
            return new MountedFileIterator(delegate.listFilesStartingFrom(target, startingFrom), location, target);
        }
        catch (IOException e) {
            throw wrapException(e, location);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, location);
        }
    }

    @Override
    public Optional<Boolean> directoryExists(Location location)
            throws IOException
    {
        Optional<ResolvedLocation> resolved = mountTable.apply(location);
        if (resolved.isEmpty()) {
            return fallback.directoryExists(location);
        }
        try {
            return delegate.directoryExists(resolved.get().target());
        }
        catch (IOException e) {
            throw wrapException(e, location);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, location);
        }
    }

    @Override
    public void createDirectory(Location location)
            throws IOException
    {
        Optional<ResolvedLocation> resolved = mountTable.apply(location);
        if (resolved.isEmpty()) {
            fallback.createDirectory(location);
            return;
        }
        try {
            delegate.createDirectory(resolved.get().target());
        }
        catch (IOException e) {
            throw wrapException(e, location);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, location);
        }
    }

    @Override
    public void renameDirectory(Location source, Location target)
            throws IOException
    {
        Optional<RenameTargets> targets = resolveRename(source, target, false);
        if (targets.isEmpty()) {
            fallback.renameDirectory(source, target);
            return;
        }
        try {
            delegate.renameDirectory(targets.get().source(), targets.get().target());
        }
        catch (IOException e) {
            throw wrapException(e, source, target);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, source, target);
        }
    }

    @Override
    public Set<Location> listDirectories(Location location)
            throws IOException
    {
        Optional<ResolvedLocation> resolved = mountTable.apply(location);
        if (resolved.isEmpty()) {
            return fallback.listDirectories(location);
        }
        Location target = resolved.get().target();
        String targetPrefix = normalizedPrefix(target);
        try {
            return delegate.listDirectories(target).stream()
                    .map(directory -> toMountedLocation(location, target, targetPrefix, directory))
                    .collect(toImmutableSet());
        }
        catch (IOException e) {
            throw wrapException(e, location);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, location);
        }
    }

    @Override
    public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
            throws IOException
    {
        Optional<ResolvedLocation> resolved = mountTable.apply(targetPath);
        if (resolved.isEmpty()) {
            return fallback.createTemporaryDirectory(targetPath, temporaryPrefix, relativePrefix);
        }
        // like Hadoop ViewFS, use the relative prefix so that the directory is in the same mount link
        checkArgument(!relativePrefix.contains("/") && !relativePrefix.equals(".") && !relativePrefix.equals(".."), "Invalid relative prefix: %s", relativePrefix);
        Location target = resolved.get().target();
        String targetPrefix = normalizedPrefix(target);
        try {
            return delegate.createTemporaryDirectory(target, relativePrefix, relativePrefix)
                    .map(directory -> toMountedLocation(targetPath, target, targetPrefix, directory));
        }
        catch (IOException e) {
            throw wrapException(e, targetPath);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, targetPath);
        }
    }

    @Override
    public Optional<UriLocation> preSignedUri(Location location, Duration ttl)
            throws IOException
    {
        Optional<Location> target = resolveFile(location);
        if (target.isEmpty()) {
            return fallback.preSignedUri(location, ttl);
        }
        try {
            return delegate.preSignedUri(target.get(), ttl);
        }
        catch (IOException e) {
            throw wrapException(e, location);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, location);
        }
    }

    @Override
    public Optional<UriLocation> encryptedPreSignedUri(Location location, Duration ttl, EncryptionKey key)
            throws IOException
    {
        Optional<Location> target = resolveFile(location);
        if (target.isEmpty()) {
            return fallback.encryptedPreSignedUri(location, ttl, key);
        }
        try {
            return delegate.encryptedPreSignedUri(target.get(), ttl, key);
        }
        catch (IOException e) {
            throw wrapException(e, location);
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, location);
        }
    }

    @Override
    public Metrics getMetrics()
    {
        return delegate.getMetrics().mergeWith(fallback.getMetrics());
    }

    private Optional<Location> resolveFile(Location location)
    {
        Optional<ResolvedLocation> resolved = mountTable.apply(location);
        if (resolved.isEmpty()) {
            return Optional.empty();
        }
        location.verifyValidFileLocation();
        checkArgument(!areDirectoryLocationsEquivalent(location, resolved.get().mountRoot()), "Expected a path below the ViewFS mount point: %s", location);
        return Optional.of(resolved.get().target());
    }

    private Optional<Location> resolveFileMutation(Location location)
            throws IOException
    {
        Optional<ResolvedLocation> resolved = mountTable.apply(location);
        if (resolved.isEmpty()) {
            return Optional.empty();
        }
        location.verifyValidFileLocation();
        if (areDirectoryLocationsEquivalent(location, resolved.get().mountRoot())) {
            throw new IOException("Cannot modify ViewFS mount point: " + location);
        }
        return Optional.of(resolved.get().target());
    }

    private Optional<Location> resolveDirectoryMutation(Location location)
            throws IOException
    {
        Optional<ResolvedLocation> resolved = mountTable.apply(location);
        if (resolved.isEmpty()) {
            return Optional.empty();
        }
        if (areDirectoryLocationsEquivalent(location, resolved.get().mountRoot())) {
            throw new IOException("Cannot modify ViewFS mount point: " + location);
        }
        return Optional.of(resolved.get().target());
    }

    private Optional<RenameTargets> resolveRename(Location source, Location target, boolean file)
            throws IOException
    {
        Optional<ResolvedLocation> resolvedSource = mountTable.apply(source);
        Optional<ResolvedLocation> resolvedTarget = mountTable.apply(target);
        if (resolvedSource.isEmpty() && resolvedTarget.isEmpty()) {
            return Optional.empty();
        }
        if (file) {
            source.verifyValidFileLocation();
            target.verifyValidFileLocation();
        }
        if (resolvedSource.isEmpty() || resolvedTarget.isEmpty() || !resolvedSource.get().mountRoot().equals(resolvedTarget.get().mountRoot())) {
            throw new IOException("Cannot rename across ViewFS mount points: %s to %s".formatted(source, target));
        }
        if (areDirectoryLocationsEquivalent(source, resolvedSource.get().mountRoot())) {
            throw new IOException("Cannot rename ViewFS mount point: " + source);
        }
        if (areDirectoryLocationsEquivalent(target, resolvedTarget.get().mountRoot())) {
            throw new IOException("Cannot rename to ViewFS mount point: " + target);
        }
        return Optional.of(new RenameTargets(resolvedSource.get().target(), resolvedTarget.get().target()));
    }

    private static <T> T call(Location location, Supplier<T> action)
    {
        try {
            return action.get();
        }
        catch (IllegalArgumentException e) {
            throw wrapException(e, location);
        }
    }

    private static IOException wrapException(IOException e, Location location)
    {
        return wrapException(e, location.toString(), null, "ViewFS location: " + location);
    }

    private static IOException wrapException(IOException e, Location source, Location target)
    {
        return wrapException(e, source.toString(), target.toString(), "ViewFS rename: %s to %s".formatted(source, target));
    }

    private static IOException wrapBatchException(IOException e, List<Location> locations)
    {
        if (locations.size() == 1) {
            return wrapException(e, locations.getFirst());
        }
        String summary = "%s files, first: %s".formatted(locations.size(), locations.getFirst());
        return wrapException(e, locations.getFirst().toString(), null, "ViewFS locations: " + summary);
    }

    private static IOException wrapException(IOException e, String file, @Nullable String other, String context)
    {
        String detail = e.getMessage();
        String message = detail == null ? context : "%s (%s)".formatted(detail, context);
        return switch (e) {
            case FileNotFoundException _ -> withCause(new FileNotFoundException(message), e);
            case FileAlreadyExistsException _ -> withCause(new FileAlreadyExistsException(file, other, detail), e);
            case AccessDeniedException _ -> withCause(new AccessDeniedException(file, other, detail), e);
            case EOFException _ -> withCause(new EOFException(message), e);
            case InterruptedIOException interrupted -> {
                InterruptedIOException wrapped = withCause(new InterruptedIOException(message), interrupted);
                wrapped.bytesTransferred = interrupted.bytesTransferred;
                yield wrapped;
            }
            case FileMayHaveAlreadyExistedException _ -> new FileMayHaveAlreadyExistedException(message, e);
            case TrinoFileSystemException _ -> new TrinoFileSystemException(message, e);
            default -> new IOException(message, e);
        };
    }

    private static IllegalArgumentException wrapException(IllegalArgumentException e, Location location)
    {
        String detail = e.getMessage();
        String message = detail == null ? "ViewFS location: " + location : "%s (ViewFS location: %s)".formatted(detail, location);
        return new IllegalArgumentException(message, e);
    }

    private static IllegalArgumentException wrapException(IllegalArgumentException e, Location source, Location target)
    {
        String detail = e.getMessage();
        String context = "ViewFS rename: %s to %s".formatted(source, target);
        String message = detail == null ? context : "%s (%s)".formatted(detail, context);
        return new IllegalArgumentException(message, e);
    }

    private static IllegalArgumentException wrapBatchException(IllegalArgumentException e, List<Location> locations)
    {
        if (locations.size() == 1) {
            return wrapException(e, locations.getFirst());
        }
        String detail = e.getMessage();
        String context = "ViewFS locations: %s files, first: %s".formatted(locations.size(), locations.getFirst());
        String message = detail == null ? context : "%s (%s)".formatted(detail, context);
        return new IllegalArgumentException(message, e);
    }

    private static <T extends Throwable> T withCause(T exception, Throwable cause)
    {
        exception.initCause(cause);
        return exception;
    }

    private static String normalizedPrefix(Location target)
    {
        String prefix = target.path();
        if (!prefix.isEmpty() && !prefix.endsWith("/")) {
            return prefix + "/";
        }
        return prefix;
    }

    /// Maps a location within the target location to the same location within the mounted location.
    /// Compares paths only because native file systems such as Azure can canonicalize the authority.
    private static Location toMountedLocation(Location mounted, Location target, String targetPrefix, Location child)
    {
        String childPath = child.path();
        if (childPath.equals(target.path())) {
            return mounted;
        }
        checkState(childPath.startsWith(targetPrefix), "Location %s is not within %s", child, target);
        String relative = childPath.substring(targetPrefix.length());
        if (relative.isEmpty()) {
            return mounted;
        }
        return mounted.appendPath(relative);
    }

    private record RenameTargets(Location source, Location target) {}

    private static final class MountedFileIterator
            implements FileIterator
    {
        private final FileIterator delegate;
        private final Location mounted;
        private final Location target;
        private final String targetPrefix;

        private MountedFileIterator(FileIterator delegate, Location mounted, Location target)
        {
            this.delegate = delegate;
            this.mounted = mounted;
            this.target = target;
            this.targetPrefix = normalizedPrefix(target);
        }

        @Override
        public boolean hasNext()
                throws IOException
        {
            try {
                return delegate.hasNext();
            }
            catch (IOException e) {
                throw wrapException(e, mounted);
            }
        }

        @Override
        public FileEntry next()
                throws IOException
        {
            FileEntry entry;
            try {
                entry = delegate.next();
            }
            catch (IOException e) {
                throw wrapException(e, mounted);
            }
            return new FileEntry(toMountedLocation(mounted, target, targetPrefix, entry.location()), entry.length(), entry.lastModified(), entry.blocks(), entry.tags());
        }
    }

    private record MountedInputFile(TrinoInputFile delegate, Location location)
            implements TrinoInputFile
    {
        @Override
        public TrinoInput newInput()
                throws IOException
        {
            try {
                return new MountedInput(delegate.newInput(), location);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public TrinoInputStream newStream()
                throws IOException
        {
            try {
                return new MountedInputStream(delegate.newStream(), location);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public long length()
                throws IOException
        {
            try {
                return delegate.length();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public Instant lastModified()
                throws IOException
        {
            try {
                return delegate.lastModified();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public boolean exists()
                throws IOException
        {
            try {
                return delegate.exists();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public String toString()
        {
            return location.toString();
        }
    }

    private record MountedInput(TrinoInput delegate, Location location)
            implements TrinoInput
    {
        @Override
        public void readFully(long position, byte[] buffer, int bufferOffset, int length)
                throws IOException
        {
            try {
                delegate.readFully(position, buffer, bufferOffset, length);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public int readTail(byte[] buffer, int bufferOffset, int maxLength)
                throws IOException
        {
            try {
                return delegate.readTail(buffer, bufferOffset, maxLength);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public Slice readFully(long position, int length)
                throws IOException
        {
            try {
                return delegate.readFully(position, length);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public Slice readTail(int length)
                throws IOException
        {
            try {
                return delegate.readTail(length);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public Metrics getMetrics()
        {
            return delegate.getMetrics();
        }

        @Override
        public void close()
                throws IOException
        {
            try {
                delegate.close();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }
    }

    private static final class MountedInputStream
            extends TrinoInputStream
    {
        private final TrinoInputStream delegate;
        private final Location location;

        private MountedInputStream(TrinoInputStream delegate, Location location)
        {
            this.delegate = delegate;
            this.location = location;
        }

        @Override
        public long getPosition()
                throws IOException
        {
            try {
                return delegate.getPosition();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public void seek(long position)
                throws IOException
        {
            try {
                delegate.seek(position);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public int read()
                throws IOException
        {
            try {
                return delegate.read();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public int read(byte[] buffer)
                throws IOException
        {
            try {
                return delegate.read(buffer);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public int read(byte[] buffer, int offset, int length)
                throws IOException
        {
            try {
                return delegate.read(buffer, offset, length);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public byte[] readAllBytes()
                throws IOException
        {
            try {
                return delegate.readAllBytes();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public byte[] readNBytes(int length)
                throws IOException
        {
            try {
                return delegate.readNBytes(length);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public int readNBytes(byte[] buffer, int offset, int length)
                throws IOException
        {
            try {
                return delegate.readNBytes(buffer, offset, length);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public long skip(long bytes)
                throws IOException
        {
            try {
                return delegate.skip(bytes);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public void skipNBytes(long bytes)
                throws IOException
        {
            try {
                delegate.skipNBytes(bytes);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public int available()
                throws IOException
        {
            try {
                return delegate.available();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public void close()
                throws IOException
        {
            try {
                delegate.close();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public void mark(int readlimit)
        {
            delegate.mark(readlimit);
        }

        @Override
        public void reset()
                throws IOException
        {
            try {
                delegate.reset();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public boolean markSupported()
        {
            return delegate.markSupported();
        }

        @Override
        public long transferTo(OutputStream out)
                throws IOException
        {
            try {
                return delegate.transferTo(out);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }
    }

    private record MountedOutputFile(TrinoOutputFile delegate, Location location)
            implements TrinoOutputFile
    {
        @Override
        public void createOrOverwrite(byte[] data)
                throws IOException
        {
            try {
                delegate.createOrOverwrite(data);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
            catch (IllegalArgumentException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public void createExclusive(byte[] data)
                throws IOException
        {
            try {
                delegate.createExclusive(data);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
            catch (IllegalArgumentException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public TrinoOutputStream create(AggregatedMemoryContext memoryContext)
                throws IOException
        {
            try {
                return new MountedOutputStream(delegate.create(memoryContext), location);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
            catch (IllegalArgumentException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public String toString()
        {
            return location.toString();
        }
    }

    private static final class MountedOutputStream
            extends TrinoOutputStream
    {
        private final TrinoOutputStream delegate;
        private final Location location;

        private MountedOutputStream(TrinoOutputStream delegate, Location location)
        {
            this.delegate = delegate;
            this.location = location;
        }

        @Override
        public void write(int b)
                throws IOException
        {
            try {
                delegate.write(b);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public void write(byte[] buffer)
                throws IOException
        {
            try {
                delegate.write(buffer);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public void write(byte[] buffer, int offset, int length)
                throws IOException
        {
            try {
                delegate.write(buffer, offset, length);
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public void flush()
                throws IOException
        {
            try {
                delegate.flush();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public void close()
                throws IOException
        {
            try {
                delegate.close();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }

        @Override
        public void abort()
                throws IOException
        {
            try {
                delegate.abort();
            }
            catch (IOException e) {
                throw wrapException(e, location);
            }
        }
    }
}
