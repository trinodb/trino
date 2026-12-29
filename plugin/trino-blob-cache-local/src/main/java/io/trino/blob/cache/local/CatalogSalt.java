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

import com.google.common.hash.HashCode;
import com.google.common.hash.Hashing;
import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.log.Logger;
import io.trino.spi.catalog.CatalogName;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.TRUNCATE_EXISTING;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.Objects.requireNonNull;

/**
 * Random value that is part of the identity of all pages of a catalog. Resetting it makes them
 * unreachable at once, also after a restart, and they age out through eviction. This way a new
 * catalog reusing the name of a dropped one never reads the pages of its predecessor.
 * <p>
 * The value is stored in every cache directory. It is only reused after a restart when all
 * directories agree, so a reset that did not reach every directory still takes effect. A file that
 * could not be deleted is not used again before it was replaced.
 */
@ThreadSafe
final class CatalogSalt
{
    private static final Logger log = Logger.get(CatalogSalt.class);
    private static final int SALT_BYTES = 32;

    private final CatalogName catalog;
    private final List<Path> files;
    private final PageProtection protection;
    // Shared by all catalogs, as a new catalog has the files of a dropped one of the same name
    private final Set<Path> undeletedFiles;
    // null until the first use after creation or reset
    private volatile HashCode value;
    private boolean dropped;

    CatalogSalt(CatalogName catalog, List<Path> directories, PageProtection protection, Set<Path> undeletedFiles)
    {
        this.catalog = requireNonNull(catalog, "catalog is null");
        this.protection = requireNonNull(protection, "protection is null");
        this.undeletedFiles = requireNonNull(undeletedFiles, "undeletedFiles is null");
        String fileName = protection.protectHash("catalog name", Hashing.sha256().hashUnencodedChars(catalog.toString())) + protection.fileSuffix();
        this.files = directories.stream()
                .map(directory -> directory.resolve(fileName))
                .collect(toImmutableList());
    }

    HashCode value()
    {
        HashCode current = value;
        if (current != null) {
            return current;
        }
        synchronized (this) {
            if (value == null) {
                value = protection.protectHash("catalog salt", load().orElseGet(this::generate));
            }
            return value;
        }
    }

    /**
     * Makes all pages cached so far unreachable.
     */
    synchronized void reset()
    {
        if (dropped) {
            value = randomSalt();
            return;
        }
        value = null;
        deleteFiles();
    }

    /**
     * Resets the salt and gives up the files, which from now on belong to the next catalog of this
     * name. Queries that still use the dropped catalog continue with a salt that is never stored.
     */
    synchronized void drop()
    {
        dropped = true;
        value = randomSalt();
        deleteFiles();
    }

    private void deleteFiles()
    {
        for (Path file : files) {
            try {
                if (Files.deleteIfExists(file)) {
                    forceDirectory(file.getParent());
                }
            }
            catch (IOException e) {
                undeletedFiles.add(file);
                log.warn(e, "Failed to delete cache identity of catalog %s: %s", catalog, file);
            }
        }
    }

    /**
     * Makes the removal of files from the directory survive a power loss.
     */
    static void forceDirectory(Path directory)
            throws IOException
    {
        try (FileChannel channel = FileChannel.open(directory, READ)) {
            channel.force(true);
        }
    }

    private Optional<HashCode> load()
    {
        if (files.stream().anyMatch(undeletedFiles::contains)) {
            return Optional.empty();
        }
        Optional<HashCode> loaded = Optional.empty();
        for (Path file : files) {
            HashCode salt;
            try {
                salt = HashCode.fromString(Files.readString(file, UTF_8));
            }
            catch (NoSuchFileException _) {
                return Optional.empty();
            }
            catch (IOException | IllegalArgumentException e) {
                log.warn(e, "Failed to read cache identity of catalog %s: %s", catalog, file);
                return Optional.empty();
            }
            if (salt.asBytes().length != SALT_BYTES || (loaded.isPresent() && !loaded.get().equals(salt))) {
                return Optional.empty();
            }
            loaded = Optional.of(salt);
        }
        return loaded;
    }

    private HashCode generate()
    {
        HashCode salt = randomSalt();
        for (Path file : files) {
            try {
                // Without the force, a power loss could leave the file with the old content of a reused
                // disk block, which can be the salt of the dropped catalog
                Path temporary = file.resolveSibling(file.getFileName() + ".tmp");
                try (FileChannel channel = FileChannel.open(temporary, CREATE, TRUNCATE_EXISTING, WRITE)) {
                    channel.write(UTF_8.encode(salt.toString()));
                    channel.force(true);
                }
                Files.move(temporary, file, ATOMIC_MOVE);
                undeletedFiles.remove(file);
            }
            catch (IOException e) {
                log.warn(e, "Failed to store cache identity of catalog %s, its cached data is not reused after a restart: %s", catalog, file);
            }
        }
        return salt;
    }

    private static HashCode randomSalt()
    {
        return Hashing.sha256().hashString(UUID.randomUUID().toString(), UTF_8);
    }
}
