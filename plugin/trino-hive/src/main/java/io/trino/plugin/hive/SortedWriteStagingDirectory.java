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
package io.trino.plugin.hive;

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.local.LocalFileSystem;
import io.trino.spi.TrinoException;

import java.nio.file.Path;
import java.util.Optional;

import static io.trino.plugin.hive.HiveWriterFactory.setSchemeToFileIfAbsent;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.util.Objects.requireNonNull;

/**
 * Directory that holds the temporary files of sorted writes.
 *
 * @param fileSystem file system the temporary files are written through
 * @param location directory of the temporary files
 * @param localPath the directory on this node's disk, empty when the directory is not on a local disk
 */
public record SortedWriteStagingDirectory(TrinoFileSystem fileSystem, Location location, Optional<Path> localPath)
{
    private static final String USER_PLACEHOLDER = "${USER}";
    private static final Path ROOT = Path.of("/");

    public SortedWriteStagingDirectory
    {
        requireNonNull(fileSystem, "fileSystem is null");
        requireNonNull(location, "location is null");
        requireNonNull(localPath, "localPath is null");
    }

    /**
     * Resolves the configured path for the user.
     * The user name can add directories below the configured path and cannot leave it.
     * A path with the file or local scheme is a directory on this node's disk, written through a local file system rooted at {@code /}.
     * Any other path is written through the given file system.
     */
    public static SortedWriteStagingDirectory create(String configuredPath, String user, TrinoFileSystem fileSystem)
    {
        Location configuredLocation = setSchemeToFileIfAbsent(Location.of(configuredPath));
        Location location = setSchemeToFileIfAbsent(Location.of(configuredPath.replace(USER_PLACEHOLDER, user)));
        Path configuredDirectory = ROOT.resolve(configuredLocation.path());
        Path userDirectory = ROOT.resolve(location.path());
        if (!isInsideConfiguredPath(configuredDirectory, userDirectory, user)) {
            throw new TrinoException(NOT_SUPPORTED, "Sorted write staging directory of user '%s' is outside the configured path %s".formatted(user, configuredPath));
        }
        if (!isLocalDiskLocation(location)) {
            return new SortedWriteStagingDirectory(fileSystem, location, Optional.empty());
        }
        if (location.host().isPresent() || location.userInfo().isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "Sorted write staging path on local disk cannot contain a host or user info: " + configuredPath);
        }
        Path directory = userDirectory.normalize();
        return new SortedWriteStagingDirectory(
                new LocalFileSystem(ROOT),
                Location.of(location.scheme().orElseThrow() + "://" + directory),
                Optional.of(directory));
    }

    // The user name adds no parent directory element and leaves the path at least as deep as configured
    private static boolean isInsideConfiguredPath(Path configuredDirectory, Path userDirectory, String user)
    {
        if (userDirectory.normalize().getNameCount() < configuredDirectory.normalize().getNameCount()) {
            return false;
        }
        for (Path configuredElement : configuredDirectory) {
            String element = configuredElement.toString();
            if (!element.contains(USER_PLACEHOLDER)) {
                continue;
            }
            for (Path userElement : Path.of(element.replace(USER_PLACEHOLDER, user))) {
                if (userElement.toString().equals("..")) {
                    return false;
                }
            }
        }
        return true;
    }

    // Locations with the file or local scheme name a directory on this node's disk
    private static boolean isLocalDiskLocation(Location location)
    {
        Optional<String> scheme = location.scheme();
        return scheme.equals(Optional.of("file")) || scheme.equals(Optional.of("local"));
    }
}
