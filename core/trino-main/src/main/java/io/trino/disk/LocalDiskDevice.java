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
package io.trino.disk;

import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;

import static java.util.Objects.requireNonNull;

public final class LocalDiskDevice
        implements DiskDevice
{
    private final Object key;
    private final FileStore fileStore;

    private LocalDiskDevice(Object key, FileStore fileStore)
    {
        this.key = requireNonNull(key, "key is null");
        this.fileStore = requireNonNull(fileStore, "fileStore is null");
    }

    public static DiskDevice resolve(Path directory)
            throws IOException
    {
        Path existing = existingAncestor(directory).toRealPath();
        try {
            // mounts of one device are distinct file stores with the same device id
            Object deviceId = Files.getAttribute(existing, "unix:dev");
            // the mount point outlives the directories of the accounts
            return new LocalDiskDevice(deviceId, Files.getFileStore(mountPoint(existing, deviceId)));
        }
        catch (UnsupportedOperationException e) {
            FileStore fileStore = Files.getFileStore(existing);
            return new LocalDiskDevice(fileStore, fileStore);
        }
    }

    @Override
    public Object key()
    {
        return key;
    }

    @Override
    public long totalBytes()
            throws IOException
    {
        return fileStore.getTotalSpace();
    }

    @Override
    public long usableBytes()
            throws IOException
    {
        return fileStore.getUsableSpace();
    }

    @Override
    public String toString()
    {
        return fileStore.toString();
    }

    private static Path mountPoint(Path directory, Object deviceId)
            throws IOException
    {
        Path mountPoint = directory;
        Path parent = mountPoint.getParent();
        while (parent != null && deviceId.equals(Files.getAttribute(parent, "unix:dev"))) {
            mountPoint = parent;
            parent = mountPoint.getParent();
        }
        return mountPoint;
    }

    private static Path existingAncestor(Path directory)
            throws IOException
    {
        Path existing = directory.toAbsolutePath();
        while (existing != null && !Files.exists(existing)) {
            existing = existing.getParent();
        }
        if (existing == null) {
            throw new IOException("No existing ancestor for " + directory);
        }
        return existing;
    }
}
