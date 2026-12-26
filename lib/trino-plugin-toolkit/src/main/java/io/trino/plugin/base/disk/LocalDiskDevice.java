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
package io.trino.plugin.base.disk;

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
        Path existing = existingAncestor(directory);
        FileStore fileStore = Files.getFileStore(existing);
        try {
            // mounts of one device are distinct file stores with the same device id
            return new LocalDiskDevice(Files.getAttribute(existing, "unix:dev"), fileStore);
        }
        catch (UnsupportedOperationException e) {
            return new LocalDiskDevice(fileStore, fileStore);
        }
    }

    @Override
    public Object getKey()
    {
        return key;
    }

    @Override
    public long getTotalBytes()
            throws IOException
    {
        return fileStore.getTotalSpace();
    }

    @Override
    public long getUsedBytes()
            throws IOException
    {
        return fileStore.getTotalSpace() - fileStore.getUsableSpace();
    }

    @Override
    public String toString()
    {
        return fileStore.toString();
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
