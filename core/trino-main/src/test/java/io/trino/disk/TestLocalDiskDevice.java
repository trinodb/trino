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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

final class TestLocalDiskDevice
{
    @TempDir
    private Path tempDirectory;

    @Test
    void testDirectoriesOnOneDeviceShareKey()
            throws IOException
    {
        Path first = Files.createDirectory(tempDirectory.resolve("first"));
        Path second = Files.createDirectory(tempDirectory.resolve("second"));
        assertThat(LocalDiskDevice.resolve(first).key())
                .isEqualTo(LocalDiskDevice.resolve(second).key())
                .isEqualTo(Files.getAttribute(first, "unix:dev"));
    }

    @Test
    void testMissingDirectoryResolvesThroughExistingAncestor()
            throws IOException
    {
        Path missing = tempDirectory.resolve("missing/nested");
        DiskDevice device = LocalDiskDevice.resolve(missing);
        assertThat(device.key()).isEqualTo(LocalDiskDevice.resolve(tempDirectory).key());
        assertThat(device.totalBytes()).isEqualTo(Files.getFileStore(tempDirectory).getTotalSpace());
        assertThat(missing).doesNotExist();
    }
}
