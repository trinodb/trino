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
package io.trino.filesystem.gcs;

import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemException;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static java.lang.reflect.Proxy.newProxyInstance;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestGcsInput
{
    @Test
    void testZeroLengthReadTailDoesNotRead()
            throws Exception
    {
        Storage storage = (Storage) newProxyInstance(
                TestGcsInput.class.getClassLoader(),
                new Class<?>[] {Storage.class},
                (_, method, _) -> {
                    throw new AssertionError("Storage should not be accessed: " + method);
                });
        GcsInput input = new GcsInput(
                new GcsLocation(Location.of("gs://bucket/key")),
                storage,
                OptionalLong.empty(),
                Optional.empty());

        assertThat(input.readTail(new byte[0], 0, 0)).isEqualTo(0);
    }

    @Test
    void testKnownLengthReadErrors()
    {
        assertThatThrownBy(() -> knownLengthInput(403).readFully(0, new byte[1], 0, 1))
                .isInstanceOf(TrinoFileSystemException.class);
        assertThatThrownBy(() -> knownLengthInput(403).readTail(new byte[1], 0, 1))
                .isInstanceOf(TrinoFileSystemException.class);
        assertThatThrownBy(() -> knownLengthInput(503).readFully(0, new byte[1], 0, 1))
                .isExactlyInstanceOf(IOException.class);
        assertThatThrownBy(() -> knownLengthInput(503).readTail(new byte[1], 0, 1))
                .isExactlyInstanceOf(IOException.class);
    }

    @Test
    void testLargeReadsUseSmallChunks()
            throws Exception
    {
        int length = 8 * 1024 * 1024;
        List<Integer> chunkSizes = new ArrayList<>();
        GcsInput input = knownLengthInput(length, chunkSizes, buffer -> {
            int size = buffer.remaining();
            buffer.position(buffer.limit());
            return size;
        });

        input.readFully(0, new byte[length], 0, length);
        assertThat(input.readTail(new byte[length], 0, length)).isEqualTo(length);
        assertThat(chunkSizes)
                .hasSize(2)
                .allSatisfy(chunkSize -> assertThat(chunkSize).isBetween(1, 16 * 1024));
    }

    private static GcsInput knownLengthInput(int errorCode)
    {
        return knownLengthInput(10, new ArrayList<>(), _ -> {
            throw new IOException(new StorageException(errorCode, "test"));
        });
    }

    private static GcsInput knownLengthInput(long length, List<Integer> chunkSizes, ChannelRead read)
    {
        ReadChannel readChannel = (ReadChannel) newProxyInstance(
                TestGcsInput.class.getClassLoader(),
                new Class<?>[] {ReadChannel.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("read")) {
                        return read.read((ByteBuffer) arguments[0]);
                    }
                    if (method.getName().equals("setChunkSize")) {
                        chunkSizes.add((Integer) arguments[0]);
                    }
                    if (method.getReturnType() == ReadChannel.class) {
                        return proxy;
                    }
                    return null;
                });
        Storage storage = (Storage) newProxyInstance(
                TestGcsInput.class.getClassLoader(),
                new Class<?>[] {Storage.class},
                (_, method, _) -> {
                    if (method.getName().equals("reader")) {
                        return readChannel;
                    }
                    throw new AssertionError("Unexpected storage call: " + method);
                });
        return new GcsInput(
                new GcsLocation(Location.of("gs://bucket/key")),
                storage,
                OptionalLong.of(length),
                Optional.empty());
    }

    @FunctionalInterface
    private interface ChannelRead
    {
        int read(ByteBuffer buffer)
                throws IOException;
    }
}
