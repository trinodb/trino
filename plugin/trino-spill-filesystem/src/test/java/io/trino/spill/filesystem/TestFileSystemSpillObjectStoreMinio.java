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
package io.trino.spill.filesystem;

import com.google.common.collect.ImmutableMap;
import io.trino.plugin.base.util.AutoCloseableCloser;
import io.trino.spi.spill.SpillObjectInput;
import io.trino.spi.spill.SpillObjectOutput;
import io.trino.spi.spill.SpillObjectStore;
import io.trino.testing.containers.Minio;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static io.trino.spill.filesystem.TestFileSystemSpillModule.createStore;
import static io.trino.testing.containers.Minio.MINIO_REGION;
import static io.trino.testing.containers.Minio.MINIO_ROOT_PASSWORD;
import static io.trino.testing.containers.Minio.MINIO_ROOT_USER;
import static java.util.Arrays.copyOfRange;
import static java.util.UUID.randomUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestFileSystemSpillObjectStoreMinio
{
    private static final int PART_SIZE = 5 * 1024 * 1024;

    private final String bucket = "spill-bucket-" + randomUUID();
    private final AutoCloseableCloser closer = AutoCloseableCloser.create();

    private S3Client client;
    private SpillObjectStore store;

    @BeforeAll
    void setup()
    {
        Minio minio = closer.register(Minio.builder().build());
        minio.start();
        minio.createBucket(bucket);
        client = closer.register(minio.createS3Client());
        store = createStore(ImmutableMap.<String, String>builder()
                .put("fs.s3.enabled", "true")
                .put("fs.location", "s3://%s/spill/".formatted(bucket))
                .put("s3.endpoint", minio.getMinioAddress())
                .put("s3.region", MINIO_REGION)
                .put("s3.path-style-access", "true")
                .put("s3.aws-access-key", MINIO_ROOT_USER)
                .put("s3.aws-secret-key", MINIO_ROOT_PASSWORD)
                .put("s3.streaming.part-size", "5MB")
                .buildOrThrow());
        closer.register(store::shutdown);
    }

    @AfterAll
    void tearDown()
            throws Exception
    {
        closer.close();
    }

    @Test
    void testWriteAndReadRanges()
            throws IOException
    {
        byte[] data = randomBytes(2 * PART_SIZE + 12345);
        SpillObjectOutput output = store.createObject("ranges/object");
        output.write(data[0]);
        output.write(data, 1, data.length - 1);
        assertThat(objects("ranges/")).isEmpty();
        output.close();
        assertThat(objects("ranges/")).containsExactly("spill/ranges/object");

        try (SpillObjectInput input = store.openObject("ranges/object", data.length)) {
            assertRange(input, data, 0, 100);
            assertRange(input, data, PART_SIZE - 10, 20);
            assertRange(input, data, data.length - 1, 1);
            assertRange(input, data, 0, data.length);
            assertThatThrownBy(() -> input.readFully(data.length - 1, new byte[2], 0, 2))
                    .isInstanceOf(IOException.class);
        }
    }

    @Test
    void testAbort()
            throws IOException
    {
        // Enough for the first part to be stored when the last write returns
        byte[] data = randomBytes(3 * PART_SIZE + 1);
        SpillObjectOutput output = store.createObject("abort/object");
        output.write(data);
        assertThat(unfinishedUploads("abort/object")).isEqualTo(1);
        output.abort();
        assertThat(unfinishedUploads("abort/object")).isZero();
        assertThat(objects("abort/")).isEmpty();

        // After a close, the object stays
        output = store.createObject("abort/closed");
        output.write(data);
        output.close();
        output.abort();
        assertThat(objects("abort/")).containsExactly("spill/abort/closed");
    }

    @Test
    void testDeleteObjects()
            throws IOException
    {
        List<String> keys = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            keys.add("delete/" + i);
        }
        // The keys between them do not exist
        write("delete/0");
        write("delete/500");
        write("delete/999");
        assertThat(objects("delete/")).hasSize(3);
        store.deleteObjects(keys);
        assertThat(objects("delete/")).isEmpty();

        // MinIO refuses keys with such a path
        String refused = "delete/../refused";
        write("delete/before");
        write("delete/after");
        assertThatThrownBy(() -> store.deleteObjects(List.of("delete/before", refused, "delete/after")))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to delete 1 of 3 spill objects");
        assertThat(objects("delete/")).isEmpty();
    }

    private void write(String key)
            throws IOException
    {
        try (SpillObjectOutput output = store.createObject(key)) {
            output.write(1);
        }
    }

    private List<String> objects(String prefix)
    {
        return client.listObjectsV2(request -> request.bucket(bucket).prefix("spill/" + prefix)).contents().stream()
                .map(S3Object::key)
                .toList();
    }

    private int unfinishedUploads(String key)
    {
        // MinIO lists uploads only for a complete key
        return client.listMultipartUploads(request -> request.bucket(bucket).prefix("spill/" + key)).uploads().size();
    }

    private static void assertRange(SpillObjectInput input, byte[] data, int position, int length)
            throws IOException
    {
        byte[] actual = new byte[length + 2];
        input.readFully(position, actual, 1, length);
        assertThat(copyOfRange(actual, 1, length + 1)).isEqualTo(copyOfRange(data, position, position + length));
        assertThat(actual[0]).isZero();
        assertThat(actual[length + 1]).isZero();
    }

    private static byte[] randomBytes(int length)
    {
        byte[] bytes = new byte[length];
        new Random(length).nextBytes(bytes);
        return bytes;
    }
}
