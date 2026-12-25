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
import io.airlift.units.DataSize;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Tracer;
import io.trino.spi.spill.SpillObjectStore;
import io.trino.spi.spill.SpillObjectStoreContext;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestFileSystemSpillModule
{
    private static final Map<String, String> S3 = ImmutableMap.of(
            "fs.s3.enabled", "true",
            "fs.location", "s3://bucket/spill/",
            "s3.region", "us-east-1");
    private static final Map<String, String> AZURE = ImmutableMap.of(
            "fs.azure.enabled", "true",
            "fs.location", "abfs://container@account.dfs.core.windows.net/spill/",
            "azure.auth-type", "ACCESS_KEY",
            "azure.access-key", "c2VjcmV0");
    private static final Map<String, String> GCS = ImmutableMap.of(
            "fs.gcs.enabled", "true",
            "fs.location", "gs://bucket/spill/",
            "gcs.auth-type", "APPLICATION_DEFAULT",
            "gcs.project-id", "project");

    @Test
    void testBufferMemory()
    {
        long megabyte = DataSize.of(1, MEGABYTE).toBytes();
        assertThat(outputBufferBytes(S3, ImmutableMap.of())).isEqualTo(39 * megabyte);
        assertThat(outputBufferBytes(S3, ImmutableMap.of("s3.streaming.part-size", "20MB", "s3.streaming.max-concurrent-uploads", "2"))).isEqualTo(79 * megabyte);

        assertThat(outputBufferBytes(AZURE, ImmutableMap.of())).isEqualTo(17 * megabyte);
        assertThat(outputBufferBytes(AZURE, ImmutableMap.of("azure.write-block-size", "16MB", "azure.max-write-concurrency", "2"))).isEqualTo(49 * megabyte);
        assertThat(outputBufferBytes(AZURE, ImmutableMap.of("fs.location", "abfss://container@account.dfs.core.windows.net/spill/", "azure.max-single-upload-size", "64MB"))).isEqualTo(65 * megabyte);

        long streamBuffer = DataSize.of(8, KILOBYTE).toBytes();
        assertThat(outputBufferBytes(GCS, ImmutableMap.of())).isEqualTo(8 * megabyte + streamBuffer);
        assertThat(outputBufferBytes(GCS, ImmutableMap.of("gcs.write-block-size", "1000kB"))).isEqualTo(megabyte + streamBuffer);

        assertThat(inputBufferFactor(S3, ImmutableMap.of())).isZero();
        assertThat(inputBufferFactor(AZURE, ImmutableMap.of())).isEqualTo(3);
        assertThat(inputBufferFactor(AZURE, ImmutableMap.of("fs.location", "abfss://container@account.dfs.core.windows.net/spill/"))).isEqualTo(3);
        assertThat(inputBufferFactor(GCS, ImmutableMap.of())).isEqualTo(1);
    }

    @Test
    void testInvalidConfiguration()
    {
        assertInvalid(AZURE, "fs.location", "s3://bucket/spill/", "fs.location has the scheme 's3', but only these are enabled: [abfs, abfss]");
        assertInvalid(S3, "fs.location", "s3://user@bucket/spill/", "S3 location contains user info");
        assertInvalid(AZURE, "fs.location", "abfs://account.dfs.core.windows.net/spill/", "No container in fs.location");

        assertInvalid(S3, "s3.security-mapping.enabled", "true", "s3.security-mapping.enabled is not supported for spill");
        assertInvalid(AZURE, "azure.multipart-write-enabled", "true", "azure.multipart-write-enabled is not supported for spill");

        assertInvalid(AZURE, "azure.write-block-size", "0B", "azure.write-block-size must be between 1B and 4000MB");
        assertInvalid(AZURE, "azure.write-block-size", "4001MB", "azure.write-block-size must be between 1B and 4000MB");
        assertInvalid(AZURE, "azure.max-single-upload-size", "0B", "azure.max-single-upload-size must be between 1B and 5000MB");
        assertInvalid(AZURE, "azure.max-single-upload-size", "5001MB", "azure.max-single-upload-size must be between 1B and 5000MB");
        assertInvalid(AZURE, "azure.max-write-concurrency", "0", "azure.max-write-concurrency must be positive");
        assertInvalid(GCS, "gcs.write-block-size", "0B", "gcs.write-block-size must be between 1B and 2096896kB");
        assertInvalid(GCS, "gcs.write-block-size", "2097152kB", "gcs.write-block-size must be between 1B and 2096896kB");
    }

    private static void assertInvalid(Map<String, String> base, String property, String value, String message)
    {
        assertThatThrownBy(() -> createStore(with(base, ImmutableMap.of(property, value))))
                .hasMessageContaining(message)
                .hasMessageNotContaining("c2VjcmV0");
    }

    private static long outputBufferBytes(Map<String, String> properties, Map<String, String> overrides)
    {
        SpillObjectStore store = createStore(with(properties, overrides));
        try {
            return store.outputBufferBytes();
        }
        finally {
            store.shutdown();
        }
    }

    private static int inputBufferFactor(Map<String, String> properties, Map<String, String> overrides)
    {
        SpillObjectStore store = createStore(with(properties, overrides));
        try {
            return store.inputBufferFactor();
        }
        finally {
            store.shutdown();
        }
    }

    private static Map<String, String> with(Map<String, String> base, Map<String, String> overrides)
    {
        return ImmutableMap.<String, String>builder()
                .putAll(base)
                .putAll(overrides)
                .buildKeepingLast();
    }

    static SpillObjectStore createStore(Map<String, String> properties)
    {
        return new FileSystemSpillObjectStoreFactory().create(properties, new SpillObjectStoreContext()
        {
            @Override
            public OpenTelemetry getOpenTelemetry()
            {
                return OpenTelemetry.noop();
            }

            @Override
            public Tracer getTracer()
            {
                return OpenTelemetry.noop().getTracer("test");
            }
        });
    }
}
