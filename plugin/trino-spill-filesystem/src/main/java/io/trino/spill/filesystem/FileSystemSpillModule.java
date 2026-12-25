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

import com.google.inject.Binder;
import com.google.inject.Key;
import com.google.inject.Provider;
import com.google.inject.Scopes;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.airlift.units.DataSize;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.azure.AzureFileSystemConfig;
import io.trino.filesystem.azure.AzureFileSystemFactory;
import io.trino.filesystem.azure.AzureFileSystemModule;
import io.trino.filesystem.gcs.GcsFileSystemConfig;
import io.trino.filesystem.gcs.GcsFileSystemFactory;
import io.trino.filesystem.gcs.GcsFileSystemModule;
import io.trino.filesystem.s3.FileSystemS3;
import io.trino.filesystem.s3.S3FileSystemConfig;
import io.trino.filesystem.s3.S3FileSystemModule;
import io.trino.filesystem.s3.S3SecurityMappingEnabledConfig;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.inject.multibindings.MapBinder.newMapBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.max;

public class FileSystemSpillModule
        extends AbstractConfigurationAwareModule
{
    private static final DataSize AZURE_MAX_BLOCK_SIZE = DataSize.of(4000, MEGABYTE);
    private static final DataSize AZURE_MAX_SINGLE_UPLOAD_SIZE = DataSize.of(5000, MEGABYTE);
    // The largest multiple of 256 kB that fits an int
    private static final DataSize GCS_MAX_BLOCK_SIZE = DataSize.of(2_096_896, KILOBYTE);

    @Override
    protected void setup(Binder binder)
    {
        FileSystemSpillConfig config = buildConfigObject(FileSystemSpillConfig.class);
        var factories = newMapBinder(binder, String.class, TrinoFileSystemFactory.class);
        var outputBufferSizes = newMapBinder(binder, String.class, DataSize.class);
        // The extra memory for reads can go away once AzureInput and GcsInput stream directly into the destination
        var inputBufferFactors = newMapBinder(binder, String.class, Integer.class);

        // The defaults of the file systems are for table writers, of which a query has few. Spill
        // keeps many outputs open, so it takes less memory for each.
        if (config.isAzureEnabled()) {
            configBinder(binder).bindConfigDefaults(AzureFileSystemConfig.class, azure -> azure
                    .setWriteBlockSize(DataSize.of(8, MEGABYTE))
                    .setMaxWriteConcurrency(1));
            install(new AzureFileSystemModule());
            factories.addBinding("abfs").to(AzureFileSystemFactory.class);
            factories.addBinding("abfss").to(AzureFileSystemFactory.class);
            Provider<AzureFileSystemConfig> azure = binder.getProvider(AzureFileSystemConfig.class);
            outputBufferSizes.addBinding("abfs").toProvider(() -> azureOutputBufferSize(azure.get()));
            outputBufferSizes.addBinding("abfss").toProvider(() -> azureOutputBufferSize(azure.get()));
            // The SDK's openInputStream collects the read in an array that doubles as it grows, up to twice the
            // read, and then copies it to one of the exact size
            inputBufferFactors.addBinding("abfs").toInstance(3);
            inputBufferFactors.addBinding("abfss").toInstance(3);
        }
        if (config.isS3Enabled()) {
            // A mapping picks credentials by the user of a query, and spill has no user
            checkArgument(!buildConfigObject(S3SecurityMappingEnabledConfig.class).isEnabled(), "s3.security-mapping.enabled is not supported for spill");
            configBinder(binder).bindConfigDefaults(S3FileSystemConfig.class, s3 -> s3
                    .setStreamingPartSize(DataSize.of(16, MEGABYTE))
                    .setStreamingMaxConcurrentUploads(1));
            install(new S3FileSystemModule());
            factories.addBinding("s3").to(Key.get(TrinoFileSystemFactory.class, FileSystemS3.class));
            Provider<S3FileSystemConfig> s3 = binder.getProvider(S3FileSystemConfig.class);
            outputBufferSizes.addBinding("s3").toProvider(() -> s3OutputBufferSize(s3.get()));
            // Reads go straight into the destination
            inputBufferFactors.addBinding("s3").toInstance(0);
        }
        if (config.isGcsEnabled()) {
            configBinder(binder).bindConfigDefaults(GcsFileSystemConfig.class, gcs -> gcs
                    .setWriteBlockSize(DataSize.of(8, MEGABYTE)));
            install(new GcsFileSystemModule());
            factories.addBinding("gs").to(GcsFileSystemFactory.class);
            Provider<GcsFileSystemConfig> gcs = binder.getProvider(GcsFileSystemConfig.class);
            outputBufferSizes.addBinding("gs").toProvider(() -> gcsOutputBufferSize(gcs.get()));
            // The read channel has a chunk buffer, which is as large as the read
            inputBufferFactors.addBinding("gs").toInstance(1);
        }
        binder.bind(FileSystemSpillObjectStore.class).in(Scopes.SINGLETON);
    }

    /**
     * The client holds back everything that would fit a single upload. After that, one block is
     * being filled while the others upload. The last megabyte is for the writes on their way to
     * the client, which are small because {@link FileSystemSpillObjectOutput} splits them.
     */
    private static DataSize azureOutputBufferSize(AzureFileSystemConfig config)
    {
        // This kind of output uploads in the background and never makes the writer wait
        checkArgument(!config.isMultipartWriteEnabled(), "azure.multipart-write-enabled is not supported for spill, because it does not limit the memory of an output");
        // The client checks these only when an object is written
        checkSize("azure.write-block-size", config.getWriteBlockSize(), AZURE_MAX_BLOCK_SIZE);
        checkSize("azure.max-single-upload-size", config.getMaxSingleUploadSize(), AZURE_MAX_SINGLE_UPLOAD_SIZE);
        checkArgument(config.getMaxWriteConcurrency() > 0, "azure.max-write-concurrency must be positive: %s", config.getMaxWriteConcurrency());
        long blocks = (1L + config.getMaxWriteConcurrency()) * config.getWriteBlockSize().toBytes();
        return DataSize.ofBytes(max(config.getMaxSingleUploadSize().toBytes(), blocks) + DataSize.of(1, MEGABYTE).toBytes());
    }

    /**
     * One part is being filled while the others upload. A part is kept in chunks. They double from
     * 1 MB until they are 8 MB, so the last chunk of the first part can start 7 MB later than in
     * the parts after it, and a part takes up whole chunks.
     */
    private static DataSize s3OutputBufferSize(S3FileSystemConfig config)
    {
        long chunkSize = DataSize.of(8, MEGABYTE).toBytes();
        long partSize = ceilDiv(config.getStreamingPartSize().toBytes(), chunkSize) * chunkSize;
        return DataSize.ofBytes((1L + config.getStreamingMaxConcurrentUploads()) * partSize + DataSize.of(7, MEGABYTE).toBytes());
    }

    /**
     * The client fills one block and uploads it before it takes more. It uses blocks in multiples
     * of 256 kB. The output stream has a buffer of 8 kB in front of it.
     */
    private static DataSize gcsOutputBufferSize(GcsFileSystemConfig config)
    {
        checkSize("gcs.write-block-size", config.getWriteBlockSize(), GCS_MAX_BLOCK_SIZE);
        long blockUnit = DataSize.of(256, KILOBYTE).toBytes();
        return DataSize.ofBytes(ceilDiv(config.getWriteBlockSize().toBytes(), blockUnit) * blockUnit + DataSize.of(8, KILOBYTE).toBytes());
    }

    private static void checkSize(String property, DataSize size, DataSize max)
    {
        checkArgument(size.toBytes() > 0 && size.compareTo(max) <= 0, "%s must be between 1B and %s: %s", property, max, size);
    }
}
