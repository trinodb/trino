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

import com.google.common.collect.ImmutableMap;
import com.google.inject.Injector;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.bootstrap.LifeCycleManager;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.manager.FileSystemModule;
import io.trino.plugin.base.ConnectorContextModule;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static com.google.common.base.Throwables.getStackTraceAsString;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Starts {@link FileSystemModule} with the HDFS file system and the native object storage file systems,
 * and checks that Hadoop file systems resolving child file systems by scheme, such as ViewFS mount links,
 * use the native file system for each object storage scheme.
 */
@TestInstance(PER_CLASS)
final class TestHiveViewFsNativeFileSystems
{
    private static final String MOUNT_TABLE = "cluster";
    // Not on the classpath of the plugin, which loads HDFS with a separate class loader
    private static final String ADAPTER_CLASS = "io.trino.hdfs.nativefs.TrinoFileSystemHadoopAdapter";
    // Unreachable endpoint, so that the native file systems fail fast without network access
    private static final String ENDPOINT = "http://127.0.0.1:1";

    private Path tempDirectory;
    private LifeCycleManager lifeCycleManager;
    private TrinoFileSystem fileSystem;

    @BeforeAll
    void setUp()
            throws IOException
    {
        tempDirectory = Files.createTempDirectory("viewfs");
        // A file served by the Hadoop local file system, and the root of the native local file system, which does not contain it
        Path hadoopLocalDirectory = Files.createDirectory(tempDirectory.resolve("hadoop-local"));
        Files.writeString(hadoopLocalDirectory.resolve("file.txt"), "content");
        Path nativeLocalRoot = Files.createDirectory(tempDirectory.resolve("native-local"));
        Path coreSite = tempDirectory.resolve("core-site.xml");
        Files.writeString(coreSite,
                """
                <?xml version="1.0"?>
                <configuration>
                    <property><name>fs.viewfs.impl</name><value>org.apache.hadoop.fs.viewfs.ViewFileSystem</value></property>
                    <property><name>fs.viewfs.mounttable.%1$s.link./gs</name><value>gs://bucket/data</value></property>
                    <property><name>fs.viewfs.mounttable.%1$s.link./s3</name><value>s3://bucket/data</value></property>
                    <property><name>fs.viewfs.mounttable.%1$s.link./s3a</name><value>s3a://bucket/data</value></property>
                    <property><name>fs.viewfs.mounttable.%1$s.link./s3n</name><value>s3n://bucket/data</value></property>
                    <!-- Azure locations without the storage service in the host fail in the native file system, without network access -->
                    <property><name>fs.viewfs.mounttable.%1$s.link./abfs</name><value>abfs://container@account/data</value></property>
                    <property><name>fs.viewfs.mounttable.%1$s.link./abfss</name><value>abfss://container@account/data</value></property>
                    <property><name>fs.viewfs.mounttable.%1$s.link./wasb</name><value>wasb://container@account/data</value></property>
                    <property><name>fs.viewfs.mounttable.%1$s.link./wasbs</name><value>wasbs://container@account/data</value></property>
                    <!-- Native file systems for local files are not exposed to Hadoop -->
                    <property><name>fs.viewfs.mounttable.%1$s.link./file</name><value>%2$s</value></property>
                    <property><name>fs.viewfs.mounttable.%1$s.link./local</name><value>local:///data</value></property>
                </configuration>
                """.formatted(MOUNT_TABLE, hadoopLocalDirectory.toUri()));

        ConnectorContext context = new TestingConnectorContext();
        Injector injector = new Bootstrap(
                "io.trino.bootstrap.catalog.test",
                new ConnectorContextModule("test", context),
                new FileSystemModule("test", context, false))
                .doNotInitializeLogging()
                .disableSystemProperties()
                .setRequiredConfigurationProperties(ImmutableMap.<String, String>builder()
                        .put("fs.hadoop.enabled", "true")
                        .put("hive.config.resources", coreSite.toString())
                        .put("fs.s3.enabled", "true")
                        .put("s3.region", "us-east-1")
                        .put("s3.endpoint", ENDPOINT)
                        .put("s3.aws-access-key", "access")
                        .put("s3.aws-secret-key", "secret")
                        .put("s3.max-error-retries", "1")
                        .put("fs.gcs.enabled", "true")
                        .put("gcs.endpoint", ENDPOINT)
                        .put("gcs.auth-type", "APPLICATION_DEFAULT")
                        .put("gcs.client.max-retries", "0")
                        .put("fs.azure.enabled", "true")
                        .put("azure.auth-type", "ACCESS_KEY")
                        .put("azure.access-key", "YWNjZXNz")
                        .put("fs.local.enabled", "true")
                        .put("local.location", nativeLocalRoot.toString())
                        .buildOrThrow())
                .initialize();
        lifeCycleManager = injector.getInstance(LifeCycleManager.class);
        fileSystem = injector.getInstance(TrinoFileSystemFactory.class).create(ConnectorIdentity.ofUser("test"));
    }

    @AfterAll
    void tearDown()
            throws IOException
    {
        if (lifeCycleManager != null) {
            lifeCycleManager.stop();
        }
        deleteRecursively(tempDirectory, ALLOW_INSECURE);
    }

    @ParameterizedTest
    // All object storage schemes with a native file system
    @ValueSource(strings = {"abfs", "abfss", "gs", "s3", "s3a", "s3n", "wasb", "wasbs"})
    void testMountLinkUsesNativeFileSystem(String mountPath)
    {
        // ViewFS creates the file system of the mount link target by scheme. Without native file systems exposed
        // to Hadoop, this fails with ClassNotFoundException for the Hadoop file system, such as S3AFileSystem.
        // With them, the request reaches the native file system, and fails at the unreachable endpoint or invalid location.
        Location location = Location.of("viewfs://%s/%s/file.txt".formatted(MOUNT_TABLE, mountPath));
        assertThatThrownBy(() -> fileSystem.newInputFile(location).exists())
                .hasStackTraceContaining(ADAPTER_CLASS + ".");
    }

    @Test
    void testMountLinkToLocalFileUsesHadoopFileSystem()
            throws IOException
    {
        // The Hadoop local file system serves file:// mount links. The native local file system would resolve the
        // location under its root directory, which does not contain the file.
        assertThat(fileSystem.newInputFile(Location.of("viewfs://%s/file/file.txt".formatted(MOUNT_TABLE))).exists()).isTrue();
    }

    @Test
    void testMountLinkToLocalSchemeIsNotExposed()
    {
        // Hadoop has no file system for local://, and the native local file system is not exposed to Hadoop
        Location location = Location.of("viewfs://%s/local/file.txt".formatted(MOUNT_TABLE));
        assertThatThrownBy(() -> fileSystem.newInputFile(location).exists())
                .hasMessageContaining("Could not initialize target File System for URI : local:///data")
                .satisfies(e -> assertThat(getStackTraceAsString(e)).doesNotContain(ADAPTER_CLASS + "."));
    }
}
