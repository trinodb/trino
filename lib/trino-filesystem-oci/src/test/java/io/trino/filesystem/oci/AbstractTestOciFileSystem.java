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
package io.trino.filesystem.oci;

import com.google.common.collect.ImmutableList;
import com.oracle.bmc.auth.BasicAuthenticationDetailsProvider;
import com.oracle.bmc.auth.ProvidesClientConfigurators;
import com.oracle.bmc.http.ClientConfigurator;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.model.ListObjects;
import com.oracle.bmc.objectstorage.model.ObjectSummary;
import com.oracle.bmc.objectstorage.requests.DeleteObjectRequest;
import com.oracle.bmc.objectstorage.requests.ListObjectsRequest;
import com.oracle.bmc.objectstorage.requests.PutObjectRequest;
import io.trino.filesystem.AbstractTestTrinoFileSystem;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class AbstractTestOciFileSystem
        extends AbstractTestTrinoFileSystem
{
    private final AtomicInteger requests = new AtomicInteger();
    private String namespace;
    private String bucket;
    private Location rootLocation;
    private ObjectStorage client;
    private OciClientFactory clientFactory;
    private OciFileSystemFactory fileSystemFactory;
    private TrinoFileSystem fileSystem;

    protected void initialize(OciFileSystemConfig config, OciAuth auth, Location rootLocation)
    {
        this.rootLocation = requireNonNull(rootLocation, "rootLocation is null");
        OciLocation ociLocation = new OciLocation(rootLocation);
        this.namespace = ociLocation.namespace().orElseThrow();
        this.bucket = ociLocation.bucket();
        // OciAuth is the only hook into the client configuration, so it also installs the request counter
        OciAuth countingAuth = () -> new RequestCountingAuthenticationDetailsProvider((BasicAuthenticationDetailsProvider) auth.createAuthenticationDetailsProvider(), requests);
        this.clientFactory = new OciClientFactory(config, countingAuth);
        this.fileSystemFactory = new OciFileSystemFactory(config, clientFactory);
        this.client = new OciClientFactory(config, auth).create();
        this.fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
    }

    @AfterAll
    void tearDown()
            throws Exception
    {
        try {
            for (String objectName : listObjectNames(rootKey())) {
                client.deleteObject(DeleteObjectRequest.builder()
                        .namespaceName(namespace)
                        .bucketName(bucket)
                        .objectName(objectName)
                        .build());
            }
        }
        finally {
            fileSystem = null;
            try {
                fileSystemFactory.stop();
            }
            finally {
                fileSystemFactory = null;
                client.close();
                client = null;
            }
        }
    }

    @AfterEach
    void afterEach()
            throws IOException
    {
        fileSystem.deleteDirectory(getRootLocation());
    }

    @Override
    protected boolean isHierarchical()
    {
        return false;
    }

    @Override
    protected boolean isCreateExclusive()
    {
        return false;
    }

    @Override
    protected TrinoFileSystem getFileSystem()
    {
        return fileSystem;
    }

    @Override
    protected Location getRootLocation()
    {
        return rootLocation;
    }

    @Override
    protected void verifyFileSystemIsEmpty()
    {
        assertThat(listObjectNames(rootKey())).isEmpty();
    }

    @Test
    void testExistingFileWithTrailingSlash()
            throws IOException
    {
        client.putObject(PutObjectRequest.builder()
                .namespaceName(namespace)
                .bucketName(bucket)
                .objectName(rootKey() + "data/file/")
                .contentLength(0L)
                .putObjectBody(new ByteArrayInputStream(new byte[0]))
                .build());

        assertThat(fileSystem.listFiles(getRootLocation()).hasNext()).isFalse();

        Location data = getRootLocation().appendPath("data/");
        assertThat(fileSystem.listDirectories(getRootLocation())).containsExactly(data);
        assertThat(fileSystem.listDirectories(data)).containsExactly(data.appendPath("file/"));

        // objects ending in slash are deleted, even though they are not visible to listings
        fileSystem.deleteDirectory(data);
        assertThat(fileSystem.listDirectories(getRootLocation())).isEmpty();
        assertThat(listObjectNames(rootKey())).isEmpty();
    }

    @Test
    void testInputFileExistsSendsOneRequest()
            throws IOException
    {
        Location location = getRootLocation().appendPath("exists");
        TrinoInputFile inputFile = getFileSystem().newInputFile(location);

        requests.set(0);
        assertThat(inputFile.exists()).isFalse();
        assertThat(requests.get()).isEqualTo(1);

        getFileSystem().newOutputFile(location).createOrOverwrite(new byte[] {1});
        requests.set(0);
        assertThat(inputFile.exists()).isTrue();
        assertThat(requests.get()).isEqualTo(1);
    }

    @Test
    void testKnownLengthReadsSendOneRequest()
            throws IOException
    {
        Location location = getRootLocation().appendPath("known-length");
        getFileSystem().newOutputFile(location).createOrOverwrite("0123456789".getBytes(UTF_8));
        byte[] buffer = new byte[4];

        try (TrinoInput input = getFileSystem().newInputFile(location, 10).newInput()) {
            requests.set(0);
            input.readFully(2, buffer, 0, 4);
            assertThat(new String(buffer, UTF_8)).isEqualTo("2345");
            assertThat(requests.get()).isEqualTo(1);

            requests.set(0);
            assertThat(input.readTail(buffer, 0, 4)).isEqualTo(4);
            assertThat(new String(buffer, UTF_8)).isEqualTo("6789");
            assertThat(requests.get()).isEqualTo(1);

            assertThatThrownBy(() -> input.readFully(9, buffer, 0, 2))
                    .isInstanceOf(EOFException.class);
        }

        try (TrinoInput input = getFileSystem().newInputFile(location).newInput()) {
            requests.set(0);
            input.readFully(2, buffer, 0, 4);
            assertThat(new String(buffer, UTF_8)).isEqualTo("2345");
            assertThat(requests.get()).isEqualTo(1);

            requests.set(0);
            assertThat(input.readTail(buffer, 0, 4)).isEqualTo(4);
            assertThat(new String(buffer, UTF_8)).isEqualTo("6789");
            assertThat(requests.get()).isEqualTo(1);
        }

        try (TrinoInput input = getFileSystem().newInputFile(location, 10).newInput()) {
            getFileSystem().deleteFile(location);
            assertThatThrownBy(() -> input.readFully(0, buffer, 0, 1))
                    .isInstanceOf(FileNotFoundException.class);
            assertThatThrownBy(() -> input.readTail(buffer, 0, 1))
                    .isInstanceOf(FileNotFoundException.class);
            assertThatThrownBy(() -> input.readFully(10, buffer, 0, 1))
                    .isInstanceOf(FileNotFoundException.class);
        }

        try (TrinoInput input = getFileSystem().newInputFile(location, 0).newInput()) {
            assertThatThrownBy(() -> input.readTail(buffer, 0, 1))
                    .isInstanceOf(FileNotFoundException.class);
        }
    }

    @Test
    void testRoundTripFileWithSpecialCharsName()
            throws IOException
    {
        Location location = getRootLocation().appendPath("a b#c?d%e+f&g=h/ü.txt");
        byte[] data = "special".getBytes(UTF_8);
        getFileSystem().newOutputFile(location).createOrOverwrite(data);

        try (TrinoInputStream inputStream = getFileSystem().newInputFile(location).newStream()) {
            assertThat(inputStream.readAllBytes()).isEqualTo(data);
        }
        assertThat(listLocations(getRootLocation())).containsExactly(location);

        getFileSystem().deleteFile(location);
        assertThat(getFileSystem().newInputFile(location).exists()).isFalse();
    }

    @Test
    void testDeleteInMissingBucket()
    {
        Location location = Location.of("oci://missing-%s@%s/file".formatted(randomNameSuffix(), namespace));

        assertThatThrownBy(() -> getFileSystem().deleteFile(location))
                .isInstanceOf(TrinoFileSystemException.class)
                .hasMessageContaining(location.toString());
        assertThatThrownBy(() -> getFileSystem().deleteFiles(ImmutableList.of(location)))
                .isInstanceOf(IOException.class);
    }

    @Test
    void testListAndDeleteMoreThanOnePage()
            throws IOException
    {
        Location directory = getRootLocation().appendPath("pages");
        List<Location> locations = new ArrayList<>();
        for (int i = 0; i < 1005; i++) {
            Location location = directory.appendPath("file-%04d".formatted(i));
            getFileSystem().newOutputFile(location).createOrOverwrite(new byte[] {1});
            locations.add(location);
        }

        assertThat(listLocations(directory)).containsExactlyElementsOf(locations);

        for (int i = 0; i < 5; i++) {
            locations.add(directory.appendPath("missing-%s".formatted(i)));
        }
        getFileSystem().deleteFiles(locations);
        assertThat(getFileSystem().listFiles(directory).hasNext()).isFalse();
    }

    @Test
    void testShortFormLocation()
            throws IOException
    {
        Location location = getRootLocation().appendPath("short-form/file");
        byte[] data = "short form".getBytes(UTF_8);
        getFileSystem().newOutputFile(location).createOrOverwrite(data);

        Location shortFormDirectory = Location.of("oci://%s/%sshort-form/".formatted(bucket, rootKey()));
        Location shortFormFile = shortFormDirectory.appendPath("file");
        OciFileSystemFactory shortFormFactory = new OciFileSystemFactory(new OciFileSystemConfig().setNamespace(namespace), clientFactory);
        try {
            TrinoFileSystem shortFormFileSystem = shortFormFactory.create(ConnectorIdentity.ofUser("test"));
            try (TrinoInputStream inputStream = shortFormFileSystem.newInputFile(shortFormFile).newStream()) {
                assertThat(inputStream.readAllBytes()).isEqualTo(data);
            }
            assertThat(listLocations(shortFormFileSystem, shortFormDirectory)).containsExactly(shortFormFile);
        }
        finally {
            shortFormFactory.stop();
        }

        assertThatThrownBy(() -> getFileSystem().newInputFile(shortFormFile))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("No namespace in OCI location and oci.namespace is not set: " + shortFormFile);
    }

    @Test
    void testRenameAcrossBuckets()
            throws IOException
    {
        Location source = getRootLocation().appendPath("rename/source");
        getFileSystem().newOutputFile(source).createOrOverwrite("data".getBytes(UTF_8));
        Location otherBucketTarget = Location.of("oci://other-%s@%s/%srename/target".formatted(randomNameSuffix(), namespace, rootKey()));
        Location otherNamespaceTarget = Location.of("oci://%s@other%s/%srename/target".formatted(bucket, randomNameSuffix(), rootKey()));

        assertThatThrownBy(() -> getFileSystem().renameFile(source, otherBucketTarget))
                .isInstanceOf(TrinoFileSystemException.class);
        assertThatThrownBy(() -> getFileSystem().renameFile(source, otherNamespaceTarget))
                .isInstanceOf(TrinoFileSystemException.class);
        assertThat(getFileSystem().newInputFile(source).exists()).isTrue();
    }

    private String rootKey()
    {
        return new OciLocation(rootLocation).key();
    }

    private List<String> listObjectNames(String prefix)
    {
        ImmutableList.Builder<String> names = ImmutableList.builder();
        String start = null;
        do {
            ListObjects page = client.listObjects(ListObjectsRequest.builder()
                    .namespaceName(namespace)
                    .bucketName(bucket)
                    .prefix(prefix)
                    .start(start)
                    .build()).getListObjects();
            page.getObjects().stream()
                    .map(ObjectSummary::getName)
                    .forEach(names::add);
            start = page.getNextStartWith();
        }
        while (start != null);
        return names.build();
    }

    private List<Location> listLocations(Location location)
            throws IOException
    {
        return listLocations(getFileSystem(), location);
    }

    private static List<Location> listLocations(TrinoFileSystem fileSystem, Location location)
            throws IOException
    {
        ImmutableList.Builder<Location> locations = ImmutableList.builder();
        FileIterator iterator = fileSystem.listFiles(location);
        while (iterator.hasNext()) {
            locations.add(iterator.next().location());
        }
        return locations.build();
    }

    private static final class RequestCountingAuthenticationDetailsProvider
            implements BasicAuthenticationDetailsProvider, ProvidesClientConfigurators
    {
        private final BasicAuthenticationDetailsProvider delegate;
        private final AtomicInteger requests;

        private RequestCountingAuthenticationDetailsProvider(BasicAuthenticationDetailsProvider delegate, AtomicInteger requests)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.requests = requireNonNull(requests, "requests is null");
        }

        @Override
        public String getKeyId()
        {
            return delegate.getKeyId();
        }

        @Override
        public InputStream getPrivateKey()
        {
            return delegate.getPrivateKey();
        }

        @Deprecated
        @Override
        public String getPassPhrase()
        {
            return delegate.getPassPhrase();
        }

        @Override
        public char[] getPassphraseCharacters()
        {
            return delegate.getPassphraseCharacters();
        }

        @Override
        public List<ClientConfigurator> getClientConfigurators()
        {
            return ImmutableList.of(builder -> builder.registerRequestInterceptor(0, _ -> requests.incrementAndGet()));
        }
    }
}
