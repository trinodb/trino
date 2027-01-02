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
package io.trino.filesystem.azure;

import com.azure.core.util.BinaryData;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.specialized.BlockBlobClient;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.models.PathItem;
import com.azure.storage.file.datalake.options.DataLakePathDeleteOptions;
import com.google.common.collect.ImmutableList;
import com.google.common.io.Closer;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.filesystem.AbstractTestTrinoFileSystem;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.filesystem.encryption.EncryptionEnforcingFileSystem;
import io.trino.filesystem.encryption.EncryptionKey;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;

import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkState;
import static java.util.Locale.ROOT;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.abort;

@TestInstance(Lifecycle.PER_CLASS)
public abstract class AbstractTestAzureFileSystem
        extends AbstractTestTrinoFileSystem
{
    private final EncryptionKey key = EncryptionKey.randomAes256();

    protected enum AccountKind
    {
        HIERARCHICAL, FLAT
    }

    private String account;
    private AccountKind accountKind;
    private boolean multipartWriteEnabled;
    private String containerName;
    private Location rootLocation;
    private BlobContainerClient blobContainerClient;
    private DataLakeFileSystemClient dataLakeFileSystemClient;
    private AzureFileSystemFactory fileSystemFactory;
    private AzureFileSystem fileSystem;

    protected void initializeWithAccessKey(String account, String accountKey, AccountKind accountKind)
            throws IOException
    {
        initialize(account, new AzureAuthAccessKey(accountKey), accountKind, false);
    }

    protected void initializeWithAccessKeyAndMultipartWrites(String account, String accountKey, AccountKind accountKind)
            throws IOException
    {
        initialize(account, new AzureAuthAccessKey(accountKey), accountKind, true);
    }

    protected void initializeWithOAuth(String account, String tenantId, String clientId, String clientSecret, AccountKind accountKind)
            throws IOException
    {
        initialize(account, new AzureAuthOauth(oauthCredentialBuilder()
                .tenantId(tenantId)
                .clientId(clientId)
                .clientSecret(clientSecret)
                .build()), accountKind, false);
    }

    // DefaultAzureCredential cannot be pointed at a custom authority host, so a client secret credential
    // stands in for the credential chain. This still exercises the AzureAuthDefault code paths in the file system.
    protected void initializeWithDefaultAuth(String account, String tenantId, String clientId, String clientSecret, AccountKind accountKind)
            throws IOException
    {
        initialize(account, new AzureAuthDefault(oauthCredentialBuilder()
                .tenantId(tenantId)
                .clientId(clientId)
                .clientSecret(clientSecret)
                .build()), accountKind, false);
    }

    protected ClientSecretCredentialBuilder oauthCredentialBuilder()
    {
        return new ClientSecretCredentialBuilder();
    }

    protected AzureFileSystemFactory createFileSystemFactory(AzureAuth azureAuth, AzureFileSystemConfig config)
    {
        return new AzureFileSystemFactory(OpenTelemetry.noop(), azureAuth, config);
    }

    private void initialize(String account, AzureAuth azureAuth, AccountKind accountKind, boolean multipartWriteEnabled)
            throws IOException
    {
        this.account = requireNonNull(account, "account is null");
        requireNonNull(azureAuth, "azureAuth is null");
        this.accountKind = requireNonNull(accountKind, "accountKind is null");
        this.multipartWriteEnabled = multipartWriteEnabled;
        containerName = "test-%s-%s".formatted(accountKind.name().toLowerCase(ROOT), randomUUID());
        rootLocation = Location.of("abfs://%s@%s.dfs.core.windows.net/".formatted(containerName, account));

        fileSystemFactory = createFileSystemFactory(azureAuth, new AzureFileSystemConfig()
                .setMultipartWriteEnabled(multipartWriteEnabled));
        fileSystem = (AzureFileSystem) fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
        AzureLocation location = new AzureLocation(rootLocation);
        blobContainerClient = fileSystem.createBlobContainerClient(location, Optional.empty());
        // this will fail if the container already exists, which is what we want
        blobContainerClient.create();
        boolean isHierarchicalNamespaceEnabled = isHierarchicalNamespaceEnabled();
        if (accountKind == AccountKind.HIERARCHICAL) {
            checkState(isHierarchicalNamespaceEnabled, "Expected hierarchical namespaces to be enabled for storage account %s and container %s with account kind %s".formatted(account, containerName, accountKind));
            dataLakeFileSystemClient = fileSystem.createFileSystemClient(location, Optional.empty());
        }
        else {
            checkState(!isHierarchicalNamespaceEnabled, "Expected hierarchical namespaces to not be enabled for storage account %s and container %s with account kind %s".formatted(account, containerName, accountKind));
        }

        cleanupFiles();
    }

    private boolean isHierarchicalNamespaceEnabled()
            throws IOException
    {
        try {
            BlockBlobClient blockBlobClient = blobContainerClient
                    .getBlobClient("/")
                    .getBlockBlobClient();
            return blockBlobClient.exists();
        }
        catch (RuntimeException e) {
            throw new IOException("Failed to check whether hierarchical namespaces is enabled for the storage account %s and container %s".formatted(account, containerName), e);
        }
    }

    @AfterAll
    void tearDown()
    {
        try {
            if (blobContainerClient != null) {
                blobContainerClient.deleteIfExists();
            }
        }
        finally {
            if (fileSystemFactory != null) {
                fileSystemFactory.destroy();
                fileSystemFactory = null;
            }
            fileSystem = null;
            blobContainerClient = null;
            dataLakeFileSystemClient = null;
        }
    }

    @AfterEach
    void afterEach()
    {
        cleanupFiles();
    }

    private void cleanupFiles()
    {
        if (accountKind == AccountKind.HIERARCHICAL) {
            DataLakePathDeleteOptions deleteRecursiveOptions = new DataLakePathDeleteOptions().setIsRecursive(true);
            for (PathItem pathItem : dataLakeFileSystemClient.listPaths()) {
                if (pathItem.isDirectory()) {
                    dataLakeFileSystemClient.deleteDirectoryIfExistsWithResponse(pathItem.getName(), deleteRecursiveOptions, null, null);
                }
                else {
                    dataLakeFileSystemClient.deleteFileIfExists(pathItem.getName());
                }
            }
        }
        else {
            blobContainerClient.listBlobs().forEach(item -> blobContainerClient.getBlobClient(item.getName()).deleteIfExists());
        }
    }

    @Override
    protected final boolean isHierarchical()
    {
        return accountKind == AccountKind.HIERARCHICAL;
    }

    @Override
    protected boolean supportsPreSignedUri()
    {
        return true;
    }

    @Override
    protected final TrinoFileSystem getFileSystem()
    {
        if (useServerSideEncryptionWithCustomerKey()) {
            return new EncryptionEnforcingFileSystem(fileSystem, key);
        }
        return fileSystem;
    }

    @Override
    protected final Location getRootLocation()
    {
        return rootLocation;
    }

    @Override
    protected final void verifyFileSystemIsEmpty()
    {
        assertThat(blobContainerClient.listBlobs()).map(BlobItem::getName).isEmpty();
    }

    @Test
    @Override
    public void testPaths()
            throws IOException
    {
        // Azure file paths are always hierarchical
        testPathHierarchical();
    }

    @Test
    public void testReadPastEndOfFile()
            throws IOException
    {
        try (TempBlob tempBlob = randomBlobLocation("readPastEnd")) {
            tempBlob.outputFile().createOrOverwrite(new byte[0]);
            try (TrinoInput input = tempBlob.inputFile().newInput()) {
                assertThatThrownBy(() -> input.readFully(0, 1))
                        .isInstanceOf(EOFException.class);
            }

            tempBlob.outputFile().createOrOverwrite(new byte[10]);
            try (TrinoInput input = tempBlob.inputFile().newInput()) {
                assertThatThrownBy(() -> input.readFully(10, 1))
                        .isInstanceOf(EOFException.class);
            }

            // A tail read with a wrong known length must not look like the end of the file
            try (TrinoInput input = getFileSystem().newInputFile(tempBlob.location(), 20).newInput()) {
                assertThatThrownBy(() -> input.readTail(5))
                        .isInstanceOf(TrinoFileSystemException.class);
            }
        }
    }

    @Test
    @Override
    public void testOutputStreamAbort()
            throws IOException
    {
        super.testOutputStreamAbort();
        if (!multipartWriteEnabled) {
            // AzureOutputStream.abort() cancels block uploads that are already on the wire, and the service can
            // still apply one after the aborted blob is deleted, which recreates the parent directory on
            // hierarchical accounts. AzureMultipartOutputStream waits for its block uploads, so it leaves nothing.
            waitForCancelledBlockUploads();
        }
    }

    // waits until the container stays empty for a quiet period, removing what late block uploads recreate
    private void waitForCancelledBlockUploads()
            throws IOException
    {
        long quietPeriodNanos = SECONDS.toNanos(5);
        long deadlineNanos = System.nanoTime() + SECONDS.toNanos(60);
        long emptySinceNanos = System.nanoTime();
        while (System.nanoTime() - emptySinceNanos < quietPeriodNanos) {
            if (System.nanoTime() > deadlineNanos) {
                throw new AssertionError("Container did not stay empty after aborted uploads");
            }
            try {
                Thread.sleep(250);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException();
            }
            if (blobContainerClient.listBlobs().iterator().hasNext()) {
                cleanupFiles();
                emptySinceNanos = System.nanoTime();
            }
        }
    }

    @Test
    void testCloseAfterInterruptedWriteDoesNotCreateFile()
            throws IOException
    {
        if (multipartWriteEnabled) {
            abort("Multipart writes buffer data without blocking, so an interrupt does not fail the write");
        }
        // stays below the single upload threshold, so nothing reaches the service before commit
        byte[] data = new byte[16 * 1024];
        Location location = createLocation("interruptedWrite");
        TrinoOutputStream outputStream = getFileSystem().newOutputFile(location).create();
        outputStream.write(data);
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> outputStream.write(data))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining(location.toString());
        }
        finally {
            Thread.interrupted();
        }
        assertThatThrownBy(outputStream::close)
                .isInstanceOf(IOException.class)
                .hasStackTraceContaining("after failed write");
        assertThat(getFileSystem().newInputFile(location).exists()).isFalse();
    }

    @Test
    void testCloseInterruptedWhileFlushingDoesNotCreateFile()
            throws IOException
    {
        if (multipartWriteEnabled) {
            abort("Multipart writes buffer data without blocking, so an interrupt does not fail the flush");
        }
        // stays inside the stream buffer, so close has data left to flush
        byte[] data = new byte[100];
        Location location = createLocation("interruptedClose");
        TrinoOutputStream outputStream = getFileSystem().newOutputFile(location).create();
        outputStream.write(data);
        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(outputStream::close)
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining(location.toString())
                    .hasStackTraceContaining("after failed write");
        }
        finally {
            Thread.interrupted();
        }
        assertThat(getFileSystem().newInputFile(location).exists()).isFalse();
    }

    @Test
    void testWasb()
            throws IOException
    {
        try (TempBlob tempBlob = new TempBlob(Location.of("wasb://%s@%s.blob.core.windows.net/wasb-test/%s".formatted(containerName, account, randomUUID())))) {
            assertThat(tempBlob.exists()).isFalse();

            TrinoInputFile inputFile = getFileSystem().newInputFile(tempBlob.location());
            assertThat(inputFile.location()).isEqualTo(tempBlob.location());
            assertThat(inputFile.exists()).isFalse();

            // create file with data
            tempBlob.createOrOverwrite("123456");
            assertThat(inputFile.length()).isEqualTo(6);
            try (TrinoInput input = inputFile.newInput()) {
                assertThat(input.readFully(0, 6).toStringUtf8()).isEqualTo("123456");
            }

            // delete the file
            tempBlob.close();
            assertThat(inputFile.exists()).isFalse();
        }
    }

    @Test
    @Override
    public void testFileWithTrailingWhitespace()
            throws IOException
    {
        if (useServerSideEncryptionWithCustomerKey()) {
            assertThatThrownBy(super::testFileWithTrailingWhitespace)
                    .hasStackTraceContaining("Status code 409, BlobUsesCustomerSpecifiedEncryption");
            abort("Azure requires decryption key to check for the existence of an encrypted file");
            return;
        }

        super.testFileWithTrailingWhitespace();
    }

    @Test
    @Override
    protected void testRenameFile()
            throws IOException
    {
        if (useServerSideEncryptionWithCustomerKey()) {
            assertThatThrownBy(super::testRenameFile)
                    .hasStackTraceContaining("Status code 409, BlobUsesCustomerSpecifiedEncryption");
            abort("Azure requires decryption key to rename an encrypted file");
            return;
        }

        super.testRenameFile();
    }

    @Test
    @Override
    public void testDirectoryExists()
            throws IOException
    {
        if (isHierarchical() && useServerSideEncryptionWithCustomerKey()) {
            assertThatThrownBy(super::testDirectoryExists)
                    .hasStackTraceContaining("Status code 409, BlobUsesCustomerSpecifiedEncryption");
            abort("Azure requires decryption key to check for the existence of an encrypted blob");
        }
        super.testDirectoryExists();
    }

    @Test
    void testListFilesStartingFromConsecutiveSlashesInLocation()
            throws IOException
    {
        // ADLS Gen2 hierarchical canonicalizes runs of slashes; verifies
        // EmulatedListFilesStartingFromIterator falls back to the slash-collapsed prefix.
        if (!isHierarchical()) {
            abort("Only ADLS Gen2 hierarchical canonicalizes `//` and routes through EmulatedListFilesStartingFromIterator");
        }
        try (Closer closer = Closer.create()) {
            Location file1 = createBlob(closer, "level0/level1-file1");
            Location file2 = createBlob(closer, "level0/level1-file2");

            Location doubledSlash = createLocation("level0").appendSuffix("//");
            ImmutableList.Builder<Location> builder = ImmutableList.builder();
            FileIterator iterator = getFileSystem().listFilesStartingFrom(doubledSlash, "level1-file1");
            while (iterator.hasNext()) {
                builder.add(iterator.next().location());
            }
            assertThat(builder.build()).containsExactlyInAnyOrder(file1, file2);
        }
    }

    @Test
    void testListBlobsWithLeadingSlash()
            throws IOException
    {
        if (isHierarchical()) {
            abort("ADLS Gen2 hierarchical canonicalizes runs of slashes, so blob names cannot start with a slash");
        }
        try (Closer closer = Closer.create()) {
            for (String name : ImmutableList.of("/leading-slash/file", "/leading-slash/nested/file")) {
                createBlobWithName(closer, name);
            }
            Location directory = getRootLocation().appendSuffix("/leading-slash/");

            ImmutableList.Builder<Location> files = ImmutableList.builder();
            FileIterator iterator = getFileSystem().listFiles(directory);
            while (iterator.hasNext()) {
                files.add(iterator.next().location());
            }
            assertThat(files.build()).containsExactlyInAnyOrder(
                    directory.appendSuffix("file"),
                    directory.appendSuffix("nested/file"));

            assertThat(getFileSystem().listDirectories(directory))
                    .containsExactly(directory.appendSuffix("nested/"));
        }
    }

    private void createBlobWithName(Closer closer, String name)
    {
        blobContainerClient.getBlobClient(name).upload(BinaryData.fromString("abc"));
        closer.register(() -> blobContainerClient.getBlobClient(name).deleteIfExists());
    }
}
