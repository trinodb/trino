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
package io.trino.server.protocol.spooling;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.node.InternalNode;
import io.trino.server.ServerConfig;
import io.trino.server.protocol.spooling.SpoolingConfig.SegmentRetrievalMode;
import io.trino.spi.NodeVersion;
import io.trino.spi.spool.SpooledLocation;
import io.trino.spi.spool.SpooledLocation.CoordinatorLocation;
import io.trino.spi.spool.SpooledLocation.DirectLocation;
import io.trino.spi.spool.SpooledSegmentHandle;
import io.trino.spi.spool.SpoolingContext;
import io.trino.spi.spool.SpoolingManager;
import io.trino.spi.spool.SpoolingManagerContext;
import io.trino.spi.spool.SpoolingManagerFactory;
import jakarta.ws.rs.BadRequestException;
import org.junit.jupiter.api.Test;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.opentelemetry.api.OpenTelemetry.noop;
import static io.trino.server.protocol.spooling.SpoolingConfig.SegmentRetrievalMode.COORDINATOR_PROXY;
import static io.trino.server.protocol.spooling.SpoolingConfig.SegmentRetrievalMode.STORAGE;
import static io.trino.spi.spool.SpooledLocation.coordinatorLocation;
import static io.trino.testing.InterfaceTestUtils.assertAllMethodsOverridden;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static java.nio.charset.StandardCharsets.UTF_8;
import static javax.crypto.Cipher.ENCRYPT_MODE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestSpoolingManagerBridge
{
    private static final Map<String, List<String>> SAMPLE_HEADERS = ImmutableMap.of("X-Test-Header", ImmutableList.of("header-value"));

    @Test
    void testSpoolingManagerBridgeDelegatesAllMethods()
    {
        assertAllMethodsOverridden(SpoolingManager.class, SpoolingManagerBridge.class);
    }

    @Test
    void testRoundTripCoordinatorLocation()
            throws IOException
    {
        SpoolingManagerBridge bridge = createBridge(createRandomAesEncryptionKey(), COORDINATOR_PROXY);

        for (Slice rawIdentifier : ImmutableList.of(
                Slices.EMPTY_SLICE,
                utf8Slice("segment-identifier-spanning-multiple-aes-blocks-0123456789"))) {
            TestingSpooledSegmentHandle original = new TestingSpooledSegmentHandle(rawIdentifier, SAMPLE_HEADERS);
            SpooledLocation location = bridge.location(original);
            assertThat(location).isInstanceOf(CoordinatorLocation.class);
            assertThat(location.headers()).isEqualTo(SAMPLE_HEADERS);
            assertThat(location.identifier().toStringUtf8()).matches("[A-Za-z0-9_-]+");

            assertThat(bridge.handle(location.identifier(), SAMPLE_HEADERS)).isEqualTo(original);
        }
    }

    @Test
    void testRoundTripNonCompactSlices()
            throws IOException
    {
        SpoolingManagerBridge bridge = createBridge(createRandomAesEncryptionKey(), COORDINATOR_PROXY);

        byte[] paddedRaw = "prefix-query1/segment-0123456789-suffix".getBytes(UTF_8);
        Slice nonCompactRawIdentifier = wrappedBuffer(paddedRaw, 7, paddedRaw.length - 14);
        TestingSpooledSegmentHandle original = new TestingSpooledSegmentHandle(nonCompactRawIdentifier, SAMPLE_HEADERS);

        CoordinatorLocation location = (CoordinatorLocation) bridge.location(original);
        assertThat(bridge.handle(location.identifier(), SAMPLE_HEADERS)).isEqualTo(original);

        byte[] encodedBytes = location.identifier().getBytes();
        byte[] paddedEncoded = new byte[encodedBytes.length + 10];
        System.arraycopy(encodedBytes, 0, paddedEncoded, 5, encodedBytes.length);
        Slice nonCompactEncoded = wrappedBuffer(paddedEncoded, 5, encodedBytes.length);
        assertThat(bridge.handle(nonCompactEncoded, SAMPLE_HEADERS)).isEqualTo(original);
    }

    @Test
    void testRoundTripStorageLocation()
            throws IOException
    {
        SpoolingManagerBridge bridge = createBridge(createRandomAesEncryptionKey(), STORAGE);

        TestingSpooledSegmentHandle original = new TestingSpooledSegmentHandle(utf8Slice("storage-segment-identifier-payload"), SAMPLE_HEADERS);
        SpooledLocation location = bridge.location(original);

        assertThat(location).isInstanceOf(DirectLocation.class);
        DirectLocation directLocation = (DirectLocation) location;
        assertThat(directLocation.directUri()).isEqualTo(URI.create("https://storage.example/bucket/segment"));
        assertThat(directLocation.headers()).isEqualTo(SAMPLE_HEADERS);
        assertThat(directLocation.identifier().toStringUtf8()).matches("[A-Za-z0-9_-]+");

        assertThat(bridge.handle(directLocation.identifier(), SAMPLE_HEADERS)).isEqualTo(original);
    }

    @Test
    void testNonceUniqueness()
            throws IOException
    {
        SpoolingManagerBridge bridge = createBridge(createRandomAesEncryptionKey(), COORDINATOR_PROXY);
        TestingSpooledSegmentHandle original = new TestingSpooledSegmentHandle(utf8Slice("identical-segment-identifier"), ImmutableMap.of());

        Slice first = bridge.location(original).identifier();
        Slice second = bridge.location(original).identifier();

        assertThat(first).isNotEqualTo(second);
        assertThat(bridge.handle(first, ImmutableMap.of())).isEqualTo(original);
        assertThat(bridge.handle(second, ImmutableMap.of())).isEqualTo(original);
    }

    @Test
    void testInvalidIdentifiersRejectedUniformly()
            throws Exception
    {
        SecretKey secretKey = createRandomAesEncryptionKey();
        SpoolingManagerBridge bridge = createBridge(secretKey, COORDINATOR_PROXY);
        SpoolingManagerBridge otherKeyBridge = createBridge(createRandomAesEncryptionKey(), COORDINATOR_PROXY);

        Slice valid = bridge.location(new TestingSpooledSegmentHandle(utf8Slice("sensitive-segment-handle-data-123456"), ImmutableMap.of())).identifier();
        byte[] validBytes = Base64.getUrlDecoder().decode(valid.getBytes());

        byte[] shortPayload = new byte[28];
        shortPayload[0] = 1;

        Cipher ecbCipher = Cipher.getInstance("AES");
        ecbCipher.init(ENCRYPT_MODE, secretKey);
        Slice legacyEcbHandle = utf8Slice(Base64.getUrlEncoder().encodeToString(ecbCipher.doFinal("legacy-ecb-segment-identifier-payload".getBytes(UTF_8))));

        Slice wrongKeyHandle = otherKeyBridge.location(new TestingSpooledSegmentHandle(utf8Slice("segment-payload"), ImmutableMap.of())).identifier();

        List<Slice> invalidIdentifiers = ImmutableList.of(
                encode(flipBit(validBytes, 0)), // flipped version byte
                encode(flipBit(validBytes, 4)), // flipped IV byte
                encode(flipBit(validBytes, 15)), // flipped ciphertext byte
                encode(flipBit(validBytes, validBytes.length - 1)), // flipped tag byte
                encode(Arrays.copyOf(validBytes, validBytes.length + 1)), // appended byte
                encode(Arrays.copyOf(validBytes, validBytes.length - 1)), // truncated valid handle
                Slices.EMPTY_SLICE,
                encode(shortPayload), // shorter than version + IV + tag
                utf8Slice("not!valid@base64"),
                utf8Slice("AAAA+BBB/CCC"), // non-URL-safe Base64
                wrongKeyHandle,
                legacyEcbHandle);

        for (Slice invalidIdentifier : invalidIdentifiers) {
            assertInvalidIdentifier(bridge, invalidIdentifier);
        }
    }

    private static void assertInvalidIdentifier(SpoolingManagerBridge bridge, Slice identifier)
    {
        assertThatThrownBy(() -> bridge.handle(identifier, ImmutableMap.of()))
                .isExactlyInstanceOf(BadRequestException.class)
                .hasMessage("Invalid segment identifier")
                .hasNoCause();
    }

    private static byte[] flipBit(byte[] bytes, int index)
    {
        byte[] copy = bytes.clone();
        copy[index] ^= 0x01;
        return copy;
    }

    private static Slice encode(byte[] bytes)
    {
        return wrappedBuffer(Base64.getUrlEncoder().withoutPadding().encode(bytes));
    }

    private static SpoolingManagerBridge createBridge(SecretKey secretKey, SegmentRetrievalMode retrievalMode)
    {
        SpoolingConfig config = new SpoolingConfig()
                .setSharedSecretKey(Base64.getEncoder().encodeToString(secretKey.getEncoded()))
                .setRetrievalMode(retrievalMode);
        return new SpoolingManagerBridge(config, createRegistry());
    }

    private static SpoolingManagerRegistry createRegistry()
    {
        SpoolingManagerRegistry registry = new SpoolingManagerRegistry(
                new InternalNode("node-id", "node-instance", URI.create("http://localhost:8080"), NodeVersion.UNKNOWN, true),
                new ServerConfig(),
                new SpoolingEnabledConfig(),
                noop(),
                noopTracer());
        registry.loadSpoolingManager(new TestingSpoolingManagerFactory(), ImmutableMap.of());
        return registry;
    }

    private static class TestingSpoolingManagerFactory
            implements SpoolingManagerFactory
    {
        @Override
        public String getName()
        {
            return "testing";
        }

        @Override
        public SpoolingManager create(Map<String, String> config, SpoolingManagerContext context)
        {
            return new TestingSpoolingManager();
        }
    }

    private static class TestingSpoolingManager
            implements SpoolingManager
    {
        @Override
        public SpooledSegmentHandle create(SpoolingContext context)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public OutputStream createOutputStream(SpooledSegmentHandle handle)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public InputStream openInputStream(SpooledSegmentHandle handle)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void acknowledge(SpooledSegmentHandle handle)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<DirectLocation> directLocation(SpooledSegmentHandle handle)
        {
            TestingSpooledSegmentHandle testingHandle = (TestingSpooledSegmentHandle) handle;
            return Optional.of(new DirectLocation(testingHandle.rawIdentifier(), URI.create("https://storage.example/bucket/segment"), testingHandle.headers()));
        }

        @Override
        public SpooledLocation location(SpooledSegmentHandle handle)
        {
            TestingSpooledSegmentHandle testingHandle = (TestingSpooledSegmentHandle) handle;
            return coordinatorLocation(testingHandle.rawIdentifier(), testingHandle.headers());
        }

        @Override
        public SpooledSegmentHandle handle(Slice identifier, Map<String, List<String>> headers)
        {
            return new TestingSpooledSegmentHandle(identifier, headers);
        }

        @Override
        public boolean isRecoverableException(IOException exception)
        {
            return false;
        }
    }

    private record TestingSpooledSegmentHandle(Slice rawIdentifier, Map<String, List<String>> headers)
            implements SpooledSegmentHandle
    {
        @Override
        public Instant expirationTime()
        {
            return Instant.EPOCH;
        }

        @Override
        public String identifier()
        {
            return rawIdentifier.toStringUtf8();
        }

        @Override
        public String encoding()
        {
            return "json";
        }
    }
}
