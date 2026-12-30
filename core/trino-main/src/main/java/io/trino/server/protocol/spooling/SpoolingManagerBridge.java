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

import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.server.protocol.spooling.SpoolingConfig.SegmentRetrievalMode;
import io.trino.spi.TrinoException;
import io.trino.spi.spool.SpooledLocation;
import io.trino.spi.spool.SpooledLocation.CoordinatorLocation;
import io.trino.spi.spool.SpooledLocation.DirectLocation;
import io.trino.spi.spool.SpooledSegmentHandle;
import io.trino.spi.spool.SpoolingContext;
import io.trino.spi.spool.SpoolingManager;
import jakarta.ws.rs.BadRequestException;
import jakarta.ws.rs.ServiceUnavailableException;

import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.spi.StandardErrorCode.CONFIGURATION_INVALID;
import static io.trino.spi.spool.SpooledLocation.coordinatorLocation;
import static io.trino.util.Ciphers.is256BitSecretKeySpec;
import static java.util.Objects.requireNonNull;
import static javax.crypto.Cipher.DECRYPT_MODE;
import static javax.crypto.Cipher.ENCRYPT_MODE;

public class SpoolingManagerBridge
        implements SpoolingManager
{
    private static final String CIPHER_TRANSFORMATION = "AES/GCM/NoPadding";
    private static final byte FORMAT_VERSION = 1;
    private static final int VERSION_LENGTH = 1;
    private static final int GCM_IV_LENGTH = 12;
    private static final int HEADER_LENGTH = VERSION_LENGTH + GCM_IV_LENGTH;
    private static final int GCM_TAG_LENGTH_BYTES = 16;
    private static final int GCM_TAG_LENGTH_BITS = GCM_TAG_LENGTH_BYTES * Byte.SIZE;
    private static final int MIN_DECODED_LENGTH = HEADER_LENGTH + GCM_TAG_LENGTH_BYTES;
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();
    private static final Base64.Encoder URL_ENCODER = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder URL_DECODER = Base64.getUrlDecoder();

    private final SpoolingManagerRegistry registry;
    private final SecretKey secretKey;
    private final SegmentRetrievalMode retrievalMode;

    @Inject
    public SpoolingManagerBridge(SpoolingConfig spoolingConfig, SpoolingManagerRegistry registry)
    {
        this.registry = requireNonNull(registry, "registry is null");
        requireNonNull(spoolingConfig, "spoolingConfig is null");
        this.retrievalMode = spoolingConfig.getRetrievalMode();
        this.secretKey = requireNonNull(spoolingConfig.getSharedSecretKey(), "sharedSecretKey is null");
        checkArgument(is256BitSecretKeySpec(this.secretKey), "sharedSecretKey must be a 256-bit AES key");
    }

    @Override
    public SpooledSegmentHandle create(SpoolingContext context)
    {
        return delegate().create(context);
    }

    @Override
    public OutputStream createOutputStream(SpooledSegmentHandle handle)
            throws IOException
    {
        return delegate().createOutputStream(handle);
    }

    @Override
    public InputStream openInputStream(SpooledSegmentHandle handle)
            throws IOException
    {
        return delegate().openInputStream(handle);
    }

    @Override
    public void acknowledge(SpooledSegmentHandle handle)
            throws IOException
    {
        delegate().acknowledge(handle);
    }

    @Override
    public SpooledLocation location(SpooledSegmentHandle handle)
            throws IOException
    {
        return switch (retrievalMode) {
            case STORAGE -> toUri(secretKey, directLocation(handle)
                    .orElseThrow(() -> new ServiceUnavailableException("Retrieval mode is STORAGE but cannot generate pre-signed URI")));
            case COORDINATOR_STORAGE_REDIRECT, WORKER_PROXY, COORDINATOR_PROXY -> switch (delegate().location(handle)) {
                case DirectLocation _ -> throw new IllegalStateException("Expected coordinator location but got direct one");
                case CoordinatorLocation coordinatorLocation -> coordinatorLocation(toUri(secretKey, coordinatorLocation.identifier()), coordinatorLocation.headers());
            };
        };
    }

    @Override
    public Optional<DirectLocation> directLocation(SpooledSegmentHandle handle)
            throws IOException
    {
        return switch (retrievalMode) {
            case STORAGE, COORDINATOR_STORAGE_REDIRECT -> delegate().directLocation(handle);
            case COORDINATOR_PROXY, WORKER_PROXY -> throw new TrinoException(CONFIGURATION_INVALID, "Retrieval mode doesn't allow for direct storage access");
        };
    }

    @Override
    public SpooledSegmentHandle handle(Slice identifier, Map<String, List<String>> headers)
    {
        return delegate().handle(fromUri(secretKey, identifier), headers);
    }

    @Override
    public boolean isRecoverableException(IOException exception)
    {
        return delegate().isRecoverableException(exception);
    }

    private SpoolingManager delegate()
    {
        return registry
                .getSpoolingManager()
                .orElseThrow(() -> new IllegalStateException("Spooling manager is not loaded"));
    }

    private static Slice toUri(SecretKey secretKey, Slice input)
    {
        try {
            byte[] iv = new byte[GCM_IV_LENGTH];
            SECURE_RANDOM.nextBytes(iv);

            Cipher cipher = Cipher.getInstance(CIPHER_TRANSFORMATION);
            cipher.init(ENCRYPT_MODE, secretKey, new GCMParameterSpec(GCM_TAG_LENGTH_BITS, iv));

            byte[] output = new byte[HEADER_LENGTH + input.length() + GCM_TAG_LENGTH_BYTES];
            output[0] = FORMAT_VERSION;
            System.arraycopy(iv, 0, output, VERSION_LENGTH, GCM_IV_LENGTH);

            cipher.updateAAD(output, 0, VERSION_LENGTH);
            cipher.doFinal(input.byteArray(), input.byteArrayOffset(), input.length(), output, HEADER_LENGTH);
            return wrappedBuffer(URL_ENCODER.encode(output));
        }
        catch (GeneralSecurityException e) {
            throw new RuntimeException("Could not encode segment identifier to URI", e);
        }
    }

    private static DirectLocation toUri(SecretKey secretKey, DirectLocation location)
    {
        return new DirectLocation(toUri(secretKey, location.identifier()), location.directUri(), location.headers());
    }

    private static Slice fromUri(SecretKey secretKey, Slice input)
    {
        byte[] decoded;
        try {
            byte[] encoded = input.isCompact() ? input.byteArray() : input.getBytes();
            decoded = URL_DECODER.decode(encoded);
        }
        catch (IllegalArgumentException e) {
            throw new BadRequestException("Invalid segment identifier");
        }

        if (decoded.length < MIN_DECODED_LENGTH || decoded[0] != FORMAT_VERSION) {
            throw new BadRequestException("Invalid segment identifier");
        }

        try {
            Cipher cipher = Cipher.getInstance(CIPHER_TRANSFORMATION);
            cipher.init(DECRYPT_MODE, secretKey, new GCMParameterSpec(GCM_TAG_LENGTH_BITS, decoded, VERSION_LENGTH, GCM_IV_LENGTH));
            cipher.updateAAD(decoded, 0, VERSION_LENGTH);
            return wrappedBuffer(cipher.doFinal(decoded, HEADER_LENGTH, decoded.length - HEADER_LENGTH));
        }
        catch (AEADBadTagException e) {
            throw new BadRequestException("Invalid segment identifier");
        }
        catch (GeneralSecurityException e) {
            throw new RuntimeException("Could not decode segment identifier from URI", e);
        }
    }
}
