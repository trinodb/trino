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
package io.trino.parquet.crypto;

import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.parquet.crypto.AesCipherUtils.validateKeyBytes;
import static java.util.Objects.requireNonNull;

/**
 * Settings for writing an encrypted Parquet file. Every column and the footer are encrypted
 * with the footer key using AES_GCM_V1. The AAD prefix, when present, is not stored in the
 * file, so readers must supply it. The footer key metadata is stored in plaintext.
 * <p>
 * Arrays are copied on construction only. Accessors return the internal arrays, which callers
 * must not modify.
 */
public record FileEncryptionProperties(byte[] footerKey, Optional<byte[]> aadPrefix, Optional<byte[]> footerKeyMetadata)
{
    public FileEncryptionProperties(byte[] footerKey)
    {
        this(footerKey, Optional.empty(), Optional.empty());
    }

    public FileEncryptionProperties(byte[] footerKey, byte[] aadPrefix)
    {
        this(footerKey, Optional.of(requireNonNull(aadPrefix, "aadPrefix is null")), Optional.empty());
    }

    public FileEncryptionProperties
    {
        footerKey = requireNonNull(footerKey, "footerKey is null").clone();
        aadPrefix = requireNonNull(aadPrefix, "aadPrefix is null").map(byte[]::clone);
        footerKeyMetadata = requireNonNull(footerKeyMetadata, "footerKeyMetadata is null").map(byte[]::clone);
        checkArgument(footerKey.length == 16 || footerKey.length == 24 || footerKey.length == 32, "footerKey must be 16, 24 or 32 bytes: %s", footerKey.length);
        validateKeyBytes(footerKey);
        checkArgument(aadPrefix.isEmpty() || aadPrefix.get().length > 0, "aadPrefix is empty");
    }
}
