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

import org.apache.parquet.format.AesGcmV1;
import org.apache.parquet.format.EncryptionAlgorithm;
import org.apache.parquet.format.FileCryptoMetaData;

import java.security.SecureRandom;
import java.util.Optional;

import static com.google.common.primitives.Bytes.concat;
import static java.util.Objects.requireNonNull;

public class FileEncryptionContext
{
    private static final int AAD_FILE_UNIQUE_LENGTH = 8;

    private final AesGcmEncryptor encryptor;
    private final byte[] fileAad;
    private final FileCryptoMetaData fileCryptoMetaData;

    public FileEncryptionContext(FileEncryptionProperties fileEncryptionProperties)
    {
        requireNonNull(fileEncryptionProperties, "fileEncryptionProperties is null");
        byte[] aadFileUnique = new byte[AAD_FILE_UNIQUE_LENGTH];
        new SecureRandom().nextBytes(aadFileUnique);
        Optional<byte[]> aadPrefix = fileEncryptionProperties.aadPrefix();
        this.fileCryptoMetaData = new FileCryptoMetaData(EncryptionAlgorithm.AES_GCM_V1(new AesGcmV1()
                .setAad_file_unique(aadFileUnique)
                .setSupply_aad_prefix(aadPrefix.isPresent())));
        fileEncryptionProperties.footerKeyMetadata().ifPresent(fileCryptoMetaData::setKey_metadata);
        this.fileAad = aadPrefix.map(prefix -> concat(prefix, aadFileUnique)).orElse(aadFileUnique);
        this.encryptor = new AesGcmEncryptor(fileEncryptionProperties.footerKey());
    }

    public AesGcmEncryptor getEncryptor()
    {
        return encryptor;
    }

    /**
     * Returns the internal array without copying, as it is read for every page. Callers must
     * not modify it.
     */
    public byte[] getFileAad()
    {
        return fileAad;
    }

    public FileCryptoMetaData getFileCryptoMetaData()
    {
        return fileCryptoMetaData;
    }
}
