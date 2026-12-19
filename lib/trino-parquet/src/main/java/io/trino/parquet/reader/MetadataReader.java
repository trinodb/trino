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
package io.trino.parquet.reader;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.ParquetWriteValidation;
import io.trino.parquet.PrefetchedSlice;
import io.trino.parquet.cache.ParquetFooterCache;
import io.trino.parquet.cache.ParquetFooterCacheKey;
import io.trino.parquet.crypto.AesCipherUtils;
import io.trino.parquet.crypto.AesGcmEncryptor;
import io.trino.parquet.crypto.FileDecryptionContext;
import io.trino.parquet.crypto.FileDecryptionProperties;
import io.trino.parquet.crypto.ParquetCryptoException;
import io.trino.parquet.metadata.FileMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import org.apache.parquet.CorruptStatistics;
import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.format.BlockCipher.Decryptor;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.FileCryptoMetaData;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.InterningProtocol;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.Statistics;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import shaded.parquet.org.apache.thrift.TException;
import shaded.parquet.org.apache.thrift.protocol.TCompactProtocol;
import shaded.parquet.org.apache.thrift.transport.TIOStreamTransport;
import shaded.parquet.org.apache.thrift.transport.TTransportException;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static io.trino.parquet.ParquetMetadataConverter.fromParquetStatistics;
import static io.trino.parquet.ParquetReaderOptions.DEFAULT_FOOTER_READ_SIZE;
import static io.trino.parquet.ParquetValidationUtils.validateParquet;
import static io.trino.parquet.ParquetValidationUtils.validateParquetCrypto;
import static io.trino.parquet.crypto.AesCipherUtils.GCM_TAG_LENGTH;
import static io.trino.parquet.crypto.AesCipherUtils.NONCE_LENGTH;
import static java.lang.Boolean.FALSE;
import static java.lang.Boolean.TRUE;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.lang.System.arraycopy;
import static java.util.Objects.requireNonNull;
import static org.apache.parquet.format.Util.readFileCryptoMetaData;
import static org.apache.parquet.format.Util.readFileMetaData;
import static shaded.parquet.org.apache.thrift.TBaseHelper.copyBinary;

public final class MetadataReader
{
    private static final Slice MAGIC = Slices.utf8Slice("PAR1");
    private static final Slice EMAGIC = Slices.utf8Slice("PARE");
    private static final int POST_SCRIPT_SIZE = Integer.BYTES + MAGIC.length();

    private MetadataReader() {}

    @VisibleForTesting
    public static ParquetMetadata readFooter(ParquetDataSource dataSource, Optional<FileDecryptionProperties> fileDecryptionProperties)
            throws IOException
    {
        return readFooter(dataSource, DEFAULT_FOOTER_READ_SIZE, Optional.empty(), Optional.empty(), fileDecryptionProperties);
    }

    public static ParquetMetadata readFooter(ParquetDataSource dataSource, ParquetReaderOptions options, Optional<ParquetWriteValidation> parquetWriteValidation, Optional<FileDecryptionProperties> fileDecryptionProperties)
            throws IOException
    {
        requireNonNull(options, "options is null");
        Slice tailBuffer = readTailBuffer(dataSource, options.getFooterReadSize(), Optional.of(options.getMaxFooterReadSize()));
        return parseFooterInternal(dataSource.getId(), dataSource.getEstimatedSize(), tailBuffer, parquetWriteValidation, fileDecryptionProperties, options.isUseColumnIndex()).metadata();
    }

    public static ParquetMetadata readFooter(
            ParquetDataSource dataSource,
            ParquetReaderOptions options,
            Optional<ParquetWriteValidation> parquetWriteValidation,
            Optional<FileDecryptionProperties> fileDecryptionProperties,
            ParquetFooterCache parquetFooterCache,
            ParquetFooterCacheKey cacheKey)
            throws IOException
    {
        requireNonNull(options, "options is null");
        requireNonNull(parquetFooterCache, "parquetFooterCache is null");
        requireNonNull(cacheKey, "cacheKey is null");

        try {
            Optional<Slice> footerBytes = parquetFooterCache.get(cacheKey);
            if (footerBytes.isPresent()) {
                try {
                    return parseFooterInternal(dataSource.getId(), dataSource.getEstimatedSize(), footerBytes.get(), parquetWriteValidation, fileDecryptionProperties, options.isUseColumnIndex()).metadata();
                }
                catch (IOException | RuntimeException _) {
                    invalidateParquetFooterCache(parquetFooterCache, cacheKey);
                }
            }
        }
        catch (IOException | RuntimeException _) {
            invalidateParquetFooterCache(parquetFooterCache, cacheKey);
        }

        Slice tailBuffer = readTailBuffer(dataSource, options.getFooterReadSize(), Optional.of(options.getMaxFooterReadSize()));
        ParsedFooter parsedFooter = parseFooterInternal(dataSource.getId(), dataSource.getEstimatedSize(), tailBuffer, parquetWriteValidation, fileDecryptionProperties, options.isUseColumnIndex());
        try {
            parquetFooterCache.put(cacheKey, parsedFooter.cacheBytes());
        }
        catch (RuntimeException _) {
            // Footer cache failures should not affect reads.
        }
        return parsedFooter.metadata();
    }

    public static ParquetMetadata readFooter(ParquetDataSource dataSource, DataSize footerReadSize, Optional<DataSize> maxFooterReadSize, Optional<ParquetWriteValidation> parquetWriteValidation, Optional<FileDecryptionProperties> fileDecryptionProperties)
            throws IOException
    {
        return parseFooter(dataSource.getId(), dataSource.getEstimatedSize(), readTailBuffer(dataSource, footerReadSize, maxFooterReadSize), parquetWriteValidation, fileDecryptionProperties);
    }

    @VisibleForTesting
    public static Slice readFooterBytes(ParquetDataSource dataSource, ParquetReaderOptions options)
            throws IOException
    {
        requireNonNull(options, "options is null");
        Slice buffer = readTailBuffer(dataSource, options.getFooterReadSize(), Optional.of(options.getMaxFooterReadSize()));
        int metadataLength = buffer.getInt(buffer.length() - POST_SCRIPT_SIZE);
        int completeFooterSize = metadataLength + POST_SCRIPT_SIZE;
        return buffer.slice(buffer.length() - completeFooterSize, completeFooterSize);
    }

    private static Slice readTailBuffer(ParquetDataSource dataSource, DataSize footerReadSize, Optional<DataSize> maxFooterReadSize)
            throws IOException
    {
        // Parquet File Layout:
        //
        // MAGIC
        // variable: Data
        // variable: Page Indexes (optional)
        // variable: Metadata
        // 4 bytes: MetadataLength
        // MAGIC

        validateParquet(dataSource.getEstimatedSize() >= MAGIC.length() + POST_SCRIPT_SIZE, dataSource.getId(), "%s is not a valid Parquet File", dataSource.getId());

        // Read the tail of the file
        long estimatedFileSize = dataSource.getEstimatedSize();
        long footerReadSizeInBytes = footerReadSize.toBytes();
        validateParquet(footerReadSizeInBytes >= POST_SCRIPT_SIZE, dataSource.getId(), "Parquet footer read size must be at least %s bytes", POST_SCRIPT_SIZE);
        long expectedReadSize = min(estimatedFileSize, footerReadSizeInBytes);
        Slice buffer = dataSource.readTail(toIntExact(expectedReadSize));

        Slice magic = buffer.slice(buffer.length() - MAGIC.length(), MAGIC.length());
        validateParquet(MAGIC.equals(magic) || EMAGIC.equals(magic), dataSource.getId(), "Expected magic number: %s or %s got: %s", MAGIC.toStringUtf8(), EMAGIC.toStringUtf8(), magic.toStringUtf8());

        int metadataLength = buffer.getInt(buffer.length() - POST_SCRIPT_SIZE);
        long metadataIndex = estimatedFileSize - POST_SCRIPT_SIZE - metadataLength;
        validateParquet(
                metadataIndex >= MAGIC.length() && metadataIndex < estimatedFileSize - POST_SCRIPT_SIZE,
                dataSource.getId(),
                "Metadata index: %s out of range",
                metadataIndex);

        int completeFooterSize = metadataLength + POST_SCRIPT_SIZE;
        if (maxFooterReadSize.isPresent() && completeFooterSize > maxFooterReadSize.get().toBytes()) {
            throw new ParquetCorruptionException(
                    dataSource.getId(),
                    "Parquet footer size %s exceeds maximum allowed size %s",
                    DataSize.ofBytes(completeFooterSize).succinct(),
                    maxFooterReadSize.get().succinct());
        }
        if (completeFooterSize > buffer.length()) {
            // initial read was not large enough, so just read again with the correct size
            buffer = dataSource.readTail(completeFooterSize);
        }
        return buffer;
    }

    private static void invalidateParquetFooterCache(ParquetFooterCache parquetFooterCache, ParquetFooterCacheKey cacheKey)
    {
        try {
            parquetFooterCache.invalidate(cacheKey);
        }
        catch (RuntimeException _) {
            // Footer cache failures should not affect reads.
        }
    }

    /**
     * Parses Parquet footer metadata from a suffix of the file ending at {@code estimatedFileSize}.
     * <p>
     * {@code footerBytes} must be a contiguous suffix of the file containing at least the complete footer
     * (metadata, length, and magic). Any bytes preceding the footer in {@code footerBytes} may be reused
     * as prefetched page indexes.
     */
    public static ParquetMetadata parseFooter(
            ParquetDataSourceId dataSourceId,
            long estimatedFileSize,
            Slice footerBytes,
            Optional<ParquetWriteValidation> parquetWriteValidation,
            Optional<FileDecryptionProperties> fileDecryptionProperties)
            throws IOException
    {
        return parseFooterInternal(dataSourceId, estimatedFileSize, footerBytes, parquetWriteValidation, fileDecryptionProperties, true).metadata();
    }

    private static ParsedFooter parseFooterInternal(
            ParquetDataSourceId dataSourceId,
            long estimatedFileSize,
            Slice footerBytes,
            Optional<ParquetWriteValidation> parquetWriteValidation,
            Optional<FileDecryptionProperties> fileDecryptionProperties,
            boolean prefetchPageIndexes)
            throws IOException
    {
        requireNonNull(dataSourceId, "dataSourceId is null");
        requireNonNull(footerBytes, "footerBytes is null");
        validateParquet(estimatedFileSize >= MAGIC.length() + POST_SCRIPT_SIZE, dataSourceId, "%s is not a valid Parquet File", dataSourceId);
        validateParquet(footerBytes.length() >= POST_SCRIPT_SIZE, dataSourceId, "Footer is too small");

        Slice magic = footerBytes.slice(footerBytes.length() - MAGIC.length(), MAGIC.length());
        validateParquet(MAGIC.equals(magic) || EMAGIC.equals(magic), dataSourceId, "Expected magic number: %s or %s got: %s", MAGIC.toStringUtf8(), EMAGIC.toStringUtf8(), magic.toStringUtf8());

        int metadataLength = footerBytes.getInt(footerBytes.length() - POST_SCRIPT_SIZE);
        long metadataIndex = estimatedFileSize - POST_SCRIPT_SIZE - metadataLength;
        validateParquet(
                metadataIndex >= MAGIC.length() && metadataIndex < estimatedFileSize - POST_SCRIPT_SIZE,
                dataSourceId,
                "Metadata index: %s out of range",
                metadataIndex);

        int completeFooterSize = metadataLength + POST_SCRIPT_SIZE;
        validateParquet(completeFooterSize <= footerBytes.length(), dataSourceId, "Footer bytes do not contain complete footer");
        Slice metadata = footerBytes.slice(footerBytes.length() - completeFooterSize, metadataLength);
        SliceInput metadataStream = metadata.getInput();

        Optional<FileDecryptionContext> decryptionContext = Optional.empty();
        Decryptor footerDecryptor = null;
        byte[] aad = null;

        boolean encryptedFooterMode = EMAGIC.equals(magic);
        if (encryptedFooterMode) {
            validateParquetCrypto(fileDecryptionProperties.isPresent(), dataSourceId, "fileDecryptionProperties cannot be null when encryptedFooterMode is true");
            FileCryptoMetaData fileCryptoMetaData = readFileCryptoMetaData(metadataStream);
            validateParquetCrypto(fileCryptoMetaData != null, dataSourceId, "FileCryptoMetaData cannot be null when encryptedFooterMode is true");
            decryptionContext = Optional.of(new FileDecryptionContext(dataSourceId, fileDecryptionProperties.get(), fileCryptoMetaData.getEncryption_algorithm(), Optional.ofNullable(fileCryptoMetaData.getKey_metadata())));
            footerDecryptor = decryptionContext.get().getFooterDecryptor();
            aad = AesCipherUtils.createFooterAAD(decryptionContext.get().getFileAad());
        }

        FileMetaData fileMetaData;
        if (encryptedFooterMode) {
            fileMetaData = readFileMetaData(metadataStream, footerDecryptor, aad);
        }
        else {
            fileMetaData = readPlaintextFileMetadata(metadata, metadataStream);
        }
        if (!encryptedFooterMode && fileDecryptionProperties.isPresent()) {
            if (!fileMetaData.isSetEncryption_algorithm()) {
                // Plaintext file — detect files that were not encrypted by mistake
                if (!fileDecryptionProperties.get().isPlaintextFilesAllowed()) {
                    throw new ParquetCryptoException("Applying decryptor on plaintext file: %s", dataSourceId);
                }
            }
            else {
                // Footer is not encrypted, but some columns might be encrypted
                decryptionContext = Optional.of(new FileDecryptionContext(dataSourceId, fileDecryptionProperties.get(), fileMetaData.getEncryption_algorithm(), Optional.ofNullable(fileMetaData.getFooter_signing_key_metadata())));
                if (fileDecryptionProperties.get().isCheckFooterIntegrity()) {
                    verifyFooterIntegrity(dataSourceId, metadataStream, decryptionContext.get(), metadataLength);
                }
            }
        }

        Optional<PrefetchedSlice> prefetchedPageIndexes = Optional.empty();
        Slice cacheBytes = footerBytes.slice(footerBytes.length() - completeFooterSize, completeFooterSize);
        if (prefetchPageIndexes && footerBytes.length() > completeFooterSize && footerBytes.length() <= estimatedFileSize) {
            long bufferStart = estimatedFileSize - footerBytes.length();
            PageIndexBounds bounds = findPageIndexBounds(fileMetaData, bufferStart, metadataIndex);
            // Verify the trailing metadata ends at metadataIndex so a wrong estimatedFileSize
            // (e.g. a stale manifest size paired with an S3 suffix read) falls back to planRead.
            if (bounds.matchesFooterStart() && bounds.earliestOffsetInBuffer() < metadataIndex) {
                int indexStartInBuffer = toIntExact(bounds.earliestOffsetInBuffer() - bufferStart);
                int indexRegionLength = toIntExact(metadataIndex - bounds.earliestOffsetInBuffer());
                prefetchedPageIndexes = Optional.of(new PrefetchedSlice(
                        bounds.earliestOffsetInBuffer(),
                        footerBytes.slice(indexStartInBuffer, indexRegionLength)));
                if (bounds.allIndexesInBuffer()) {
                    cacheBytes = footerBytes.slice(indexStartInBuffer, toIntExact(estimatedFileSize - bounds.earliestOffsetInBuffer()));
                }
            }
        }

        ParquetMetadata parquetMetadata = new ParquetMetadata(fileMetaData, dataSourceId, decryptionContext, prefetchedPageIndexes);
        validateFileMetadata(dataSourceId, parquetMetadata.getFileMetaData(), parquetWriteValidation);
        return new ParsedFooter(parquetMetadata, cacheBytes);
    }

    private static PageIndexBounds findPageIndexBounds(FileMetaData fileMetaData, long bufferStart, long footerStart)
    {
        PageIndexBounds bounds = new PageIndexBounds(bufferStart, footerStart);
        List<RowGroup> rowGroups = fileMetaData.getRow_groups();
        if (rowGroups == null) {
            return bounds;
        }
        for (RowGroup rowGroup : rowGroups) {
            List<ColumnChunk> columns = rowGroup.getColumns();
            if (columns == null) {
                continue;
            }
            for (ColumnChunk column : columns) {
                if (column.isSetColumn_index_offset() && column.isSetColumn_index_length()) {
                    bounds.addIndex(column.getColumn_index_offset(), column.getColumn_index_length());
                }
                if (column.isSetOffset_index_offset() && column.isSetOffset_index_length()) {
                    bounds.addIndex(column.getOffset_index_offset(), column.getOffset_index_length());
                }
                ColumnMetaData columnMetaData = column.getMeta_data();
                if (columnMetaData != null && columnMetaData.isSetBloom_filter_offset() && columnMetaData.isSetBloom_filter_length()) {
                    bounds.addTrailingSection(columnMetaData.getBloom_filter_offset(), columnMetaData.getBloom_filter_length());
                }
            }
        }
        return bounds;
    }

    private record ParsedFooter(ParquetMetadata metadata, Slice cacheBytes) {}

    private static final class PageIndexBounds
    {
        private final long bufferStart;
        private final long footerStart;
        private long earliestOffsetInBuffer;
        private long latestTrailingEnd = -1;
        private boolean allIndexesInBuffer = true;

        private PageIndexBounds(long bufferStart, long footerStart)
        {
            this.bufferStart = bufferStart;
            this.footerStart = footerStart;
            this.earliestOffsetInBuffer = footerStart;
        }

        public void addIndex(long offset, int length)
        {
            if (length <= 0) {
                return;
            }
            addTrailingSection(offset, length);
            if (offset >= bufferStart && offset <= footerStart - length) {
                earliestOffsetInBuffer = min(earliestOffsetInBuffer, offset);
            }
            else {
                allIndexesInBuffer = false;
            }
        }

        public void addTrailingSection(long offset, int length)
        {
            if (length <= 0 || offset < 0 || offset > Long.MAX_VALUE - length) {
                return;
            }
            latestTrailingEnd = max(latestTrailingEnd, offset + length);
        }

        public long earliestOffsetInBuffer()
        {
            return earliestOffsetInBuffer;
        }

        public boolean allIndexesInBuffer()
        {
            return allIndexesInBuffer;
        }

        public boolean matchesFooterStart()
        {
            return latestTrailingEnd == footerStart;
        }
    }

    private static FileMetaData readPlaintextFileMetadata(Slice metadata, SliceInput input)
            throws IOException
    {
        try (var transport = new FooterTransport(metadata, input)) {
            FileMetaData fileMetadata = new FileMetaData();
            fileMetadata.read(new InterningProtocol(new TCompactProtocol(transport))
            {
                @Override
                public ByteBuffer readBinary()
                        throws TException
                {
                    // Metadata consumers access the entire backing array of binary fields, including statistics.
                    return copyBinary(super.readBinary());
                }
            });
            return fileMetadata;
        }
        catch (TException e) {
            throw new IOException("Cannot read Parquet file metadata: " + e.getMessage(), e);
        }
    }

    // Parquet's shaded Thrift has no TMemoryInputTransport, and the stream transport used by Util never enables TCompactProtocol's in-buffer reads
    private static final class FooterTransport
            extends TIOStreamTransport
    {
        private final Slice buffer;
        private final SliceInput input;

        public FooterTransport(Slice buffer, SliceInput input)
                throws TTransportException
        {
            super(input);
            this.buffer = buffer;
            this.input = input;
        }

        @Override
        public byte[] getBuffer()
        {
            return buffer.byteArray();
        }

        @Override
        public int getBufferPosition()
        {
            return buffer.byteArrayOffset() + toIntExact(input.position());
        }

        @Override
        public int getBytesRemainingInBuffer()
        {
            return input.available();
        }

        @Override
        public void consumeBuffer(int length)
        {
            input.setPosition(input.position() + length);
        }

        @Override
        public int read(byte[] target, int offset, int length)
                throws TTransportException
        {
            if (length > 0 && input.available() == 0) {
                throw new TTransportException("Truncated Parquet footer");
            }
            return super.read(target, offset, length);
        }

        @Override
        public void checkReadBytesAvailable(long length)
                throws TTransportException
        {
            super.checkReadBytesAvailable(length);
            if (length > input.available()) {
                throw new TTransportException("Truncated Parquet footer");
            }
        }
    }

    public static org.apache.parquet.column.statistics.Statistics<?> readStats(Optional<String> fileCreatedBy, Optional<Statistics> statisticsFromFile, PrimitiveType type)
    {
        Statistics statistics = statisticsFromFile.orElse(null);
        org.apache.parquet.column.statistics.Statistics<?> columnStatistics = fromParquetStatistics(fileCreatedBy.orElse(null), statistics, type);

        if (isStringType(type)
                && statistics != null
                && !statistics.isSetMin_value() && !statistics.isSetMax_value() // the min,max fields used for UTF8 since Parquet PARQUET-1025
                && statistics.isSetMin() && statistics.isSetMax()  // the min,max fields used for UTF8 before Parquet PARQUET-1025
                && columnStatistics.genericGetMin() == null && columnStatistics.genericGetMax() == null
                && !CorruptStatistics.shouldIgnoreStatistics(fileCreatedBy.orElse(null), type.getPrimitiveTypeName())) {
            columnStatistics = tryReadOldUtf8Stats(statistics, (BinaryStatistics) columnStatistics);
        }

        return columnStatistics;
    }

    private static boolean isStringType(PrimitiveType type)
    {
        if (type.getLogicalTypeAnnotation() == null) {
            return false;
        }

        return type.getLogicalTypeAnnotation()
                .accept(new LogicalTypeAnnotation.LogicalTypeAnnotationVisitor<Boolean>()
                {
                    @Override
                    public Optional<Boolean> visit(LogicalTypeAnnotation.StringLogicalTypeAnnotation stringLogicalType)
                    {
                        return Optional.of(TRUE);
                    }
                })
                .orElse(FALSE);
    }

    private static org.apache.parquet.column.statistics.Statistics<?> tryReadOldUtf8Stats(Statistics statistics, BinaryStatistics columnStatistics)
    {
        byte[] min = statistics.getMin();
        byte[] max = statistics.getMax();

        if (Arrays.equals(min, max)) {
            // If min=max, then there is single value only
            min = min.clone();
            max = min;
        }
        else {
            int commonPrefix = commonPrefix(min, max);

            // For min we can retain all-ASCII, because this produces a strictly lower value.
            int minGoodLength = commonPrefix;
            while (minGoodLength < min.length && isAscii(min[minGoodLength])) {
                minGoodLength++;
            }

            // For max we can be sure only of the part matching the min. When they differ, we can consider only one next, and only if both are ASCII
            int maxGoodLength = commonPrefix;
            if (maxGoodLength < max.length && maxGoodLength < min.length && isAscii(min[maxGoodLength]) && isAscii(max[maxGoodLength])) {
                maxGoodLength++;
            }
            // Incrementing 127 would overflow. Incrementing within non-ASCII can have side-effects.
            while (maxGoodLength > 0 && (max[maxGoodLength - 1] == 127 || !isAscii(max[maxGoodLength - 1]))) {
                maxGoodLength--;
            }
            if (maxGoodLength == 0) {
                // We can return just min bound, but code downstream likely expects both are present or both are absent.
                return columnStatistics;
            }

            min = Arrays.copyOf(min, minGoodLength);
            max = Arrays.copyOf(max, maxGoodLength);
            max[maxGoodLength - 1]++;
        }

        return org.apache.parquet.column.statistics.Statistics
                .getBuilderForReading(columnStatistics.type())
                .withMin(min)
                .withMax(max)
                .withNumNulls(!columnStatistics.isNumNullsSet() && statistics.isSetNull_count() ? statistics.getNull_count() : columnStatistics.getNumNulls())
                .build();
    }

    private static boolean isAscii(byte b)
    {
        return 0 <= b;
    }

    private static int commonPrefix(byte[] a, byte[] b)
    {
        int commonPrefixLength = 0;
        while (commonPrefixLength < a.length && commonPrefixLength < b.length && a[commonPrefixLength] == b[commonPrefixLength]) {
            commonPrefixLength++;
        }
        return commonPrefixLength;
    }

    private static void validateFileMetadata(ParquetDataSourceId dataSourceId, FileMetadata fileMetaData, Optional<ParquetWriteValidation> parquetWriteValidation)
            throws ParquetCorruptionException
    {
        if (parquetWriteValidation.isEmpty()) {
            return;
        }
        ParquetWriteValidation writeValidation = parquetWriteValidation.get();
        writeValidation.validateTimeZone(
                dataSourceId,
                Optional.ofNullable(fileMetaData.getKeyValueMetaData().get("writer.time.zone")));
        writeValidation.validateColumns(dataSourceId, fileMetaData.getSchema());
    }

    private static void verifyFooterIntegrity(ParquetDataSourceId dataSourceId, SliceInput metadataStream, FileDecryptionContext decryptionContext, int metadataLength)
    {
        byte[] nonce = new byte[NONCE_LENGTH];
        metadataStream.read(nonce);

        byte[] gcmTag = new byte[GCM_TAG_LENGTH];
        metadataStream.read(gcmTag);

        // read only the serialized footer without the tags
        int footerSignatureLength = NONCE_LENGTH + GCM_TAG_LENGTH;
        byte[] footer = new byte[metadataLength - footerSignatureLength];
        metadataStream.setPosition(0);
        metadataStream.read(footer, 0, footer.length);
        byte[] signedFooterAAD = AesCipherUtils.createFooterAAD(decryptionContext.getFileAad());

        AesGcmEncryptor footerSigner = decryptionContext.getFooterEncryptor();
        byte[] encryptedFooterBytes = footerSigner.encrypt(false, footer, nonce, signedFooterAAD);
        byte[] calculatedTag = new byte[GCM_TAG_LENGTH];
        arraycopy(encryptedFooterBytes, encryptedFooterBytes.length - GCM_TAG_LENGTH, calculatedTag, 0, GCM_TAG_LENGTH);
        validateParquetCrypto(Arrays.equals(gcmTag, calculatedTag), dataSourceId, "Signature mismatch in plaintext footer");
    }
}
