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
package io.trino.parquet.writer;

import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Ints;
import io.airlift.units.DataSize;
import io.trino.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.column.ParquetProperties;

import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.Objects.requireNonNull;

public class ParquetWriterOptions
{
    private static final DataSize DEFAULT_MAX_ROW_GROUP_SIZE = DataSize.of(128, MEGABYTE);
    public static final int DEFAULT_MAX_ROW_GROUP_ROW_COUNT = Integer.MAX_VALUE;
    private static final DataSize DEFAULT_MAX_PAGE_SIZE = DataSize.ofBytes(ParquetProperties.DEFAULT_PAGE_SIZE);
    public static final DataSize DEFAULT_MAX_DICTIONARY_PAGE_SIZE = DataSize.ofBytes(ParquetProperties.DEFAULT_DICTIONARY_PAGE_SIZE);
    public static final int DEFAULT_MAX_PAGE_VALUE_COUNT = 60_000;
    public static final int DEFAULT_BATCH_SIZE = 10_000;
    public static final DataSize DEFAULT_MAX_BLOOM_FILTER_SIZE = DataSize.of(1, MEGABYTE);
    public static final double DEFAULT_BLOOM_FILTER_FPP = 0.05;
    public static final boolean DEFAULT_USE_DELTA_LENGTH_BYTE_ARRAY_ENCODING = true;

    public static ParquetWriterOptions.Builder builder()
    {
        return new ParquetWriterOptions.Builder();
    }

    private final int maxRowGroupSize;
    private final int maxRowGroupRowCount;
    private final int maxPageSize;
    private final int maxDictionaryPageSize;
    private final int maxPageValueCount;
    private final boolean pageIndexEnabled;
    private final int batchSize;
    private final int maxBloomFilterSize;
    private final double bloomFilterFpp;
    // Set of column dot paths to columns with bloom filters
    private final Set<String> bloomFilterColumns;
    // Set of column dot paths to columns written without dictionary encoding
    private final Set<String> dictionaryDisabledColumns;
    private final boolean useDeltaLengthByteArrayEncoding;
    private final Optional<FileEncryptionProperties> fileEncryptionProperties;

    private ParquetWriterOptions(
            DataSize maxBlockSize,
            int maxRowGroupRowCount,
            DataSize maxPageSize,
            DataSize maxDictionaryPageSize,
            int maxPageValueCount,
            boolean pageIndexEnabled,
            int batchSize,
            DataSize maxBloomFilterSize,
            double bloomFilterFpp,
            Set<String> bloomFilterColumns,
            Set<String> dictionaryDisabledColumns,
            boolean useDeltaLengthByteArrayEncoding,
            Optional<FileEncryptionProperties> fileEncryptionProperties)
    {
        this.maxRowGroupSize = Ints.saturatedCast(maxBlockSize.toBytes());
        this.maxRowGroupRowCount = maxRowGroupRowCount;
        this.maxPageSize = Ints.saturatedCast(maxPageSize.toBytes());
        this.maxDictionaryPageSize = Ints.saturatedCast(maxDictionaryPageSize.toBytes());
        this.maxPageValueCount = maxPageValueCount;
        this.pageIndexEnabled = pageIndexEnabled;
        this.batchSize = batchSize;
        this.maxBloomFilterSize = Ints.saturatedCast(maxBloomFilterSize.toBytes());
        this.bloomFilterFpp = bloomFilterFpp;
        this.bloomFilterColumns = ImmutableSet.copyOf(bloomFilterColumns);
        this.dictionaryDisabledColumns = ImmutableSet.copyOf(dictionaryDisabledColumns);
        this.useDeltaLengthByteArrayEncoding = useDeltaLengthByteArrayEncoding;
        this.fileEncryptionProperties = requireNonNull(fileEncryptionProperties, "fileEncryptionProperties is null");
        checkArgument(this.maxRowGroupRowCount >= 1, "maxRowGroupRowCount must be at least 1");
        checkArgument(this.maxDictionaryPageSize >= 1, "maxDictionaryPageSize must be at least 1");
        checkArgument(this.bloomFilterFpp > 0.0 && this.bloomFilterFpp < 1.0, "bloomFilterFpp should be > 0.0 & < 1.0");
    }

    public int getMaxRowGroupSize()
    {
        return maxRowGroupSize;
    }

    public int getMaxRowGroupRowCount()
    {
        return maxRowGroupRowCount;
    }

    public int getMaxPageSize()
    {
        return maxPageSize;
    }

    public int getMaxDictionaryPageSize()
    {
        return maxDictionaryPageSize;
    }

    public int getMaxPageValueCount()
    {
        return maxPageValueCount;
    }

    public boolean isPageIndexEnabled()
    {
        return pageIndexEnabled;
    }

    public int getBatchSize()
    {
        return batchSize;
    }

    public int getMaxBloomFilterSize()
    {
        return maxBloomFilterSize;
    }

    public Set<String> getBloomFilterColumns()
    {
        return bloomFilterColumns;
    }

    public Set<String> getDictionaryDisabledColumns()
    {
        return dictionaryDisabledColumns;
    }

    public double getBLoomFilterFpp()
    {
        return bloomFilterFpp;
    }

    public boolean isUseDeltaLengthByteArrayEncoding()
    {
        return useDeltaLengthByteArrayEncoding;
    }

    public Optional<FileEncryptionProperties> getFileEncryptionProperties()
    {
        return fileEncryptionProperties;
    }

    public static class Builder
    {
        private DataSize maxBlockSize = DEFAULT_MAX_ROW_GROUP_SIZE;
        private int maxRowGroupRowCount = DEFAULT_MAX_ROW_GROUP_ROW_COUNT;
        private DataSize maxPageSize = DEFAULT_MAX_PAGE_SIZE;
        private DataSize maxDictionaryPageSize = DEFAULT_MAX_DICTIONARY_PAGE_SIZE;
        private int maxPageValueCount = DEFAULT_MAX_PAGE_VALUE_COUNT;
        private boolean pageIndexEnabled = true;
        private int batchSize = DEFAULT_BATCH_SIZE;
        private DataSize maxBloomFilterSize = DEFAULT_MAX_BLOOM_FILTER_SIZE;
        private Set<String> bloomFilterColumns = ImmutableSet.of();
        private Set<String> dictionaryDisabledColumns = ImmutableSet.of();
        private double bloomFilterFpp = DEFAULT_BLOOM_FILTER_FPP;
        private boolean useDeltaLengthByteArrayEncoding = DEFAULT_USE_DELTA_LENGTH_BYTE_ARRAY_ENCODING;
        private Optional<FileEncryptionProperties> fileEncryptionProperties = Optional.empty();

        public Builder setMaxBlockSize(DataSize maxBlockSize)
        {
            this.maxBlockSize = maxBlockSize;
            return this;
        }

        public Builder setMaxRowGroupRowCount(int maxRowGroupRowCount)
        {
            this.maxRowGroupRowCount = maxRowGroupRowCount;
            return this;
        }

        public Builder setMaxPageSize(DataSize maxPageSize)
        {
            this.maxPageSize = maxPageSize;
            return this;
        }

        public Builder setMaxDictionaryPageSize(DataSize maxDictionaryPageSize)
        {
            this.maxDictionaryPageSize = maxDictionaryPageSize;
            return this;
        }

        public Builder setMaxPageValueCount(int maxPageValueCount)
        {
            this.maxPageValueCount = maxPageValueCount;
            return this;
        }

        public Builder setPageIndexEnabled(boolean pageIndexEnabled)
        {
            this.pageIndexEnabled = pageIndexEnabled;
            return this;
        }

        public Builder setBatchSize(int batchSize)
        {
            this.batchSize = batchSize;
            return this;
        }

        public Builder setBloomFilterColumns(Set<String> columns)
        {
            this.bloomFilterColumns = columns;
            return this;
        }

        public Builder setDictionaryDisabledColumns(Set<String> columns)
        {
            this.dictionaryDisabledColumns = columns;
            return this;
        }

        public Builder setUseDeltaLengthByteArrayEncoding(boolean useDeltaLengthByteArrayEncoding)
        {
            this.useDeltaLengthByteArrayEncoding = useDeltaLengthByteArrayEncoding;
            return this;
        }

        public Builder setFileEncryptionProperties(FileEncryptionProperties fileEncryptionProperties)
        {
            this.fileEncryptionProperties = Optional.of(fileEncryptionProperties);
            return this;
        }

        public ParquetWriterOptions build()
        {
            return new ParquetWriterOptions(
                    maxBlockSize,
                    maxRowGroupRowCount,
                    maxPageSize,
                    maxDictionaryPageSize,
                    maxPageValueCount,
                    pageIndexEnabled,
                    batchSize,
                    maxBloomFilterSize,
                    bloomFilterFpp,
                    bloomFilterColumns,
                    dictionaryDisabledColumns,
                    useDeltaLengthByteArrayEncoding,
                    fileEncryptionProperties);
        }
    }
}
