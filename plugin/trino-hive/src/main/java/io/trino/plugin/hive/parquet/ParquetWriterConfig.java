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
package io.trino.plugin.hive.parquet;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.DefunctConfig;
import io.airlift.configuration.LegacyConfig;
import io.airlift.units.DataSize;
import io.airlift.units.MaxDataSize;
import io.airlift.units.MinDataSize;
import io.trino.parquet.writer.ParquetWriterOptions;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.apache.parquet.column.ParquetProperties;

import static io.airlift.units.DataSize.Unit.MEGABYTE;

@DefunctConfig({
        "hive.parquet.optimized-writer.enabled",
        "parquet.experimental-optimized-writer.enabled",
        "parquet.optimized-writer.enabled",
        "parquet.optimized-writer.validation-percentage",
        "hive.parquet.writer.block-size",
        "hive.parquet.writer.page-size",
})
public class ParquetWriterConfig
{
    public static final String PARQUET_WRITER_MAX_ROW_GROUP_SIZE = "2GB";
    public static final String PARQUET_WRITER_MIN_PAGE_SIZE = "8kB";
    public static final String PARQUET_WRITER_MAX_PAGE_SIZE = "8MB";
    public static final String PARQUET_WRITER_MIN_DICTIONARY_PAGE_SIZE = "8kB";
    public static final String PARQUET_WRITER_MAX_DICTIONARY_PAGE_SIZE = "100MB";
    public static final int PARQUET_WRITER_MIN_PAGE_VALUE_COUNT = 1000;
    public static final int PARQUET_WRITER_MAX_PAGE_VALUE_COUNT = 200_000;
    public static final int PARQUET_WRITER_MIN_ROW_GROUP_ROW_COUNT = PARQUET_WRITER_MIN_PAGE_VALUE_COUNT;

    private DataSize rowGroupSize = DataSize.of(128, MEGABYTE);
    private int rowGroupMaxRowCount = ParquetWriterOptions.DEFAULT_MAX_ROW_GROUP_ROW_COUNT;
    private DataSize pageSize = DataSize.ofBytes(ParquetProperties.DEFAULT_PAGE_SIZE);
    private DataSize dictionaryPageSize = ParquetWriterOptions.DEFAULT_MAX_DICTIONARY_PAGE_SIZE;
    private int pageValueCount = ParquetWriterOptions.DEFAULT_MAX_PAGE_VALUE_COUNT;
    private boolean pageIndexEnabled = true;
    private int batchSize = ParquetWriterOptions.DEFAULT_BATCH_SIZE;
    private double validationPercentage = 5;
    private boolean deltaLengthByteArrayEncodingEnabled = true;

    @MaxDataSize(PARQUET_WRITER_MAX_ROW_GROUP_SIZE)
    public DataSize getRowGroupSize()
    {
        return rowGroupSize;
    }

    @Config("parquet.writer.row-group-size")
    @LegacyConfig("parquet.writer.block-size")
    public ParquetWriterConfig setRowGroupSize(DataSize rowGroupSize)
    {
        this.rowGroupSize = rowGroupSize;
        return this;
    }

    @Min(PARQUET_WRITER_MIN_ROW_GROUP_ROW_COUNT)
    public int getRowGroupMaxRowCount()
    {
        return rowGroupMaxRowCount;
    }

    @Config("parquet.writer.row-group-max-row-count")
    @ConfigDescription("Maximum row count of row groups created by the Parquet writer")
    public ParquetWriterConfig setRowGroupMaxRowCount(int rowGroupMaxRowCount)
    {
        this.rowGroupMaxRowCount = rowGroupMaxRowCount;
        return this;
    }

    @MinDataSize(PARQUET_WRITER_MIN_PAGE_SIZE)
    @MaxDataSize(PARQUET_WRITER_MAX_PAGE_SIZE)
    public DataSize getPageSize()
    {
        return pageSize;
    }

    @Config("parquet.writer.page-size")
    public ParquetWriterConfig setPageSize(DataSize pageSize)
    {
        this.pageSize = pageSize;
        return this;
    }

    @MinDataSize(PARQUET_WRITER_MIN_DICTIONARY_PAGE_SIZE)
    @MaxDataSize(PARQUET_WRITER_MAX_DICTIONARY_PAGE_SIZE)
    public DataSize getDictionaryPageSize()
    {
        return dictionaryPageSize;
    }

    @Config("parquet.writer.dictionary-page-size")
    @ConfigDescription("Maximum dictionary page size created by the Parquet writer")
    public ParquetWriterConfig setDictionaryPageSize(DataSize dictionaryPageSize)
    {
        this.dictionaryPageSize = dictionaryPageSize;
        return this;
    }

    @Min(PARQUET_WRITER_MIN_PAGE_VALUE_COUNT)
    @Max(PARQUET_WRITER_MAX_PAGE_VALUE_COUNT)
    public int getPageValueCount()
    {
        return pageValueCount;
    }

    @Config("parquet.writer.page-value-count")
    public ParquetWriterConfig setPageValueCount(int pageValueCount)
    {
        this.pageValueCount = pageValueCount;
        return this;
    }

    public boolean isPageIndexEnabled()
    {
        return pageIndexEnabled;
    }

    @Config("parquet.writer.page-index-enabled")
    @ConfigDescription("Write Parquet column and offset indexes for data pages")
    public ParquetWriterConfig setPageIndexEnabled(boolean pageIndexEnabled)
    {
        this.pageIndexEnabled = pageIndexEnabled;
        return this;
    }

    @Config("parquet.writer.batch-size")
    @ConfigDescription("Maximum number of rows passed to the writer in each batch")
    public ParquetWriterConfig setBatchSize(int batchSize)
    {
        this.batchSize = batchSize;
        return this;
    }

    public int getBatchSize()
    {
        return batchSize;
    }

    @DecimalMin("0.0")
    @DecimalMax("100.0")
    public double getValidationPercentage()
    {
        return validationPercentage;
    }

    @Config("parquet.writer.validation-percentage")
    @ConfigDescription("Percentage of parquet files to validate after write by re-reading the whole file")
    public ParquetWriterConfig setValidationPercentage(double validationPercentage)
    {
        this.validationPercentage = validationPercentage;
        return this;
    }

    public boolean isDeltaLengthByteArrayEncodingEnabled()
    {
        return deltaLengthByteArrayEncodingEnabled;
    }

    @Config("parquet.writer.delta-length-byte-array-encoding-enabled")
    @ConfigDescription("Use DELTA_LENGTH_BYTE_ARRAY encoding instead of PLAIN as the non-dictionary fallback for BYTE_ARRAY columns")
    public ParquetWriterConfig setDeltaLengthByteArrayEncodingEnabled(boolean deltaLengthByteArrayEncodingEnabled)
    {
        this.deltaLengthByteArrayEncodingEnabled = deltaLengthByteArrayEncodingEnabled;
        return this;
    }
}
