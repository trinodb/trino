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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.hive.RollbackAction;
import io.trino.plugin.hive.parquet.ParquetFileWriter;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.type.Type;
import org.apache.iceberg.MetricsConfig;
import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.schema.MessageType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_FILESYSTEM_ERROR;
import static io.trino.plugin.iceberg.util.ParquetUtil.footerMetrics;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public final class IcebergParquetFileWriter
        implements IcebergFileWriter
{
    private final MetricsConfig metricsConfig;
    private final ParquetFileWriter parquetFileWriter;
    private final Location location;

    public IcebergParquetFileWriter(
            MetricsConfig metricsConfig,
            TrinoOutputFile outputFile,
            RollbackAction rollbackAction,
            List<Type> fileColumnTypes,
            List<String> fileColumnNames,
            MessageType messageType,
            Map<List<String>, Type> primitiveTypes,
            ParquetWriterOptions parquetWriterOptions,
            int[] fileInputColumnIndexes,
            CompressionCodec compressionCodec,
            String trinoVersion)
            throws IOException
    {
        this.parquetFileWriter = new ParquetFileWriter(
                outputFile,
                rollbackAction,
                fileColumnTypes,
                fileColumnNames,
                messageType,
                primitiveTypes,
                parquetWriterOptions,
                fileInputColumnIndexes,
                compressionCodec,
                trinoVersion,
                Optional.empty(),
                Optional.empty());
        this.location = outputFile.location();
        this.metricsConfig = requireNonNull(metricsConfig, "metricsConfig is null");
    }

    @Override
    public FileMetrics getFileMetrics()
    {
        ParquetMetadata parquetMetadata;
        try {
            parquetMetadata = new ParquetMetadata(parquetFileWriter.getFileMetadata(), new ParquetDataSourceId(location.toString()), Optional.empty(), Optional.empty());
            return new FileMetrics(footerMetrics(parquetMetadata, Stream.empty(), metricsConfig), Optional.of(getSplitOffsets(parquetMetadata)));
        }
        catch (IOException | UncheckedIOException e) {
            throw new TrinoException(ICEBERG_FILESYSTEM_ERROR, format("Error creating metadata for Parquet file %s", location), e);
        }
    }

    @Override
    public long getWrittenBytes()
    {
        return parquetFileWriter.getWrittenBytes();
    }

    @Override
    public long getMemoryUsage()
    {
        return parquetFileWriter.getMemoryUsage();
    }

    @Override
    public void appendRows(Page dataPage)
    {
        parquetFileWriter.appendRows(dataPage);
    }

    @Override
    public RollbackAction commit()
    {
        return parquetFileWriter.commit();
    }

    @Override
    public void rollback()
    {
        parquetFileWriter.rollback();
    }

    @Override
    public long getValidationCpuNanos()
    {
        return parquetFileWriter.getValidationCpuNanos();
    }

    private static List<Long> getSplitOffsets(ParquetMetadata metadata)
            throws IOException
    {
        List<BlockMetadata> blocks = metadata.getBlocks();
        List<Long> splitOffsets = new ArrayList<>(blocks.size());
        for (BlockMetadata blockMetaData : blocks) {
            splitOffsets.add(blockMetaData.columns().getFirst().getStartingPos());
        }
        Collections.sort(splitOffsets);
        return ImmutableList.copyOf(splitOffsets);
    }
}
