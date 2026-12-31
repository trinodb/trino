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
package io.trino.plugin.hive.orc;

import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInputFile;
import io.trino.orc.OrcDataSource;
import io.trino.orc.OrcDataSourceId;
import io.trino.orc.OrcReader;
import io.trino.orc.OrcReaderOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.AcidInfo;
import io.trino.plugin.hive.AcidInfo.OriginalFileInfo;
import io.trino.plugin.hive.util.AcidTables.ParsedDelta;
import io.trino.spi.TrinoException;
import io.trino.spi.security.ConnectorIdentity;

import java.util.Collection;
import java.util.List;

import static io.trino.orc.OrcReader.createOrcReader;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_CANNOT_OPEN_SPLIT;
import static io.trino.plugin.hive.util.AcidTables.parseBase;
import static io.trino.plugin.hive.util.AcidTables.parseDelta;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.lang.Math.max;

public final class OriginalFilesUtils
{
    private OriginalFilesUtils() {}

    /// Returns the write ID, bucket and statement ID shared by the synthetic row IDs of the given original file.
    /// Files in base or delta directories, e.g. added by Hive `LOAD DATA`, use the write ID and statement ID of the directory.
    /// See `OrcRawRecordMerger.TransactionMetaData#findWriteIDForSynthetcRowIDs` in Hive.
    public static SyntheticRowIdPrefix getSyntheticRowIdPrefix(AcidInfo acidInfo, Location path)
    {
        Location directory = path.parentDirectory();
        if (!directory.equals(Location.of(acidInfo.partitionLocation()))) {
            String name = directory.fileName();
            if (name.startsWith("base_")) {
                return new SyntheticRowIdPrefix(parseBase(name).writeId(), acidInfo.bucketId(), 0);
            }
            if (name.startsWith("delta_")) {
                ParsedDelta delta = parseDelta(directory.toString(), "delta_", List.of());
                return new SyntheticRowIdPrefix(delta.min(), acidInfo.bucketId(), max(delta.statementId(), 0));
            }
        }
        // Hive uses the bucket in the original file name even if the table is not bucketed, and statement ID 0
        return new SyntheticRowIdPrefix(0, acidInfo.bucketId(), 0);
    }

    public record SyntheticRowIdPrefix(long writeId, int bucket, int statementId)
    {
        public SyntheticRowIdPrefix
        {
            // Bucket codec V1 has 12 bits for each
            if (bucket < 0 || bucket > 0xFFF || statementId < 0 || statementId > 0xFFF) {
                throw new TrinoException(NOT_SUPPORTED, "Unsupported ACID bucket %s or statement ID %s".formatted(bucket, statementId));
            }
        }
    }

    /**
     * Returns total number of rows present before the given original file in the same bucket.
     * example: if bucket-1 has original files
     * 000000_0 -> X0 rows
     * 000000_0_copy1 -> X1 rows
     * 000000_0_copy2 -> X2 rows
     * <p>
     * for 000000_0_copy2, it returns (X0+X1)
     */
    public static long getPrecedingRowCount(
            Collection<OriginalFileInfo> originalFileInfos,
            Location splitPath,
            TrinoFileSystemFactory fileSystemFactory,
            ConnectorIdentity identity,
            OrcReaderOptions options,
            FileFormatDataSourceStats stats)
    {
        long rowCount = 0;
        for (OriginalFileInfo originalFileInfo : originalFileInfos) {
            if (originalFileInfo.name().compareTo(splitPath.fileName()) < 0) {
                Location path = splitPath.sibling(originalFileInfo.name());
                TrinoInputFile inputFile = fileSystemFactory.create(identity)
                        .newInputFile(path, originalFileInfo.fileSize());
                rowCount += getRowsInFile(inputFile, options, stats);
            }
        }

        return rowCount;
    }

    /**
     * Returns number of rows present in the file, based on the ORC footer.
     */
    private static Long getRowsInFile(TrinoInputFile inputFile, OrcReaderOptions options, FileFormatDataSourceStats stats)
    {
        try {
            try (OrcDataSource orcDataSource = new HdfsOrcDataSource(
                    new OrcDataSourceId(inputFile.location().toString()),
                    inputFile.length(),
                    options,
                    inputFile,
                    stats)) {
                OrcReader reader = createOrcReader(orcDataSource, options)
                        .orElseThrow(() -> new TrinoException(HIVE_CANNOT_OPEN_SPLIT, "Could not read ORC footer from empty file: " + inputFile.location()));
                return reader.getFooter().getNumberOfRows();
            }
        }
        catch (TrinoException e) {
            throw e;
        }
        catch (Exception e) {
            throw new TrinoException(HIVE_CANNOT_OPEN_SPLIT, "Could not read ORC footer from file: " + inputFile.location(), e);
        }
    }
}
