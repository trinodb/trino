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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.graph.Traverser;
import com.google.inject.Inject;
import io.trino.spi.NodeVersion;
import io.trino.spi.connector.ConnectorSession;
import org.apache.iceberg.GenericBlobMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.BlobMetadata;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinCompressionCodec;
import org.apache.iceberg.puffin.PuffinReader;
import org.apache.iceberg.puffin.PuffinWriter;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Streams.stream;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.plugin.iceberg.TableStatisticsReader.NDV_PROPERTY;
import static io.trino.plugin.iceberg.TableStatisticsReader.getLatestStatisticsFile;
import static io.trino.plugin.iceberg.TableStatisticsWriter.StatsUpdateMode.INCREMENTAL_UPDATE;
import static io.trino.plugin.iceberg.TableStatisticsWriter.StatsUpdateMode.REPLACE;
import static java.lang.String.format;
import static java.util.Map.Entry.comparingByKey;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;
import static org.apache.iceberg.SnapshotSummary.TOTAL_RECORDS_PROP;
import static org.apache.iceberg.puffin.PuffinCompressionCodec.ZSTD;

public class TableStatisticsWriter
{
    public enum StatsUpdateMode
    {
        // E.g. in ANALYZE case
        REPLACE,

        // E.g. in INSERT case
        INCREMENTAL_UPDATE,
    }

    private final String trinoVersion;

    @Inject
    public TableStatisticsWriter(NodeVersion nodeVersion)
    {
        this.trinoVersion = nodeVersion.toString();
    }

    public StatisticsFile writeStatisticsFile(
            ConnectorSession session,
            Table table,
            long snapshotId,
            StatsUpdateMode updateMode,
            CollectedStatistics collectedStatistics)
    {
        TableOperations operations = ((HasTableOperations) table).operations();
        FileIO fileIO = operations.io();
        Optional<StatisticsFile> latestStatisticsFile = getLatestStatisticsFile(table, snapshotId);
        // Taken before the merge, because an incremental merge with nothing to merge returns empty statistics
        Optional<NdvSketchAlgorithm> algorithm = collectedStatistics.ndvSketchAlgorithm();
        collectedStatistics = mergeStatisticsIfNecessary(
                table,
                snapshotId,
                fileIO,
                updateMode,
                collectedStatistics,
                algorithm,
                latestStatisticsFile);

        return writeStatisticsFile(session, table, fileIO, snapshotId, collectedStatistics.ndvSketches(), algorithm, latestStatisticsFile);
    }

    public Optional<StatisticsFile> rewriteStatisticsFile(ConnectorSession session, Table table, long snapshotId)
    {
        Optional<StatisticsFile> latestStatisticsFile = getLatestStatisticsFile(table, snapshotId);
        if (latestStatisticsFile.isEmpty() || latestStatisticsFile.get().blobMetadata().isEmpty()) {
            return Optional.empty();
        }
        TableOperations operations = ((HasTableOperations) table).operations();
        FileIO fileIO = operations.io();
        // This will rewrite old statistics file as ndvSketches map is empty
        return Optional.of(writeStatisticsFile(session, table, fileIO, snapshotId, Map.of(), Optional.empty(), latestStatisticsFile));
    }

    private StatisticsFile writeStatisticsFile(
            ConnectorSession session,
            Table table,
            FileIO fileIO,
            long snapshotId,
            Map<Integer, NdvSketch> ndvSketches,
            Optional<NdvSketchAlgorithm> algorithm,
            Optional<StatisticsFile> latestStatisticsFile)
    {
        Snapshot snapshot = table.snapshot(snapshotId);
        long snapshotSequenceNumber = snapshot.sequenceNumber();
        TableOperations operations = ((HasTableOperations) table).operations();
        Schema schema = table.schemas().get(snapshot.schemaId());
        Set<Integer> validFieldIds = stream(Traverser
                .forTree((Types.NestedField nestedField) -> {
                    Type type = nestedField.type();
                    if (type instanceof Type.NestedType nestedType) {
                        return nestedType.fields();
                    }
                    if (type instanceof Types.VariantType) {
                        return ImmutableList.of();
                    }
                    if (type instanceof Type.PrimitiveType) {
                        return ImmutableList.of();
                    }
                    throw new IllegalArgumentException("Unrecognized type for field %s: %s".formatted(nestedField, type));
                })
                .depthFirstPreOrder(schema.columns()))
                .map(Types.NestedField::fieldId)
                .collect(toImmutableSet());

        String path = operations.metadataFileLocation(format("%s-%s.stats", session.getQueryId(), randomUUID()));
        OutputFile outputFile = fileIO.newOutputFile(path);
        try {
            try (PuffinWriter writer = Puffin.write(outputFile)
                    .createdBy("Trino version " + trinoVersion)
                    .build()) {
                latestStatisticsFile
                        .ifPresent(previousStatisticsFile -> copyRetainedStatistics(fileIO, previousStatisticsFile, validFieldIds, ndvSketches.keySet(), algorithm, writer));

                ndvSketches.entrySet().stream()
                        .sorted(comparingByKey())
                        .forEachOrdered(entry -> {
                            Integer fieldId = entry.getKey();
                            NdvSketch sketch = entry.getValue();
                            writer.add(new Blob(
                                    sketch.algorithm().blobType(),
                                    ImmutableList.of(fieldId),
                                    snapshotId,
                                    snapshotSequenceNumber,
                                    sketch.serialize(),
                                    ZSTD,
                                    ImmutableMap.of(NDV_PROPERTY, Long.toString(sketch.estimate()))));
                        });

                writer.finish();
                return new GenericStatisticsFile(
                        snapshotId,
                        path,
                        writer.fileSize(),
                        writer.footerSize(),
                        writer.writtenBlobsMetadata().stream()
                                .map(GenericBlobMetadata::from)
                                .collect(toImmutableList()));
            }
            catch (IOException exception) {
                throw new UncheckedIOException(exception);
            }
        }
        catch (Throwable throwable) {
            closeAllSuppress(throwable, () -> fileIO.deleteFile(path));
            throw throwable;
        }
    }

    private CollectedStatistics mergeStatisticsIfNecessary(
            Table table,
            long snapshotId,
            FileIO fileIO,
            StatsUpdateMode updateMode,
            CollectedStatistics collectedStatistics,
            Optional<NdvSketchAlgorithm> algorithm,
            Optional<StatisticsFile> latestStatisticsFile)
    {
        if (updateMode == INCREMENTAL_UPDATE) {
            Snapshot snapshot = table.snapshot(snapshotId);
            checkState(snapshot != null, "No snapshot information for snapshotId %s in table %s", snapshotId, table);
            if (snapshot.parentId() == null || !maySnapshotHaveData(table.snapshot(snapshot.parentId()), fileIO)) {
                // No previous snapshot, or previous snapshot empty
                updateMode = REPLACE;
            }
        }

        return switch (updateMode) {
            case REPLACE -> collectedStatistics;
            case INCREMENTAL_UPDATE -> {
                ImmutableMap.Builder<Integer, NdvSketch> ndvSketches = ImmutableMap.builder();
                if (latestStatisticsFile.isPresent() && algorithm.isPresent()) {
                    String blobType = algorithm.get().blobType();
                    Map<Integer, NdvSketch> collectedNdvSketches = collectedStatistics.ndvSketches();
                    Set<Integer> columnsWithRecentlyComputedStats = collectedNdvSketches.keySet();
                    StatisticsFile statisticsFile = latestStatisticsFile.get();
                    boolean hasUsefulData = statisticsFile.blobMetadata().stream()
                            .filter(blobMetadata -> blobMetadata.type().equals(blobType))
                            .filter(blobMetadata -> blobMetadata.fields().size() == 1)
                            .anyMatch(blobMetadata -> columnsWithRecentlyComputedStats.contains(getOnlyElement(blobMetadata.fields())));

                    if (hasUsefulData) {
                        try (PuffinReader reader = Puffin.read(fileIO.newInputFile(statisticsFile.path()))
                                .withFileSize(statisticsFile.fileSizeInBytes())
                                .withFooterSize(statisticsFile.fileFooterSizeInBytes())
                                .build()) {
                            List<BlobMetadata> toRead = reader.fileMetadata().blobs().stream()
                                    .filter(blobMetadata -> blobMetadata.type().equals(blobType))
                                    .filter(blobMetadata -> blobMetadata.inputFields().size() == 1)
                                    .filter(blobMetadata -> columnsWithRecentlyComputedStats.contains(getOnlyElement(blobMetadata.inputFields())))
                                    .collect(toImmutableList());
                            for (Pair<BlobMetadata, ByteBuffer> read : reader.readAll(toRead)) {
                                Integer fieldId = getOnlyElement(read.first().inputFields());
                                NdvSketch previousSketch = NdvSketch.deserialize(algorithm.get(), read.second());
                                NdvSketch newSketch = requireNonNull(collectedNdvSketches.get(fieldId), "ndvSketches.get(fieldId) is null");
                                ndvSketches.put(fieldId, previousSketch.mergeWith(newSketch));
                            }
                        }
                        catch (IOException exception) {
                            throw new UncheckedIOException(exception);
                        }
                    }
                }
                yield new CollectedStatistics(ndvSketches.buildOrThrow());
            }
        };
    }

    private static void copyRetainedStatistics(
            FileIO fileIO,
            StatisticsFile previousStatisticsFile,
            Set<Integer> validFieldIds,
            Set<Integer> columnsWithNewNdvSketches,
            Optional<NdvSketchAlgorithm> algorithm,
            PuffinWriter writer)
    {
        boolean anythingRetained = previousStatisticsFile.blobMetadata().stream()
                .anyMatch(blobMetadata -> isBlobRetained(blobMetadata.type(), blobMetadata.fields(), validFieldIds, columnsWithNewNdvSketches, algorithm));

        if (anythingRetained) {
            try (PuffinReader reader = Puffin.read(fileIO.newInputFile(previousStatisticsFile.path()))
                    .withFileSize(previousStatisticsFile.fileSizeInBytes())
                    .withFooterSize(previousStatisticsFile.fileFooterSizeInBytes())
                    .build()) {
                List<BlobMetadata> retained = reader.fileMetadata().blobs().stream()
                        .filter(blobMetadata -> isBlobRetained(blobMetadata.type(), blobMetadata.inputFields(), validFieldIds, columnsWithNewNdvSketches, algorithm))
                        .collect(toImmutableList());
                for (Pair<BlobMetadata, ByteBuffer> read : reader.readAll(retained)) {
                    String compressionCodec = read.first().compressionCodec();
                    writer.add(new Blob(
                            read.first().type(),
                            read.first().inputFields(),
                            read.first().snapshotId(),
                            read.first().sequenceNumber(),
                            read.second(),
                            // TODO (https://github.com/trinodb/trino/issues/15440) Allow PuffinReader to read without decompression
                            compressionCodec == null
                                    ? null
                                    : tryGetCompressionCodec(compressionCodec).orElse(ZSTD),
                            read.first().properties()));
                }
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    static boolean maySnapshotHaveData(Snapshot snapshot, FileIO fileIo)
    {
        requireNonNull(snapshot, "snapshot is null");
        Map<String, String> summary = snapshot.summary();
        if (summary != null) {
            String totalRecords = summary.get(TOTAL_RECORDS_PROP);
            if (totalRecords != null) {
                return Long.parseLong(totalRecords) != 0;
            }
        }

        for (ManifestFile dataManifest : snapshot.dataManifests(fileIo)) {
            if (dataManifest.hasExistingFiles() || dataManifest.hasAddedFiles()) {
                return true;
            }
        }
        return false;
    }

    @VisibleForTesting
    static Optional<PuffinCompressionCodec> tryGetCompressionCodec(String name)
    {
        requireNonNull(name, "name is null");
        try {
            return Optional.of(PuffinCompressionCodec.forName(name));
        }
        catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }

    private static boolean isBlobRetained(
            String blobType,
            List<Integer> fields,
            Set<Integer> validFieldIds,
            Set<Integer> columnsWithNewNdvSketches,
            Optional<NdvSketchAlgorithm> algorithm)
    {
        Optional<NdvSketchAlgorithm> blobAlgorithm = NdvSketchAlgorithm.fromBlobType(blobType);
        if (blobAlgorithm.isEmpty()) {
            return true;
        }
        // Older versions copy unknown blobs forward, so a file may hold sketches of both algorithms
        // When collecting sketches, drop all NDV blobs of the other algorithm, including columns not collected now
        if (algorithm.isPresent() && !blobAlgorithm.equals(algorithm)) {
            return false;
        }
        if (fields.size() != 1) {
            return true;
        }
        Integer fieldId = getOnlyElement(fields);
        return validFieldIds.contains(fieldId) &&
                !columnsWithNewNdvSketches.contains(fieldId);
    }
}
