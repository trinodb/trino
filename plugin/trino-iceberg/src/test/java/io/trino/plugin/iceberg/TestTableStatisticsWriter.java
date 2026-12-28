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
import com.google.common.collect.ImmutableMap;
import io.trino.plugin.iceberg.TestIcebergMaterializedViewSummary.FakeSnapshot;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.puffin.PuffinCompressionCodec;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;

import static org.apache.iceberg.SnapshotSummary.TOTAL_RECORDS_PROP;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTableStatisticsWriter
{
    @Test
    public void testTryGetCompressionCodec()
    {
        assertThat(TableStatisticsWriter.tryGetCompressionCodec("zstd"))
                .hasValue(PuffinCompressionCodec.ZSTD);
        // Puffin compression codec name is always in lower-case, so only lower-case is accepted
        assertThat(TableStatisticsWriter.tryGetCompressionCodec("ZSTD"))
                .isEmpty();
        assertThat(TableStatisticsWriter.tryGetCompressionCodec("my_codec"))
                .isEmpty();
    }

    @Test
    public void testMaySnapshotHaveDataWithNullSummary()
    {
        ManifestFile addedFilesManifest = manifestFile(true, false);
        ManifestFile existingFilesManifest = manifestFile(false, true);
        ManifestFile emptyManifest = manifestFile(false, false);

        assertThat(TableStatisticsWriter.maySnapshotHaveData(
                new FakeSnapshot(null, ImmutableList.of(addedFilesManifest)),
                null))
                .isTrue();
        assertThat(TableStatisticsWriter.maySnapshotHaveData(
                new FakeSnapshot(null, ImmutableList.of(existingFilesManifest)),
                null))
                .isTrue();
        assertThat(TableStatisticsWriter.maySnapshotHaveData(
                new FakeSnapshot(null, ImmutableList.of(emptyManifest)),
                null))
                .isFalse();
        assertThat(TableStatisticsWriter.maySnapshotHaveData(
                new FakeSnapshot(ImmutableMap.of(TOTAL_RECORDS_PROP, "0"), ImmutableList.of(addedFilesManifest)),
                null))
                .isFalse();
        assertThat(TableStatisticsWriter.maySnapshotHaveData(
                new FakeSnapshot(ImmutableMap.of(TOTAL_RECORDS_PROP, "5"), ImmutableList.of()),
                null))
                .isTrue();
    }

    private static ManifestFile manifestFile(boolean hasAddedFiles, boolean hasExistingFiles)
    {
        return (ManifestFile) Proxy.newProxyInstance(
                ManifestFile.class.getClassLoader(),
                new Class<?>[] {ManifestFile.class},
                (_, method, _) -> switch (method.getName()) {
                    case "hasAddedFiles" -> hasAddedFiles;
                    case "hasExistingFiles" -> hasExistingFiles;
                    default -> throw new UnsupportedOperationException("Unexpected method call: " + method.getName());
                });
    }
}
