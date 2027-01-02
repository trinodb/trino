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

import com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Types.NestedField;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static com.google.common.collect.Maps.filterKeys;
import static io.trino.plugin.iceberg.IcebergMetadataAggregation.recordCount;
import static io.trino.plugin.iceberg.IcebergTestUtils.manifestFile;
import static org.apache.iceberg.ManifestFile.ADDED_FILES_COUNT;
import static org.apache.iceberg.ManifestFile.ADDED_ROWS_COUNT;
import static org.apache.iceberg.ManifestFile.EXISTING_FILES_COUNT;
import static org.apache.iceberg.ManifestFile.EXISTING_ROWS_COUNT;
import static org.assertj.core.api.Assertions.assertThat;

final class TestIcebergMetadataAggregation
{
    @Test
    void testRecordCountFallsBackToPlanningFiles()
    {
        Map<NestedField, Object> counts = ImmutableMap.of(ADDED_FILES_COUNT, 1, ADDED_ROWS_COUNT, 10L, EXISTING_FILES_COUNT, 2, EXISTING_ROWS_COUNT, 20L);
        assertThat(recordCount(List.of(manifestFile("first", counts), manifestFile("second", counts)))).hasValue(60);

        for (NestedField missing : counts.keySet()) {
            assertThat(recordCount(List.of(manifestFile("first", counts), manifestFile("second", filterKeys(counts, field -> !field.equals(missing))))))
                    .describedAs("missing %s", missing.name())
                    .isEmpty();
        }

        // Rows without files are inconsistent
        Map<NestedField, Object> rowsWithoutFiles = ImmutableMap.of(ADDED_FILES_COUNT, 0, ADDED_ROWS_COUNT, 10L, EXISTING_FILES_COUNT, 0, EXISTING_ROWS_COUNT, 0L);
        assertThat(recordCount(List.of(manifestFile("first", counts), manifestFile("second", rowsWithoutFiles)))).isEmpty();
    }
}
