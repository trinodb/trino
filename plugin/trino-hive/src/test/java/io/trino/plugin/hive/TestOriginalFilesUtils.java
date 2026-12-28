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
package io.trino.plugin.hive;

import io.trino.filesystem.Location;
import io.trino.orc.OrcReaderOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.AcidInfo.OriginalFileInfo;
import io.trino.plugin.hive.orc.OriginalFilesUtils;
import io.trino.plugin.hive.orc.OriginalFilesUtils.SyntheticRowIdPrefix;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static com.google.common.io.Resources.getResource;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.plugin.hive.orc.OriginalFilesUtils.getSyntheticRowIdPrefix;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

public class TestOriginalFilesUtils
{
    private final Location tablePath;

    public TestOriginalFilesUtils()
    {
        tablePath = Location.of(getResource("dummy_id_data_orc").toString());
    }

    @Test
    public void testGetPrecedingRowCountSingleFile()
    {
        List<OriginalFileInfo> originalFileInfoList = new ArrayList<>();
        originalFileInfoList.add(new OriginalFileInfo("000001_0", 730));

        long rowCountResult = OriginalFilesUtils.getPrecedingRowCount(
                originalFileInfoList,
                tablePath.appendPath("000001_0"),
                HDFS_FILE_SYSTEM_FACTORY,
                SESSION.getIdentity(),
                new OrcReaderOptions(),
                new FileFormatDataSourceStats());
        assertThat(rowCountResult)
                .describedAs("Original file should have 0 as the starting row count")
                .isEqualTo(0);
    }

    @Test
    public void testGetPrecedingRowCount()
    {
        List<OriginalFileInfo> originalFileInfos = new ArrayList<>();

        originalFileInfos.add(new OriginalFileInfo("000002_0", 741));
        originalFileInfos.add(new OriginalFileInfo("000002_0_copy_1", 768));
        originalFileInfos.add(new OriginalFileInfo("000002_0_copy_2", 743));

        long rowCountResult = OriginalFilesUtils.getPrecedingRowCount(
                originalFileInfos,
                tablePath.appendPath("000002_0_copy_2"),
                HDFS_FILE_SYSTEM_FACTORY,
                SESSION.getIdentity(),
                new OrcReaderOptions(),
                new FileFormatDataSourceStats());
        // Bucket-2 has original files: 000002_0, 000002_0_copy_1. Each file original file has 4 rows.
        // So, starting row ID of 000002_0_copy_2 = row count of original files in Bucket-2 before it in lexicographic order.
        assertThat(rowCountResult)
                .describedAs("Original file 000002_0_copy_2 should have 8 as the starting row count")
                .isEqualTo(8);
    }

    @Test
    public void testGetSyntheticRowIdPrefix()
    {
        Location partition = Location.of("memory:///table/part=1");
        AcidInfo.Builder builder = AcidInfo.builder(partition);
        List<OriginalFileInfo> files = List.of(new OriginalFileInfo("000002_0", 10));

        assertThat(getSyntheticRowIdPrefix(builder.buildWithOriginalFiles(2, files), partition.appendPath("000002_0")))
                .isEqualTo(new SyntheticRowIdPrefix(0, 2, 0));
        assertThat(getSyntheticRowIdPrefix(builder.buildWithOriginalFiles(2, files), partition.appendPath("base_0000005/000002_0")))
                .isEqualTo(new SyntheticRowIdPrefix(5, 2, 0));
        assertThat(getSyntheticRowIdPrefix(builder.buildWithOriginalFiles(2, files), partition.appendPath("base_0000005_v0000123/000002_0")))
                .isEqualTo(new SyntheticRowIdPrefix(5, 2, 0));
        assertThat(getSyntheticRowIdPrefix(builder.buildWithOriginalFiles(2, files), partition.appendPath("delta_0000007_0000007_0003/000002_0")))
                .isEqualTo(new SyntheticRowIdPrefix(7, 2, 3));
        assertThat(getSyntheticRowIdPrefix(builder.buildWithOriginalFiles(2, files), partition.appendPath("delta_0000007_0000007/000002_0")))
                .isEqualTo(new SyntheticRowIdPrefix(7, 2, 0));

        Location deltaNamed = Location.of("memory:///delta_sales");
        assertThat(getSyntheticRowIdPrefix(AcidInfo.builder(deltaNamed).buildWithOriginalFiles(2, files), deltaNamed.appendPath("000002_0")))
                .isEqualTo(new SyntheticRowIdPrefix(0, 2, 0));
    }

    @Test
    void testSyntheticRowIdPrefixOutOfRange()
    {
        assertThat(new SyntheticRowIdPrefix(1, 0xFFF, 0xFFF)).isNotNull();
        assertTrinoExceptionThrownBy(() -> new SyntheticRowIdPrefix(1, -1, 0))
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessage("Unsupported ACID bucket -1 or statement ID 0");
        assertTrinoExceptionThrownBy(() -> new SyntheticRowIdPrefix(1, 0, -1))
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessage("Unsupported ACID bucket 0 or statement ID -1");
        assertTrinoExceptionThrownBy(() -> new SyntheticRowIdPrefix(1, 0x1000, 0))
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessage("Unsupported ACID bucket 4096 or statement ID 0");
        assertTrinoExceptionThrownBy(() -> new SyntheticRowIdPrefix(1, 0, 0x1000))
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessage("Unsupported ACID bucket 0 or statement ID 4096");
    }
}
