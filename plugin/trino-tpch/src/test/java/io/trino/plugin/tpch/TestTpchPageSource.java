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
package io.trino.plugin.tpch;

import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.tpch.TpchTable;
import org.junit.jupiter.api.Test;

import static io.trino.plugin.tpch.TpchRecordSet.createTpchRecordSet;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;

class TestTpchPageSource
{
    @Test
    void testSizeAfterSelectPositions()
    {
        try (TpchPageSource pageSource = new TpchPageSource(100, createTpchRecordSet(TpchTable.NATION, 1.0))) {
            SourcePage page = pageSource.getNextSourcePage();
            page.getBlock(0);
            page.selectPositions(new int[] {1, 3}, 0, 2);
            assertThat(page.getSizeInBytes()).isEqualTo(page.getBlock(0).getSizeInBytes());
        }
    }

    @Test
    void testSelectRegion()
    {
        try (TpchPageSource pageSource = new TpchPageSource(100, createTpchRecordSet(TpchTable.NATION, 1.0))) {
            SourcePage page = pageSource.getNextSourcePage();
            page.selectRegion(2, 3);
            assertThat(page.getPositionCount()).isEqualTo(3);
            Block nationKeys = page.getBlock(0);
            assertThat(nationKeys.getPositionCount()).isEqualTo(3);
            for (int position = 0; position < 3; position++) {
                assertThat(BIGINT.getLong(nationKeys, position)).isEqualTo(position + 2);
            }
        }
    }
}
