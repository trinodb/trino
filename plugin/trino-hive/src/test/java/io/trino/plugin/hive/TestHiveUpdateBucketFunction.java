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

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RowBlock;
import io.trino.spi.connector.BucketFunction;
import org.junit.jupiter.api.Test;

import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.plugin.hive.orc.OrcFileWriter.computeBucketValue;
import static org.assertj.core.api.Assertions.assertThat;

final class TestHiveUpdateBucketFunction
{
    @Test
    void testStatementsOfBucketReachSameWriter()
    {
        int bucketCount = 4;
        BucketFunction bucketFunction = new HiveUpdateBucketFunction(bucketCount);
        for (int bucket = 0; bucket < bucketCount; bucket++) {
            for (int statementId = 0; statementId < 3; statementId++) {
                Block rowId = RowBlock.fromFieldBlocks(1, new Block[] {
                        createLongsBlock(1),
                        createIntsBlock(computeBucketValue(bucket, statementId)),
                        createLongsBlock(0),
                });
                assertThat(bucketFunction.getBucket(new Page(rowId), 0))
                        .as("bucket %s, statement %s", bucket, statementId)
                        .isEqualTo(bucket);
            }
        }
    }
}
