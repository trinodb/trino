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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import io.trino.metadata.MergeHandle;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.sql.planner.plan.TableWriterNode.MergeParadigmAndTypes;
import io.trino.sql.planner.plan.TableWriterNode.MergeTarget;

import java.util.Optional;

import static io.trino.spi.connector.RowChangeParadigm.DELETE_ROW_AND_INSERT_ROW;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;

final class TestingMergeTargets
{
    private TestingMergeTargets() {}

    /**
     * A merge into a table with one bigint column, key, and a bigint row ID
     */
    static MergeTarget mergeTarget()
    {
        var handle = new MergeHandle(TEST_TABLE_HANDLE, new ConnectorMergeTableHandle()
        {
            @Override
            public ConnectorTableHandle getTableHandle()
            {
                return TEST_TABLE_HANDLE.connectorHandle();
            }
        });
        return new MergeTarget(
                TEST_TABLE_HANDLE,
                Optional.of(handle),
                new SchemaTableName("schema", "table"),
                new MergeParadigmAndTypes(Optional.of(DELETE_ROW_AND_INSERT_ROW), ImmutableList.of(BIGINT), ImmutableList.of("key"), BIGINT),
                ImmutableList.of(),
                ImmutableListMultimap.of());
    }
}
