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
import io.trino.spi.Page;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;

import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.spi.type.BigintType.BIGINT;

@Timeout(30)
public class TestTableMutationSource
{
    @Test
    public void testUnknownRowCount()
            throws Exception
    {
        try (var harness = V2DriverHarness.create()) {
            List<Page> published = new ArrayList<>();
            var mutation = TableMutationSource.createOperatorFactory(0, new PlanNodeId("mutation"), OptionalLong::empty);
            harness.submit(mutation, ImmutableList.of(), collect(1, published)).awaitSuccess();
            assertPagesEqual(ImmutableList.of(BIGINT), published, rowPagesBuilder(BIGINT).row((Object) null).build());
        }
    }
}
