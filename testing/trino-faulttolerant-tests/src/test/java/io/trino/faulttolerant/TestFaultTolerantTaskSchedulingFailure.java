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
package io.trino.faulttolerant;

import com.google.inject.Key;
import io.airlift.units.DataSize;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.execution.scheduler.faulttolerant.BinPackingNodeAllocatorService;
import io.trino.execution.scheduler.faulttolerant.NodeAllocator;
import io.trino.execution.scheduler.faulttolerant.NodeAllocator.NodeLease;
import io.trino.execution.scheduler.faulttolerant.NodeRequirements;
import io.trino.plugin.memory.MemoryQueryRunner;
import io.trino.spi.TrinoException;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.FaultTolerantExecutionConnectorTestHelper;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.scheduler.faulttolerant.TaskExecutionClass.STANDARD;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.testing.assertions.Assert.assertEventually;
import static org.assertj.core.api.Assertions.assertThat;

final class TestFaultTolerantTaskSchedulingFailure
        extends AbstractTestQueryFramework
{
    private static final String FAILURE_MESSAGE = "table credentials failure";

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = MemoryQueryRunner.builder()
                .setExtraProperties(FaultTolerantExecutionConnectorTestHelper.getExtraProperties())
                .withExchange("filesystem")
                .build();
        try {
            queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetTableCredentials((_, _) -> {
                        throw new TrinoException(GENERIC_INTERNAL_ERROR, FAILURE_MESSAGE);
                    })
                    .build()));
            queryRunner.createCatalog("mock", "mock");
        }
        catch (RuntimeException e) {
            throw closeAllSuppress(e, queryRunner);
        }
        return queryRunner;
    }

    @Test
    void testTaskCreationFailure()
            throws Exception
    {
        BinPackingNodeAllocatorService nodeAllocatorService = getDistributedQueryRunner().getCoordinator().getInstance(Key.get(BinPackingNodeAllocatorService.class));
        try (NodeAllocator nodeAllocator = nodeAllocatorService.getNodeAllocator(getSession())) {
            // A lease held across the query keeps the periodically refreshed stats above zero until the final check
            NodeLease heldLease = nodeAllocator.acquire(new NodeRequirements(Optional.empty(), Optional.empty(), true), DataSize.of(1, MEGABYTE), STANDARD);
            try {
                assertEventually(() -> assertThat(fulfilledLeases(nodeAllocatorService)).isEqualTo(1));

                assertThat(query("SELECT count(*) FROM mock.default.test_table"))
                        .failure().hasMessageContaining(FAILURE_MESSAGE);
            }
            finally {
                heldLease.release();
            }
            assertEventually(() -> assertThat(fulfilledLeases(nodeAllocatorService)).isZero());
        }
    }

    private static long fulfilledLeases(BinPackingNodeAllocatorService nodeAllocatorService)
    {
        BinPackingNodeAllocatorService.StatsHolder stats = nodeAllocatorService.getStats();
        return stats.getFulfilledStandard() + stats.getFulfilledSpeculative() + stats.getFulfilledEagerSpeculative();
    }
}
