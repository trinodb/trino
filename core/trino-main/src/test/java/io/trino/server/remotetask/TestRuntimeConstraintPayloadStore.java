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
package io.trino.server.remotetask;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.execution.BaseTestSqlTaskManager.MockLocationFactory;
import io.trino.spi.QueryId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshotReference;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;

final class TestRuntimeConstraintPayloadStore
{
    private static final RuntimeConstraintId CONSTRAINT_ID = new RuntimeConstraintId("join");
    private static final RuntimeConstraintId OTHER_CONSTRAINT_ID = new RuntimeConstraintId("other");

    @Test
    void testPayloadIsEncodedOnceAndReleasedWithItsQuery()
    {
        RuntimeConstraintPayloadStore store = new RuntimeConstraintPayloadStore(new MockLocationFactory());
        QueryId query = new QueryId("query");
        QueryId other = new QueryId("other");
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(BLOCK_BYTES);
        builder.insert(new long[] {13}, 1);
        PartitionedBloomPayload payload = PartitionedBloomPayload.ofPartition(2, ImmutableList.of(BIGINT), 0, builder.build());
        RuntimeConstraintPayload published = RuntimeConstraintPayloadStore.publishedForm(payload);
        RuntimeConstraintSnapshot snapshot = RuntimeConstraintSnapshot.finalSnapshot(CONSTRAINT_ID, 0, 1, published);

        // a query that never registered holds nothing, so its tasks receive the snapshot disabled
        assertThat(store.publish(query, snapshot)).isEmpty();

        store.registerQuery(query);
        store.registerQuery(other);
        RuntimeConstraintSnapshotReference reference = store.publish(query, snapshot).orElseThrow();
        // every task of the query gets the same reference to one buffer, which the store counts once
        assertThat(store.publish(query, snapshot)).contains(reference);
        Slice encoded = store.getPayload(query, CONSTRAINT_ID, 1).orElseThrow();
        assertThat(reference.payloadSizeInBytes()).isEqualTo(encoded.length());
        assertThat(PartitionedBloomPayload.decode(encoded, TESTING_TYPE_MANAGER)).isEqualTo(payload);
        assertThat(store.getRetainedSizeInBytes(query)).isEqualTo(encoded.getRetainedSize());
        // the constraints of one source share the published buffer, which the store counts once
        assertThat(store.publish(query, RuntimeConstraintSnapshot.finalSnapshot(OTHER_CONSTRAINT_ID, 0, 1, published))).isPresent();
        assertThat(store.getPayload(query, OTHER_CONSTRAINT_ID, 1)).containsSame(encoded);
        assertThat(store.getRetainedSizeInBytes(query)).isEqualTo(encoded.getRetainedSize());
        // the version from another generation lets every row pass rather than fail the task
        assertThat(store.publish(query, RuntimeConstraintSnapshot.finalSnapshot(CONSTRAINT_ID, 1, 1, published))).isEmpty();
        assertThat(store.publish(other, snapshot)).isPresent();
        assertThat(store.getRetainedSizeInBytes()).isEqualTo(2 * encoded.getRetainedSize());

        // the query finishes, fails, or is canceled: its payloads are released, and it cannot publish another
        store.removeQuery(query);
        assertThat(store.getPayload(query, CONSTRAINT_ID, 1)).isEmpty();
        assertThat(store.getRetainedSizeInBytes(query)).isZero();
        assertThat(store.publish(query, snapshot)).isEmpty();
        assertThat(store.getRetainedSizeInBytes()).isEqualTo(encoded.getRetainedSize());
        assertThat(store.getPayload(other, CONSTRAINT_ID, 1)).isPresent();

        store.removeQuery(other);
        assertThat(store.getRetainedSizeInBytes()).isZero();
    }
}
