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
package io.trino.sql.planner.runtimeconstraint;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.trino.block.BlockJsonSerde;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import io.trino.sql.planner.runtimeconstraint.RuntimeMembershipPayload.Lane;
import io.trino.type.TypeDeserializer;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.RuntimeConstraintRequest.topNConstraintId;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy.UNION_ALL_PARTITIONS;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintKind.ORDERING_BOUND;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.REFINING;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;

final class TestRuntimeBoundPayload
{
    private static final QueryId QUERY_ID = new QueryId("query");
    private static final PlanNodeId SOURCE_ID = new PlanNodeId("top_n");
    private static final RuntimeConstraintId CONSTRAINT_ID = topNConstraintId(SOURCE_ID);
    private static final ProducerGroupId GROUP_ID = RuntimeConstraintHub.dynamicGroupId(SOURCE_ID);
    private static final ProducerBindingId BINDING_ID = RuntimeConstraintHub.dynamicBindingId(SOURCE_ID);

    @Test
    void testUnionKeepsTheTighterBound()
    {
        assertThat(lessThanOrEqual(10L, false).union(lessThanOrEqual(5L, false))).isEqualTo(lessThanOrEqual(5L, false));
        assertThat(lessThanOrEqual(5L, false).union(lessThanOrEqual(10L, false))).isEqualTo(lessThanOrEqual(5L, false));
        // an unrestricted bound does not loosen another one
        assertThat(lessThanOrEqual(5L, true).union(new RuntimeBoundPayload(Domain.all(BIGINT)))).isEqualTo(lessThanOrEqual(5L, true));
        // nulls are admitted only if both admit them
        assertThat(lessThanOrEqual(5L, true).union(lessThanOrEqual(10L, false))).isEqualTo(lessThanOrEqual(5L, false));
    }

    @Test
    void testMembershipProjectionKeepsNulls()
    {
        RuntimeMembershipPayload projection = lessThanOrEqual(5L, true).membershipProjection();
        assertThat(projection.lanes()).containsExactly(new Lane(lessThanOrEqual(5L, true).domain(), true));
        assertThat(projection.sawInputRow()).isTrue();
        assertThat(new RuntimeBoundPayload(Domain.all(BIGINT)).isUnrestricted()).isTrue();
        assertThat(lessThanOrEqual(5L, false).isUnrestricted()).isFalse();
    }

    @Test
    void testTransform()
    {
        // ordinary equality leaves the bound unchanged, so a scan below a projection receives the exact bound
        RuntimeBoundPayload bound = lessThanOrEqual(5L, true);
        assertThat(RuntimeConstraintTransform.comparison(EQUAL, false).apply(bound, null)).isSameAs(bound);
        // other transformations apply to the projection
        assertThat(RuntimeConstraintTransform.comparison(LESS_THAN, false).apply(bound, null)).isInstanceOf(RuntimeMembershipPayload.class);
    }

    @Test
    void testBoundToRetainedSize()
    {
        RuntimeBoundPayload bound = lessThanOrEqual(5L, false);
        assertThat(bound.bound(Long.MAX_VALUE)).isSameAs(bound);
        assertThat(bound.bound(0).isUnrestricted()).isTrue();
    }

    @Test
    void testTravelsByName()
    {
        JsonMapper mapper = new JsonMapperProvider()
                .withJsonDeserializers(ImmutableMap.of(
                        Type.class, new TypeDeserializer(TESTING_TYPE_MANAGER),
                        Block.class, new BlockJsonSerde.Deserializer(TESTING_BLOCK_ENCODING_SERDE)))
                .withJsonSerializers(ImmutableMap.of(
                        Block.class, new BlockJsonSerde.Serializer(TESTING_BLOCK_ENCODING_SERDE)))
                .get();
        JsonCodec<RuntimeConstraintPayload> codec = new JsonCodecFactory(mapper).jsonCodec(RuntimeConstraintPayload.class);
        RuntimeConstraintPayload payload = lessThanOrEqual(5L, true);
        String json = codec.toJson(payload);
        assertThat(json).contains("\"type\":\"bound\"");
        assertThat(codec.fromJson(json)).isEqualTo(payload);
    }

    @Test
    void testHubPublishesTheTightestBound()
    {
        RuntimeConstraintHub hub = new RuntimeConstraintHub(0, Long.MAX_VALUE, false);
        hub.registerSource(task(0), new RuntimeConstraintWiringReport.Source(
                SOURCE_ID,
                ImmutableList.of(new CollectedConstraint(CONSTRAINT_ID, ORDERING_BOUND, EQUAL, false, 0)),
                ImmutableList.of(BIGINT),
                UNION_ALL_PARTITIONS));
        hub.registerConsumers(ImmutableList.of(new RuntimeConstraintWiringReport.Binding(CONSTRAINT_ID, new TestingColumnHandle("key"))));
        // nothing waits for a bound
        assertThat(hub.waitForInitialUnblock(CONSTRAINT_ID)).isDone();

        hub.acceptContributions(task(0), batch(0, 1, lessThanOrEqual(100L, true)));
        assertThat(hub.get(CONSTRAINT_ID).state()).isEqualTo(REFINING);
        assertThat(hub.get(CONSTRAINT_ID).payload()).contains(lessThanOrEqual(100L, true));

        // the bound of another task tightens the published bound, and a task that never filled its heap does not loosen it
        hub.acceptContributions(task(1), batch(1, 1, lessThanOrEqual(40L, true)));
        hub.acceptContributions(task(2), batch(2, 1, new RuntimeBoundPayload(Domain.all(BIGINT))));
        assertThat(hub.get(CONSTRAINT_ID).payload()).contains(lessThanOrEqual(40L, true));

        // a newer but looser bound of a task does not loosen the published bound either
        hub.acceptContributions(task(0), batch(0, 2, lessThanOrEqual(90L, true)));
        assertThat(hub.get(CONSTRAINT_ID).payload()).contains(lessThanOrEqual(40L, true));

        // the producers keep running after their stage is sealed
        hub.sealProducerStage(new PlanFragmentId("1"), ImmutableSet.of(0, 1, 2));
        assertThat(hub.get(CONSTRAINT_ID).state()).isEqualTo(REFINING);
        hub.close();
    }

    private static RuntimeBoundPayload lessThanOrEqual(long value, boolean nullAllowed)
    {
        return new RuntimeBoundPayload(Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BIGINT, value)), nullAllowed));
    }

    private static RuntimeConstraintContributionBatch batch(int partition, long version, RuntimeConstraintPayload payload)
    {
        return new RuntimeConstraintContributionBatch(
                RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                version,
                0,
                ImmutableList.of(new RuntimeConstraintContribution(GROUP_ID, BINDING_ID, partition, 0, version, payload)));
    }

    private static TaskId task(int partition)
    {
        return new TaskId(new StageId(QUERY_ID, 1), partition, 0);
    }

    private record TestingColumnHandle(String name)
            implements ColumnHandle {}
}
