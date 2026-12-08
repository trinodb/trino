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
import com.google.common.collect.ImmutableSet;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy.UNION_ALL_PARTITIONS;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintNullMatchMode.ORDINARY;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestRuntimeConstraintPayloadKinds
{
    private static final QueryId QUERY_ID = new QueryId("query");
    private static final PlanNodeId SOURCE_ID = new PlanNodeId("join");
    private static final RuntimeConstraintId CONSTRAINT_ID = RuntimeConstraintRequest.joinConstraintId(SOURCE_ID, 0);
    private static final ProducerGroupId GROUP_ID = RuntimeConstraintHub.dynamicGroupId(SOURCE_ID);
    private static final ProducerBindingId BINDING_ID = RuntimeConstraintHub.dynamicBindingId(SOURCE_ID);

    @Test
    void testHubKeepsTheExactFormOfAKind()
    {
        RuntimeConstraintHub hub = hub();
        hub.acceptContributions(task(0), batch(0, new TestingValuesPayload(Set.of(11L, 15L))));
        hub.acceptContributions(task(1), batch(1, new TestingValuesPayload(Set.of(13L))));
        hub.sealProducerStage(new PlanFragmentId("1"), ImmutableSet.of(0, 1));

        RuntimeConstraintSnapshot snapshot = hub.get(CONSTRAINT_ID);
        assertThat(snapshot.state()).isEqualTo(FINAL);
        assertThat(snapshot.payload().orElseThrow()).isEqualTo(new TestingValuesPayload(Set.of(11L, 13L, 15L)));
        // statistics and connectors see the projection
        assertThat(snapshot.payload().orElseThrow().membershipProjection().scalarDomains())
                .containsExactly(Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 11L, true, 15L, true)), false));
    }

    @Test
    void testMixedKindsCombineThroughTheProjection()
    {
        RuntimeConstraintHub hub = hub();
        hub.acceptContributions(task(0), batch(0, new TestingValuesPayload(Set.of(11L, 15L))));
        hub.acceptContributions(task(1), batch(1, new RuntimeMembershipPayload(ImmutableList.of(Domain.singleValue(BIGINT, 20L)), ORDINARY)));
        hub.sealProducerStage(new PlanFragmentId("1"), ImmutableSet.of(0, 1));

        RuntimeConstraintPayload payload = hub.get(CONSTRAINT_ID).payload().orElseThrow();
        assertThat(payload).isInstanceOf(RuntimeMembershipPayload.class);
        assertThat(payload.membershipProjection().scalarDomains()).containsExactly(Domain.create(
                ValueSet.ofRanges(Range.range(BIGINT, 11L, true, 15L, true), Range.equal(BIGINT, 20L)),
                false));
    }

    @Test
    void testTransformWithoutSupportUsesTheProjection()
    {
        RuntimeConstraintPayload transformed = RuntimeConstraintTransform.comparison(LESS_THAN, false)
                .apply(new TestingValuesPayload(Set.of(11L, 15L)), null);
        assertThat(transformed).isInstanceOf(RuntimeMembershipPayload.class);
        assertThat(transformed.membershipProjection().scalarDomains())
                .containsExactly(Domain.create(ValueSet.ofRanges(Range.lessThan(BIGINT, 15L)), false));
        RuntimeConstraintPayload identity = new TestingValuesPayload(Set.of(11L));
        assertThat(RuntimeConstraintTransform.IDENTITY.apply(identity, null)).isSameAs(identity);
    }

    @Test
    void testRegisteredKindTravelsByName()
    {
        RuntimeConstraintPayloadTypes types = new RuntimeConstraintPayloadTypes(Set.of(new RuntimeConstraintPayloadType("testing_values", TestingValuesPayload.class)));
        JsonCodec<RuntimeConstraintPayload> codec = new JsonCodecFactory(new JsonMapperProvider().withModules(Set.of(types.jacksonModule())).get())
                .jsonCodec(RuntimeConstraintPayload.class);
        RuntimeConstraintPayload payload = new TestingValuesPayload(Set.of(11L, 13L));
        String json = codec.toJson(payload);
        assertThat(json).contains("\"type\":\"testing_values\"");
        assertThat(codec.fromJson(json)).isEqualTo(payload);
    }

    @Test
    void testKindNamesAreUnique()
    {
        assertThatThrownBy(() -> new RuntimeConstraintPayloadTypes(Set.of(new RuntimeConstraintPayloadType("membership", TestingValuesPayload.class))))
                .hasMessageContaining("Duplicate runtime constraint payload type name: membership");
    }

    private static RuntimeConstraintHub hub()
    {
        RuntimeConstraintHub hub = new RuntimeConstraintHub(0, Long.MAX_VALUE, false);
        hub.registerSource(task(0), new RuntimeConstraintWiringReport.Source(
                SOURCE_ID,
                ImmutableList.of(new CollectedConstraint(CONSTRAINT_ID, 0)),
                ImmutableList.of(BIGINT),
                UNION_ALL_PARTITIONS));
        hub.registerConsumers(ImmutableList.of(new RuntimeConstraintWiringReport.Binding(
                new RuntimeConstraintRequest(CONSTRAINT_ID, 0),
                new TestingColumnHandle("key"))));
        return hub;
    }

    private static RuntimeConstraintContributionBatch batch(int partition, RuntimeConstraintPayload payload)
    {
        return new RuntimeConstraintContributionBatch(
                RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                1,
                0,
                ImmutableList.of(new RuntimeConstraintContribution(GROUP_ID, BINDING_ID, partition, 0, 1, payload)));
    }

    private static TaskId task(int partition)
    {
        return new TaskId(new StageId(QUERY_ID, 1), partition, 0);
    }

    private record TestingColumnHandle(String name)
            implements ColumnHandle {}
}
