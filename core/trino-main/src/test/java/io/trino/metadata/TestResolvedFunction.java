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
package io.trino.metadata;

import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.trino.block.BlockJsonSerde;
import io.trino.spi.block.Block;
import io.trino.spi.expression.Constant;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Reference;
import io.trino.type.TypeDescriptorKeyDeserializer;
import io.trino.type.TypeDeserializer;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.Map;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.metadata.ResolvedFunction.partialFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestResolvedFunction
{
    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();

    @Test
    void testEqualInstancesHashEqually()
    {
        ResolvedFunction function = functionResolution.resolveFunction("sum", fromTypes(createDecimalType(10, 2)));
        ResolvedFunction copy = new ResolvedFunction(
                function.signature(),
                function.catalogHandle(),
                function.functionId(),
                function.functionKind(),
                function.deterministic(),
                function.neverFails(),
                function.functionNullability(),
                function.typeDependencies(),
                function.functionDependencies());

        assertThat(copy).isNotSameAs(function);
        assertThat(copy).isEqualTo(function);
        assertThat(copy.hashCode()).isEqualTo(function.hashCode());
    }

    @Test
    void testBindingsOfGenericFunctionShareHash()
    {
        ResolvedFunction narrow = functionResolution.resolveFunction("sum", fromTypes(createDecimalType(10, 2)));
        ResolvedFunction wide = functionResolution.resolveFunction("sum", fromTypes(createDecimalType(20, 3)));

        assertThat(wide.functionId()).isEqualTo(narrow.functionId());
        assertThat(wide).isNotEqualTo(narrow);
        assertThat(wide.hashCode()).isEqualTo(narrow.hashCode());
    }

    @Test
    void testPartialEvaluationDerivedHandleAndNeverFails()
    {
        ResolvedFunction strpos = functionResolution.resolveFunction("strpos", fromTypes(VARCHAR, VARCHAR));
        assertThat(strpos.neverFails()).isTrue();
        ResolvedFunction partialStrpos = strpos.withPartialEvaluation(Map.of(1, new Constant(utf8Slice("needle"), VARCHAR)), false);

        assertThat(strpos.partialApplication()).isEmpty();
        assertThat(partialStrpos.partialApplication()).isPresent();
        assertThat(partialStrpos.name()).isEqualTo(partialFunctionName(strpos.name()));
        assertThat(partialStrpos.signature().getArgumentTypes()).containsExactly(VARCHAR);
        assertThat(partialStrpos.functionNullability().getArgumentNullable()).hasSize(1);
        assertThat(partialStrpos.neverFails()).isTrue();
        assertThat(partialStrpos).isNotEqualTo(strpos);

        ResolvedFunction otherBound = strpos.withPartialEvaluation(Map.of(1, new Constant(utf8Slice("other"), VARCHAR)), false);
        assertThat(otherBound).isNotEqualTo(partialStrpos);
        assertThat(otherBound.withoutBoundValues()).isEqualTo(partialStrpos.withoutBoundValues());

        ResolvedFunction dateTrunc = functionResolution.resolveFunction("date_trunc", fromTypes(VARCHAR, DATE));
        assertThat(dateTrunc.neverFails()).isFalse();
        ResolvedFunction neverFailing = dateTrunc.withPartialEvaluation(Map.of(0, new Constant(utf8Slice("day"), VARCHAR)), true);
        assertThat(neverFailing.neverFails()).isTrue();
        assertThat(neverFailing.signature().getArgumentTypes()).containsExactly(DATE);
    }

    @Test
    void testPartialEvaluationValidation()
    {
        ResolvedFunction function = functionResolution.resolveFunction("strpos", fromTypes(VARCHAR, VARCHAR));
        Constant constant = new Constant(utf8Slice("needle"), VARCHAR);

        assertThatThrownBy(() -> function.withPartialEvaluation(Map.of(), false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("boundArguments is empty");
        assertThatThrownBy(() -> function.withPartialEvaluation(Map.of(-1, constant), false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid bound argument position");
        assertThatThrownBy(() -> function.withPartialEvaluation(Map.of(2, constant), false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid bound argument position");
        assertThatThrownBy(() -> function.withPartialEvaluation(Map.of(1, new Constant(42L, BIGINT)), false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not match");
    }

    @Test
    void testJsonRoundTripWithPartialApplication()
    {
        JsonMapper jsonMapper = new JsonMapperProvider()
                .withKeyDeserializers(ImmutableMap.of(
                        TypeDescriptor.class, new TypeDescriptorKeyDeserializer()))
                .withJsonDeserializers(ImmutableMap.of(
                        Type.class, new TypeDeserializer(TESTING_TYPE_MANAGER),
                        Block.class, new BlockJsonSerde.Deserializer(TESTING_BLOCK_ENCODING_SERDE)))
                .withJsonSerializers(ImmutableMap.of(
                        Block.class, new BlockJsonSerde.Serializer(TESTING_BLOCK_ENCODING_SERDE)))
                .get();
        JsonCodecFactory codecFactory = new JsonCodecFactory(jsonMapper);
        JsonCodec<ResolvedFunction> resolvedFunctionCodec = codecFactory.jsonCodec(ResolvedFunction.class);
        JsonCodec<Call> callCodec = codecFactory.jsonCodec(Call.class);

        ResolvedFunction dateTrunc = functionResolution.resolveFunction("date_trunc", fromTypes(VARCHAR, DATE));
        ResolvedFunction partial = dateTrunc.withPartialEvaluation(Map.of(0, new Constant(utf8Slice("day"), VARCHAR)), true);

        ResolvedFunction deserializedFunction = resolvedFunctionCodec.fromJson(resolvedFunctionCodec.toJson(partial));
        assertThat(deserializedFunction).isEqualTo(partial);
        assertThat(deserializedFunction.partialApplication()).isEqualTo(partial.partialApplication());
        assertThat(deserializedFunction.neverFails()).isTrue();

        Call call = new Call(partial, List.of(new Reference(DATE, "d")));
        Call deserializedCall = callCodec.fromJson(callCodec.toJson(call));
        assertThat(deserializedCall).isEqualTo(call);
        assertThat(deserializedCall.function().partialApplication()).isEqualTo(partial.partialApplication());
    }
}
