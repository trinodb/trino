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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.trino.FeaturesConfig;
import io.trino.block.BlockJsonSerde;
import io.trino.connector.CatalogServiceProvider;
import io.trino.jsonpath.ir.IrJsonPath;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.GlobalFunctionCatalog;
import io.trino.metadata.InternalBlockEncodingSerde;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.LanguageFunctionEngineManager;
import io.trino.metadata.LanguageFunctionManager;
import io.trino.metadata.LanguageFunctionProvider;
import io.trino.metadata.Metadata;
import io.trino.metadata.SystemFunctionBundle;
import io.trino.metadata.TestingMetadataManager;
import io.trino.metadata.TypeRegistry;
import io.trino.operator.scalar.json.JsonExistsFunction;
import io.trino.operator.scalar.json.JsonQueryFunction;
import io.trino.operator.scalar.json.JsonValueFunction;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.function.FunctionBundle;
import io.trino.spi.function.FunctionProvider;
import io.trino.spi.type.ParametricType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.parser.SqlParser;
import io.trino.transaction.TransactionManager;
import io.trino.type.BlockTypeOperators;
import io.trino.type.InternalTypeManager;
import io.trino.type.SqlJsonPathType;
import io.trino.type.TypeDescriptorDeserializer;
import io.trino.type.TypeDeserializer;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.List;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.spi.NodeVersion.UNKNOWN;
import static io.trino.testing.PlanTester.TESTING_BLOCK_ENCODING_MANAGER;
import static java.util.Objects.requireNonNull;

public final class TestingPlannerContext
{
    public static final PlannerContext PLANNER_CONTEXT = plannerContextBuilder().build();

    private static class DefaultSystemFunctionsHolder
    {
        private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
        private static final FunctionBundle SYSTEM_FUNCTIONS = SystemFunctionBundle.create(new FeaturesConfig(), TYPE_OPERATORS, new BlockTypeOperators(TYPE_OPERATORS), UNKNOWN);
    }

    private TestingPlannerContext() {}

    public static Builder plannerContextBuilder()
    {
        return new Builder();
    }

    public static class Builder
    {
        private Metadata metadata;
        private TransactionManager transactionManager;
        private FeaturesConfig featuresConfig;
        private final List<Type> types = new ArrayList<>();
        private final List<ParametricType> parametricTypes = new ArrayList<>();
        private final List<FunctionBundle> functionBundles = new ArrayList<>();
        private CatalogServiceProvider<FunctionProvider> functionProviders = CatalogServiceProvider.fail();

        private Builder() {}

        public Builder withMetadata(Metadata metadata)
        {
            checkState(this.metadata == null, "metadata already set");
            checkState(this.transactionManager == null, "transactionManager already set");
            this.metadata = requireNonNull(metadata, "metadata is null");
            return this;
        }

        public Builder withTransactionManager(TransactionManager transactionManager)
        {
            checkState(this.metadata == null, "metadata already set");
            checkState(this.transactionManager == null, "transactionManager already set");
            this.transactionManager = requireNonNull(transactionManager, "transactionManager is null");
            return this;
        }

        public Builder withFeaturesConfig(FeaturesConfig featuresConfig)
        {
            this.featuresConfig = requireNonNull(featuresConfig, "featuresConfig is null");
            return this;
        }

        public Builder addType(Type type)
        {
            types.add(type);
            return this;
        }

        public Builder addParametricType(ParametricType parametricType)
        {
            parametricTypes.add(parametricType);
            return this;
        }

        public Builder addFunctions(FunctionBundle functionBundle)
        {
            functionBundles.add(functionBundle);
            return this;
        }

        public Builder withFunctionProviders(CatalogServiceProvider<FunctionProvider> functionProviders)
        {
            this.functionProviders = requireNonNull(functionProviders, "functionProviders is null");
            return this;
        }

        public PlannerContext build()
        {
            FeaturesConfig featuresConfig = this.featuresConfig == null ? new FeaturesConfig() : this.featuresConfig;
            boolean useDefaultSystemFunctions = this.featuresConfig == null
                    && types.isEmpty()
                    && parametricTypes.isEmpty()
                    && functionBundles.stream().allMatch(bundle -> bundle.getFunctions().isEmpty());
            TypeOperators typeOperators = useDefaultSystemFunctions
                    ? DefaultSystemFunctionsHolder.TYPE_OPERATORS
                    : new TypeOperators();

            TypeRegistry typeRegistry = new TypeRegistry(typeOperators, featuresConfig);
            TypeManager typeManager = new InternalTypeManager(typeRegistry);
            types.forEach(typeRegistry::addType);
            parametricTypes.forEach(typeRegistry::addParametricType);

            GlobalFunctionCatalog globalFunctionCatalog = new GlobalFunctionCatalog(
                    () -> { throw new UnsupportedOperationException(); },
                    () -> { throw new UnsupportedOperationException(); },
                    () -> { throw new UnsupportedOperationException(); });
            globalFunctionCatalog.addFunctions(useDefaultSystemFunctions
                    ? DefaultSystemFunctionsHolder.SYSTEM_FUNCTIONS
                    : SystemFunctionBundle.create(featuresConfig, typeOperators, new BlockTypeOperators(typeOperators), UNKNOWN));
            functionBundles.forEach(globalFunctionCatalog::addFunctions);

            BlockEncodingSerde blockEncodingSerde = new InternalBlockEncodingSerde(TESTING_BLOCK_ENCODING_MANAGER, typeManager);

            LanguageFunctionManager languageFunctionManager = new LanguageFunctionManager(
                    new SqlParser(),
                    typeManager,
                    _ -> ImmutableSet.of(),
                    blockEncodingSerde,
                    new LanguageFunctionEngineManager());

            Metadata metadata = this.metadata;
            if (metadata == null) {
                TestingMetadataManager.Builder builder = TestingMetadataManager.builder()
                        .withTypeManager(typeManager)
                        .withLanguageFunctionManager(languageFunctionManager)
                        .withGlobalFunctionCatalog(globalFunctionCatalog);
                if (transactionManager != null) {
                    builder.withTransactionManager(transactionManager);
                }
                metadata = builder.build();
            }

            FunctionManager functionManager = new FunctionManager(functionProviders, globalFunctionCatalog, LanguageFunctionProvider.DISABLED);
            globalFunctionCatalog.addFunctions(new InternalFunctionBundle(
                    new JsonExistsFunction(functionManager, metadata, typeManager),
                    new JsonValueFunction(functionManager, metadata, typeManager),
                    new JsonQueryFunction(functionManager, metadata, typeManager)));

            JsonMapper jsonMapper = new JsonMapperProvider()
                    .withJsonDeserializers(ImmutableMap.of(
                            Type.class, new TypeDeserializer(typeManager),
                            TypeDescriptor.class, new TypeDescriptorDeserializer(),
                            Block.class, new BlockJsonSerde.Deserializer(blockEncodingSerde)))
                    .withJsonSerializers(ImmutableMap.of(
                            Block.class, new BlockJsonSerde.Serializer(blockEncodingSerde)))
                    .get();

            JsonCodecFactory codecFactory = new JsonCodecFactory(jsonMapper);
            JsonCodec<IrJsonPath> irJsonPathJsonCodec = codecFactory.jsonCodec(IrJsonPath.class);
            typeRegistry.addType(new SqlJsonPathType(irJsonPathJsonCodec));

            return new PlannerContext(
                    metadata,
                    typeOperators,
                    blockEncodingSerde,
                    typeManager,
                    functionManager,
                    languageFunctionManager,
                    noopTracer(),
                    codecFactory.jsonCodec(Expression.class));
        }
    }
}
