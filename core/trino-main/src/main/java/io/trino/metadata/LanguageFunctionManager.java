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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.cache.NonEvictableCache;
import io.trino.connector.CatalogHandle;
import io.trino.connector.system.GlobalSystemConnector;
import io.trino.execution.TaskId;
import io.trino.execution.warnings.WarningCollector;
import io.trino.operator.scalar.SpecializedSqlScalarFunction;
import io.trino.security.AccessControl;
import io.trino.security.ViewAccessControl;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.connector.CatalogSchemaName;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.LanguageFunction;
import io.trino.spi.function.LanguageFunctionEngine;
import io.trino.spi.function.ScalarFunctionImplementation;
import io.trino.spi.function.SchemaFunctionName;
import io.trino.spi.security.GroupProvider;
import io.trino.spi.security.Identity;
import io.trino.spi.session.PropertyMetadata;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeParameter;
import io.trino.spi.type.TypeSyntax;
import io.trino.spi.type.TypeTemplates;
import io.trino.sql.PlannerContext;
import io.trino.sql.SqlPath;
import io.trino.sql.analyzer.TypeDescriptorTranslator;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.routine.SqlRoutineAnalysis;
import io.trino.sql.routine.SqlRoutineAnalyzer;
import io.trino.sql.routine.SqlRoutineCompiler;
import io.trino.sql.routine.SqlRoutineHash;
import io.trino.sql.routine.SqlRoutinePlanner;
import io.trino.sql.routine.ir.IrRoutine;
import io.trino.sql.tree.DataType;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.FunctionSpecification;
import io.trino.sql.tree.IntervalDataType;
import io.trino.sql.tree.Node;
import io.trino.sql.tree.NodeRef;
import io.trino.sql.tree.Parameter;
import io.trino.sql.tree.ParameterDeclaration;
import io.trino.sql.tree.Property;
import io.trino.sql.tree.ReturnsClause;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.IntervalYearMonthType;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.metadata.PropertyUtil.evaluateProperties;
import static io.trino.metadata.PropertyUtil.toSqlProperties;
import static io.trino.spi.ErrorType.USER_ERROR;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_PROPERTY;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.spi.type.TypeTemplates.toTypeDescriptor;
import static io.trino.sql.SqlFormatter.formatSql;
import static io.trino.sql.analyzer.ExpressionTreeUtils.extractLocation;
import static io.trino.sql.analyzer.SemanticExceptions.semanticException;
import static io.trino.sql.routine.SqlRoutineAnalyzer.extractFunctionMetadata;
import static io.trino.sql.routine.SqlRoutineAnalyzer.getLanguage;
import static io.trino.sql.routine.SqlRoutineAnalyzer.getLanguageName;
import static io.trino.sql.routine.SqlRoutineAnalyzer.getProperties;
import static io.trino.sql.routine.SqlRoutineAnalyzer.isRunAsInvoker;
import static java.time.Duration.ofHours;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

public class LanguageFunctionManager
        implements LanguageFunctionProvider
{
    private static final Logger log = Logger.get(LanguageFunctionManager.class);
    public static final String QUERY_LOCAL_SCHEMA = "$query";
    private static final String SQL_FUNCTION_PREFIX = "$trino_sql_";
    private static final int VALIDATED_ENGINE_FUNCTIONS_CACHE_SIZE = 10_000;
    private final SqlParser parser;
    private final TypeManager typeManager;
    private final GroupProvider groupProvider;
    private final BlockEncodingSerde blockEncodingSerde;
    private final LanguageFunctionEngineManager engineManager;
    private final NonEvictableCache<FunctionId, Boolean> validatedEngineFunctionsCache;
    private PlannerContext plannerContext;
    private SqlRoutineAnalyzer analyzer;
    private SqlRoutinePlanner planner;
    private final Map<QueryId, QueryFunctions> queryFunctions = new ConcurrentHashMap<>();

    @Inject
    public LanguageFunctionManager(
            SqlParser parser,
            TypeManager typeManager,
            GroupProvider groupProvider,
            BlockEncodingSerde blockEncodingSerde,
            LanguageFunctionEngineManager engineManager)
    {
        this.parser = requireNonNull(parser, "parser is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.groupProvider = requireNonNull(groupProvider, "groupProvider is null");
        this.blockEncodingSerde = requireNonNull(blockEncodingSerde, "blockEncodingSerde is null");
        this.engineManager = requireNonNull(engineManager, "engineManager is null");
        // Keys are fixed-size content-hashed FunctionIds rather than function source, so 10,000 entries
        // matches the default expression cache capacity with small memory overhead; expire entries after
        // an hour so unused entries are not retained indefinitely.
        this.validatedEngineFunctionsCache = buildNonEvictableCache(CacheBuilder.newBuilder()
                .maximumSize(VALIDATED_ENGINE_FUNCTIONS_CACHE_SIZE)
                .expireAfterWrite(ofHours(1)));
    }

    // There is a circular dependency between LanguageFunctionManager and MetadataManager.
    // To determine the dependencies of a language function, it must be analyzed, and that
    // requires the metadata manager to resolve functions. The metadata manager needs the
    // language function manager to resolve language functions.
    public synchronized void setPlannerContext(PlannerContext plannerContext)
    {
        checkState(this.plannerContext == null, "plannerContext already set");
        this.plannerContext = plannerContext;
        analyzer = new SqlRoutineAnalyzer(plannerContext, WarningCollector.NOOP);
        planner = new SqlRoutinePlanner(plannerContext);
    }

    public void tryRegisterQuery(Session session)
    {
        queryFunctions.putIfAbsent(session.getQueryId(), new QueryFunctions(session));
    }

    public void registerQuery(Session session)
    {
        boolean alreadyRegistered = queryFunctions.putIfAbsent(session.getQueryId(), new QueryFunctions(session)) != null;
        if (alreadyRegistered) {
            throw new IllegalStateException("Query already registered: " + session.getQueryId());
        }
    }

    public void unregisterQuery(Session session)
    {
        QueryFunctions functions = queryFunctions.remove(session.getQueryId());
        if (functions != null) {
            functions.releaseIdleInstances(true);
        }
    }

    public void releaseIdleInstances(Session session)
    {
        QueryFunctions functions = queryFunctions.get(session.getQueryId());
        if (functions != null) {
            functions.releaseIdleInstances(false);
        }
    }

    @VisibleForTesting
    Set<QueryId> getActiveQueryIds()
    {
        return ImmutableSet.copyOf(queryFunctions.keySet());
    }

    @Override
    public void registerTask(TaskId taskId, Map<FunctionId, LanguageFunctionData> languageFunctions)
    {
        // the functions are already registered in the query, so we don't need to do anything here
    }

    @Override
    public void unregisterTask(TaskId taskId) {}

    @Override
    public Optional<Object> pollIdleInstance(QueryId queryId, FunctionId functionId, MethodHandle instanceFactory)
    {
        QueryFunctions functions = queryFunctions.get(queryId);
        if (functions == null) {
            return Optional.empty();
        }
        return functions.pollIdleInstance(new InstanceKey(functionId, instanceFactory));
    }

    @Override
    public boolean offerIdleInstance(QueryId queryId, FunctionId functionId, MethodHandle instanceFactory, Object instance)
    {
        QueryFunctions functions = queryFunctions.get(queryId);
        if (functions == null) {
            return false;
        }
        return functions.offerIdleInstance(new InstanceKey(functionId, instanceFactory), instance);
    }

    static void closeInstance(Object instance)
    {
        if (instance instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn(e, "Failed to close language function instance");
            }
            catch (Exception e) {
                log.warn(e, "Failed to close language function instance");
            }
        }
    }

    private QueryFunctions getQueryFunctions(Session session)
    {
        QueryFunctions queryFunctions = this.queryFunctions.get(session.getQueryId());
        if (queryFunctions == null) {
            throw new IllegalStateException("Query not registered: " + session.getQueryId());
        }
        return queryFunctions;
    }

    public List<FunctionMetadata> listFunctions(Session session, Collection<LanguageFunction> languageFunctions)
    {
        return languageFunctions.stream()
                .map(LanguageFunction::sql)
                .map(sql -> extractFunctionMetadata(createSqlLanguageFunctionId(session.getQueryId(), sql), normalizeStoredFunctionTypes(parser.createFunctionSpecification(sql))))
                .collect(toImmutableList());
    }

    public List<FunctionMetadata> getFunctions(Session session, CatalogHandle catalogHandle, SchemaFunctionName name, LanguageFunctionLoader languageFunctionLoader, RunAsIdentityLoader identityLoader)
    {
        return getQueryFunctions(session).getFunctions(catalogHandle, name, languageFunctionLoader, identityLoader);
    }

    public FunctionMetadata getFunctionMetadata(Session session, FunctionId functionId)
    {
        return getQueryFunctions(session).getFunctionMetadata(functionId);
    }

    public FunctionId analyzeAndPlan(Session session, FunctionId functionId, AccessControl accessControl)
    {
        return getQueryFunctions(session).analyzeAndPlan(functionId, accessControl);
    }

    @Override
    public ScalarFunctionImplementation specialize(FunctionId functionId, InvocationConvention invocationConvention, FunctionManager functionManager)
    {
        // any resolved function in any query is guaranteed to have the same behavior, so we can use any query to get the implementation
        return queryFunctions.values().stream()
                .map(queryFunctions -> queryFunctions.specialize(functionId, invocationConvention, functionManager))
                .filter(Optional::isPresent)
                .map(Optional::get)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Unknown function implementation: " + functionId));
    }

    public Map<FunctionId, LanguageFunctionData> serializeFunctionsForWorkers(Session session)
    {
        return getQueryFunctions(session).serializeFunctionsForWorkers();
    }

    public void verifyForCreate(Session session, FunctionSpecification function, FunctionManager functionManager, AccessControl accessControl)
    {
        getQueryFunctions(session).verifyForCreate(function, functionManager, accessControl);
    }

    public void addInlineFunction(Session session, FunctionSpecification function, AccessControl accessControl)
    {
        getQueryFunctions(session).addInlineFunction(function, accessControl);
    }

    public interface LanguageFunctionLoader
    {
        Collection<LanguageFunction> getLanguageFunction(ConnectorSession session, SchemaFunctionName name);
    }

    public interface RunAsIdentityLoader
    {
        Identity getFunctionRunAsIdentity(Optional<String> owner);
    }

    public static boolean isInlineFunction(CatalogSchemaFunctionName functionName)
    {
        return functionName.catalogName().equals(GlobalSystemConnector.NAME) && functionName.schemaName().equals(QUERY_LOCAL_SCHEMA);
    }

    public static boolean isTrinoSqlLanguageFunction(FunctionId functionId)
    {
        return functionId.toString().startsWith(SQL_FUNCTION_PREFIX);
    }

    private static FunctionId createSqlLanguageFunctionId(QueryId queryId, String sql)
    {
        // QueryId is added to the FunctionID to ensure it is unique across queries.
        // After the function is analyzed and planned, the FunctionId is replaced with a content hash
        // when the definition can be hashed.
        String hash = Hashing.sha256().hashUnencodedChars(sql).toString();
        return new FunctionId(SQL_FUNCTION_PREFIX + queryId + "_" + hash);
    }

    @VisibleForTesting
    static Optional<FunctionId> createEngineFunctionId(LanguageFunctionDefinition definition)
    {
        Hasher hasher = Hashing.sha256().newHasher();
        hashString(hasher, LanguageFunctionDefinition.class.getName());
        hashString(hasher, definition.language().toUpperCase(ENGLISH));
        hashString(hasher, definition.returnType().getTypeId().getId());

        List<Type> argumentTypes = definition.argumentTypes();
        hasher.putInt(argumentTypes.size());
        for (Type argumentType : argumentTypes) {
            hashString(hasher, argumentType.getTypeId().getId());
        }

        hashString(hasher, definition.definition());

        Map<String, Object> properties = definition.properties();
        hasher.putInt(properties.size());
        List<Map.Entry<String, Object>> sortedProperties = new ArrayList<>(properties.entrySet());
        sortedProperties.sort(Map.Entry.comparingByKey());
        for (Map.Entry<String, Object> entry : sortedProperties) {
            hashString(hasher, entry.getKey());
            if (!hashPropertyValue(hasher, entry.getValue())) {
                return Optional.empty();
            }
        }

        return Optional.of(new FunctionId(SQL_FUNCTION_PREFIX + hasher.hash()));
    }

    private static void hashString(Hasher hasher, String value)
    {
        hasher.putInt(value.length());
        hasher.putUnencodedChars(value);
    }

    private static boolean hashPropertyValue(Hasher hasher, Object value)
    {
        return switch (value) {
            case null -> {
                hasher.putByte((byte) 0);
                yield true;
            }
            case Boolean booleanValue -> {
                hasher.putByte((byte) 1);
                hasher.putBoolean(booleanValue);
                yield true;
            }
            case Integer intValue -> {
                hasher.putByte((byte) 2);
                hasher.putInt(intValue);
                yield true;
            }
            case Long longValue -> {
                hasher.putByte((byte) 3);
                hasher.putLong(longValue);
                yield true;
            }
            case Double doubleValue -> {
                hasher.putByte((byte) 4);
                hasher.putLong(Double.doubleToLongBits(doubleValue));
                yield true;
            }
            case String stringValue -> {
                hasher.putByte((byte) 5);
                hashString(hasher, stringValue);
                yield true;
            }
            case Enum<?> enumValue -> {
                hasher.putByte((byte) 6);
                hashString(hasher, enumValue.getDeclaringClass().getName());
                hashString(hasher, enumValue.name());
                yield true;
            }
            case List<?> listValue -> {
                hasher.putByte((byte) 7);
                hasher.putInt(listValue.size());
                for (Object element : listValue) {
                    if (!hashPropertyValue(hasher, element)) {
                        yield false;
                    }
                }
                yield true;
            }
            default -> false;
        };
    }

    public static FunctionSpecification canonicalizeFunctionTypes(FunctionSpecification function)
    {
        return rewriteFunctionTypes(function, TypeDescriptorTranslator::toTypeDescriptor);
    }

    static FunctionSpecification normalizeStoredFunctionTypes(FunctionSpecification function)
    {
        return rewriteFunctionTypes(function, TypeDescriptorTranslator::toPersistedTypeDescriptor);
    }

    private static FunctionSpecification rewriteFunctionTypes(FunctionSpecification function, Function<DataType, TypeDescriptor> translate)
    {
        function = new SqlParser().createFunctionSpecification(
                formatSql(function),
                type -> (IntervalDataType) TypeDescriptorTranslator.toDataType(translate.apply(type)));
        return new FunctionSpecification(
                function.getLocation().orElseThrow(),
                function.getName(),
                function.getParameters().stream()
                        .map(parameter -> new ParameterDeclaration(parameter.getLocation().orElseThrow(), parameter.getName(), TypeDescriptorTranslator.toDataType(translate.apply(parameter.getType()))))
                        .toList(),
                new ReturnsClause(function.getReturnsClause().getLocation().orElseThrow(), TypeDescriptorTranslator.toDataType(translate.apply(function.getReturnsClause().getReturnType()))),
                function.getRoutineCharacteristics(),
                function.getStatement(),
                function.getDefinition());
    }

    public String getSignatureToken(List<ParameterDeclaration> parameters)
    {
        return getSignatureToken(parameters, TypeDescriptorTranslator::toTypeDescriptor);
    }

    public String getLegacySignatureToken(List<ParameterDeclaration> parameters)
    {
        return getSignatureToken(parameters, TypeDescriptorTranslator::toPersistedTypeDescriptor);
    }

    private String getSignatureToken(List<ParameterDeclaration> parameters, Function<DataType, TypeDescriptor> translate)
    {
        return parameters.stream()
                .map(ParameterDeclaration::getType)
                .map(translate)
                .map(typeManager::getType)
                .map(type -> TypeSyntax.toSql(legacySignatureType(type.getTypeDescriptor())))
                .collect(joining(",", "(", ")"));
    }

    static TypeDescriptor legacySignatureType(TypeDescriptor type)
    {
        if (type.equals(IntervalDayTimeType.createIntervalDayTimeType(DAY, SECOND, 9, 3).getTypeDescriptor()) ||
                type.equals(IntervalYearMonthType.INTERVAL_YEAR_MONTH.getTypeDescriptor())) {
            return new TypeDescriptor(type.getBase());
        }
        return new TypeDescriptor(type.getBase(), type.getParameters().stream()
                .map(parameter -> parameter instanceof TypeParameter.Type nested
                        ? new TypeParameter.Type(nested.name(), legacySignatureType(nested.type()))
                        : parameter)
                .toList());
    }

    public List<Property> materializeFunctionProperties(Session session, FunctionSpecification function, Map<NodeRef<Parameter>, Expression> parameters, AccessControl accessControl)
    {
        LanguageFunctionEngine engine = getLanguageFunctionEngine(function);
        return toSqlProperties(
                "function language " + engine.getLanguage(),
                INVALID_FUNCTION_PROPERTY,
                evaluateFunctionProperties(session, function, parameters, accessControl),
                engine.getFunctionProperties());
    }

    private Map<String, Object> evaluateFunctionProperties(Session session, FunctionSpecification function, Map<NodeRef<Parameter>, Expression> parameters, AccessControl accessControl)
    {
        LanguageFunctionEngine engine = getLanguageFunctionEngine(function);
        Map<String, Optional<Object>> nullableValues = evaluateProperties(
                getProperties(function),
                session,
                plannerContext,
                accessControl,
                parameters,
                true,
                Maps.uniqueIndex(engine.getFunctionProperties(), PropertyMetadata::getName),
                INVALID_FUNCTION_PROPERTY,
                "function language %s property".formatted(engine.getLanguage()));

        return nullableValues.entrySet().stream()
                .filter(entry -> entry.getValue().isPresent())
                .collect(toImmutableMap(Map.Entry::getKey, entry -> entry.getValue().orElseThrow()));
    }

    private LanguageFunctionEngine getLanguageFunctionEngine(FunctionSpecification function)
    {
        String language = getLanguageName(function);
        return engineManager.getLanguageFunctionEngine(language)
                .orElseThrow(() -> {
                    Node node = getLanguage(function).map(Node.class::cast).orElse(function);
                    return semanticException(NOT_SUPPORTED, node, "Unsupported function language: %s", language);
                });
    }

    private record InstanceKey(FunctionId functionId, MethodHandle instanceFactory) {}

    private class QueryFunctions
    {
        private final Session session;
        private final Map<FunctionKey, FunctionListing> functionListing = new ConcurrentHashMap<>();
        private final Map<FunctionId, LanguageFunctionImplementation> implementationsById = new ConcurrentHashMap<>();
        private final Map<FunctionId, LanguageFunctionData> usedFunctions = new ConcurrentHashMap<>();
        @GuardedBy("idleInstances")
        private final Map<InstanceKey, Object> idleInstances = new HashMap<>();
        @GuardedBy("idleInstances")
        private boolean closed;

        public QueryFunctions(Session session)
        {
            this.session = session;
        }

        public Optional<Object> pollIdleInstance(InstanceKey key)
        {
            synchronized (idleInstances) {
                return Optional.ofNullable(idleInstances.remove(key));
            }
        }

        public boolean offerIdleInstance(InstanceKey key, Object instance)
        {
            LanguageFunctionData data = usedFunctions.get(key.functionId());
            if (data == null || data.definition().isEmpty()) {
                // only engine functions are expensive to instantiate
                return false;
            }
            synchronized (idleInstances) {
                if (closed) {
                    return false;
                }
                return idleInstances.putIfAbsent(key, instance) == null;
            }
        }

        public void releaseIdleInstances(boolean close)
        {
            List<Object> instances;
            synchronized (idleInstances) {
                if (close) {
                    closed = true;
                }
                if (idleInstances.isEmpty()) {
                    return;
                }
                instances = new ArrayList<>(idleInstances.values());
                idleInstances.clear();
            }
            for (Object instance : instances) {
                closeInstance(instance);
            }
        }

        public void verifyForCreate(FunctionSpecification function, FunctionManager functionManager, AccessControl accessControl)
        {
            implementationWithoutSecurity(session.getQueryId(), function).verifyForCreate(functionManager, accessControl);
        }

        public void addInlineFunction(FunctionSpecification function, AccessControl accessControl)
        {
            LanguageFunctionImplementation implementation = implementationWithoutSecurity(session.getQueryId(), function);
            FunctionMetadata metadata = implementation.getFunctionMetadata();
            implementationsById.put(metadata.getFunctionId(), implementation);
            SchemaFunctionName name = new SchemaFunctionName(QUERY_LOCAL_SCHEMA, metadata.getCanonicalName());
            getFunctionListing(GlobalSystemConnector.CATALOG_HANDLE, name).addFunction(metadata);

            // enforce that functions may only call already registered functions and prevent recursive calls
            implementation.analyzeAndPlan(accessControl);
        }

        public synchronized List<FunctionMetadata> getFunctions(CatalogHandle catalogHandle, SchemaFunctionName name, LanguageFunctionLoader languageFunctionLoader, RunAsIdentityLoader identityLoader)
        {
            return getFunctionListing(catalogHandle, name).getFunctions(languageFunctionLoader, identityLoader);
        }

        public FunctionId analyzeAndPlan(FunctionId functionId, AccessControl accessControl)
        {
            LanguageFunctionImplementation function = implementationsById.get(functionId);
            checkArgument(function != null, "Unknown function implementation: %s", functionId);

            // verify the function and check permissions of nested function calls
            function.analyzeAndPlan(accessControl);

            LanguageFunctionData data = function.getFunctionData();
            FunctionId resolvedFunctionId = function.getResolvedFunctionId();

            // mark the function as used, so it is serialized for workers
            usedFunctions.put(resolvedFunctionId, data);
            return resolvedFunctionId;
        }

        public Optional<ScalarFunctionImplementation> specialize(FunctionId functionId, InvocationConvention invocationConvention, FunctionManager functionManager)
        {
            LanguageFunctionData data = usedFunctions.get(functionId);
            if (data == null) {
                return Optional.empty();
            }

            if (data.definition().isPresent()) {
                LanguageFunctionDefinition definition = data.definition().get();

                LanguageFunctionEngine engine = engineManager.getLanguageFunctionEngine(definition.language())
                        .orElseThrow(() -> new IllegalStateException("No language function engine for language: " + definition.language()));

                return Optional.of(engine.getScalarFunctionImplementation(
                        definition.returnType(),
                        definition.argumentTypes(),
                        definition.definition(),
                        definition.properties(),
                        invocationConvention));
            }

            IrRoutine routine = data.irRoutine().orElseThrow();
            SpecializedSqlScalarFunction function = new SqlRoutineCompiler(functionManager, plannerContext.getMetadata(), typeManager).compile(data.charVarcharCoercion(), routine);
            return Optional.of(function.getScalarFunctionImplementation(invocationConvention));
        }

        public FunctionMetadata getFunctionMetadata(FunctionId functionId)
        {
            LanguageFunctionImplementation function = implementationsById.get(functionId);
            checkArgument(function != null, "Unknown function implementation: %s", functionId);
            return function.getFunctionMetadata();
        }

        public Map<FunctionId, LanguageFunctionData> serializeFunctionsForWorkers()
        {
            return ImmutableMap.copyOf(usedFunctions);
        }

        private FunctionListing getFunctionListing(CatalogHandle catalogHandle, SchemaFunctionName name)
        {
            return functionListing.computeIfAbsent(new FunctionKey(catalogHandle, name), FunctionListing::new);
        }

        private record FunctionKey(CatalogHandle catalogHandle, SchemaFunctionName name) {}

        private class FunctionListing
        {
            private final CatalogHandle catalogHandle;
            private final SchemaFunctionName name;
            private final List<FunctionMetadata> functions = new ArrayList<>();
            private boolean loaded;

            public FunctionListing(FunctionKey key)
            {
                catalogHandle = key.catalogHandle();
                name = key.name();
            }

            public synchronized void addFunction(FunctionMetadata function)
            {
                functions.add(function);
                loaded = true;
            }

            public synchronized List<FunctionMetadata> getFunctions(LanguageFunctionLoader languageFunctionLoader, RunAsIdentityLoader identityLoader)
            {
                if (loaded) {
                    return ImmutableList.copyOf(functions);
                }
                loaded = true;

                List<LanguageFunctionImplementation> implementations = languageFunctionLoader.getLanguageFunction(session.toConnectorSession(), name).stream()
                        .map(function -> implementationWithSecurity(session.getQueryId(), function.sql(), function.path(), function.owner(), identityLoader))
                        .collect(toImmutableList());

                // verify all names are correct
                // Note: language functions don't have aliases
                Set<String> names = implementations.stream()
                        .map(function -> function.getFunctionMetadata().getCanonicalName())
                        .collect(toImmutableSet());
                if (!names.isEmpty() && !names.equals(Set.of(name.functionName()))) {
                    throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "Catalog %s returned functions named %s when listing functions named %s".formatted(catalogHandle.getCatalogName(), names, name));
                }

                // add the functions to this listing
                implementations.forEach(implementation -> functions.add(implementation.getFunctionMetadata()));

                // add the functions to the catalog index
                implementations.forEach(processedFunction -> implementationsById.put(processedFunction.getFunctionMetadata().getFunctionId(), processedFunction));

                return ImmutableList.copyOf(functions);
            }
        }

        private LanguageFunctionImplementation implementationWithoutSecurity(QueryId queryId, FunctionSpecification function)
        {
            // use the original path during function creation and for inline functions
            return new LanguageFunctionImplementation(
                    queryId,
                    formatSql(function),
                    function,
                    session.getPath(),
                    Optional.empty(),
                    Optional.empty());
        }

        private LanguageFunctionImplementation implementationWithSecurity(QueryId queryId, String sql, List<CatalogSchemaName> path, Optional<String> owner, RunAsIdentityLoader identityLoader)
        {
            // stored functions cannot see inline functions, so we need to rebuild the path
            return new LanguageFunctionImplementation(
                    queryId,
                    sql,
                    normalizeStoredFunctionTypes(parser.createFunctionSpecification(sql)),
                    session.getPath().forView(path),
                    owner,
                    Optional.of(identityLoader));
        }

        private class LanguageFunctionImplementation
        {
            private final FunctionMetadata functionMetadata;
            private final FunctionSpecification functionSpecification;
            private final SqlPath path;
            private final Optional<String> owner;
            private final Optional<RunAsIdentityLoader> identityLoader;
            private final String language;
            private final boolean engineFunction;
            private LanguageFunctionData data;
            private IrRoutine routine;
            private FunctionId resolvedFunctionId;
            private boolean analyzing;

            private LanguageFunctionImplementation(QueryId queryId, String sql, FunctionSpecification function, SqlPath path, Optional<String> owner, Optional<RunAsIdentityLoader> identityLoader)
            {
                this.functionSpecification = requireNonNull(function, "function is null");
                this.functionMetadata = extractFunctionMetadata(createSqlLanguageFunctionId(queryId, sql), functionSpecification);
                this.path = requireNonNull(path, "path is null");
                this.owner = requireNonNull(owner, "owner is null");
                this.identityLoader = requireNonNull(identityLoader, "identityLoader is null");
                this.language = getLanguageName(function);
                this.engineFunction = !language.equalsIgnoreCase("SQL");
            }

            public FunctionMetadata getFunctionMetadata()
            {
                return functionMetadata;
            }

            public synchronized void verifyForCreate(FunctionManager functionManager, AccessControl accessControl)
            {
                checkState(identityLoader.isEmpty(), "create should not enforce security");
                analyzeAndPlan(accessControl);
                if (!engineFunction) {
                    new SqlRoutineCompiler(functionManager, plannerContext.getMetadata(), typeManager).compile(getCharVarcharCoercion(session), routine);
                }
            }

            private synchronized void analyzeAndPlan(AccessControl accessControl)
            {
                if (data != null) {
                    return;
                }

                if (engineFunction) {
                    LanguageFunctionDefinition definition = engineFunctionDefinition(functionContext(accessControl));
                    Optional<FunctionId> contentHashId = createEngineFunctionId(definition);
                    // Validate independently on concurrent misses rather than using a loading cache so a failure
                    // or cancellation in one query cannot block or fail other queries validating the same function.
                    if (contentHashId.isEmpty() || validatedEngineFunctionsCache.getIfPresent(contentHashId.get()) == null) {
                        validateEngineFunction(definition);
                        contentHashId.ifPresent(functionId -> validatedEngineFunctionsCache.put(functionId, true));
                    }
                    resolvedFunctionId = contentHashId.orElseGet(functionMetadata::getFunctionId);
                    data = LanguageFunctionData.ofDefinition(definition, getCharVarcharCoercion(session));
                    return;
                }

                if (analyzing) {
                    String error = "Recursive language functions are not supported: " + nameSignature();
                    if (originalAst()) {
                        throw new TrinoException(NOT_SUPPORTED, extractLocation(functionSpecification), error, null);
                    }
                    throw new LanguageFunctionAnalysisException(NOT_SUPPORTED, error);
                }

                analyzing = true;

                SqlRoutineAnalysis analysis = analyzeSqlFunction(functionContext(accessControl));
                routine = planner.planSqlFunction(session, analysis);
                data = LanguageFunctionData.ofIrRoutine(routine, getCharVarcharCoercion(session));

                Hasher hasher = Hashing.sha256().newHasher();
                SqlRoutineHash.hash(routine, hasher, blockEncodingSerde);
                resolvedFunctionId = new FunctionId(SQL_FUNCTION_PREFIX + hasher.hash());

                analyzing = false;
            }

            private SqlRoutineAnalysis analyzeSqlFunction(FunctionContext context)
            {
                try {
                    return analyzer.analyze(context.session(), context.accessControl(), functionSpecification);
                }
                catch (TrinoException e) {
                    if (originalAst() || (e instanceof LanguageFunctionAnalysisException)) {
                        throw e;
                    }
                    if (e.getErrorCode().getType() == USER_ERROR) {
                        throw new TrinoException(e::getErrorCode, e.getRawMessage(), e);
                    }
                    throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "Error analyzing stored function: " + nameSignature(), e);
                }
            }

            private LanguageFunctionDefinition engineFunctionDefinition(FunctionContext context)
            {
                Type returnType = typeManager.getType(toTypeDescriptor(functionMetadata.getSignature().getReturnType()));

                List<Type> argumentTypes = functionMetadata.getSignature().getArgumentTypes().stream()
                        .map(TypeTemplates::toTypeDescriptor)
                        .map(typeManager::getType)
                        .collect(toImmutableList());

                String definition = functionSpecification.getDefinition().orElseThrow().getValue();

                Map<String, Object> properties = engineFunctionProperties(context);

                return new LanguageFunctionDefinition(language, returnType, argumentTypes, definition, properties);
            }

            private Map<String, Object> engineFunctionProperties(FunctionContext context)
            {
                try {
                    return evaluateFunctionProperties(context.session(), functionSpecification, Map.of(), context.accessControl());
                }
                catch (TrinoException e) {
                    if (originalAst()) {
                        throw e;
                    }
                    throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "Error analyzing stored function: " + nameSignature(), e);
                }
            }

            private void validateEngineFunction(LanguageFunctionDefinition definition)
            {
                try {
                    LanguageFunctionEngine engine = getLanguageFunctionEngine(functionSpecification);
                    engine.validateScalarFunction(definition.returnType(), definition.argumentTypes(), definition.definition(), definition.properties());
                }
                catch (TrinoException e) {
                    if (originalAst()) {
                        String message = "Invalid function '%s': %s".formatted(functionMetadata.getCanonicalName(), e.getMessage());
                        throw new TrinoException(e::getErrorCode, extractLocation(functionSpecification), message, e);
                    }
                    throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "Error validating stored function: " + nameSignature(), e);
                }
            }

            private String nameSignature()
            {
                return functionMetadata.getCanonicalName() + functionMetadata.getSignature();
            }

            public synchronized LanguageFunctionData getFunctionData()
            {
                checkState(data != null, "function not yet analyzed");
                return data;
            }

            public synchronized FunctionId getResolvedFunctionId()
            {
                checkState(resolvedFunctionId != null, "function not yet analyzed");
                return resolvedFunctionId;
            }

            private FunctionContext functionContext(AccessControl accessControl)
            {
                if (identityLoader.isEmpty() || isRunAsInvoker(functionSpecification)) {
                    Session functionSession = createFunctionSession(session.getIdentity());
                    return new FunctionContext(functionSession, accessControl);
                }

                Identity identity = identityLoader.get().getFunctionRunAsIdentity(owner);

                Identity newIdentity = Identity.from(identity)
                        .withGroups(groupProvider.getGroups(identity.getUser()))
                        .build();

                Session functionSession = createFunctionSession(newIdentity);

                if (!identity.getUser().equals(session.getUser())) {
                    accessControl = new ViewAccessControl(accessControl);
                }

                return new FunctionContext(functionSession, accessControl);
            }

            private Session createFunctionSession(Identity identity)
            {
                return session.createViewSession(Optional.empty(), Optional.empty(), identity, path);
            }

            private boolean originalAst()
            {
                // The identity loader is empty for inline functions or function creation,
                // which means that we have the original AST.
                return identityLoader.isEmpty();
            }

            private record FunctionContext(Session session, AccessControl accessControl) {}
        }
    }
}
