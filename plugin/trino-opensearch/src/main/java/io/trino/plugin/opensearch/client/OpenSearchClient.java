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
package io.trino.plugin.opensearch.client;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.google.inject.Inject;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonMapperProvider;
import io.airlift.log.Logger;
import io.airlift.stats.TimeStat;
import io.airlift.units.Duration;
import io.trino.plugin.opensearch.AwsSecurityConfig;
import io.trino.plugin.opensearch.OpenSearchConfig;
import io.trino.plugin.opensearch.PasswordConfig;
import io.trino.spi.TrinoException;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.impl.auth.BasicCredentialsProvider;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.ClientTlsStrategyBuilder;
import org.apache.hc.client5.http.ssl.NoopHostnameVerifier;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.io.entity.ByteArrayEntity;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.message.BasicHeader;
import org.apache.hc.core5.reactor.IOReactorConfig;
import org.apache.hc.core5.util.Timeout;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.search.ClearScrollRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.action.search.SearchScrollRequest;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.client.RestClient;
import org.opensearch.client.RestClientBuilder;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.NullNode;

import javax.net.ssl.SSLContext;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.trino.plugin.base.ssl.SslUtils.createSSLContext;
import static io.trino.plugin.opensearch.OpenSearchErrorCode.OPENSEARCH_CONNECTION_ERROR;
import static io.trino.plugin.opensearch.OpenSearchErrorCode.OPENSEARCH_INVALID_METADATA;
import static io.trino.plugin.opensearch.OpenSearchErrorCode.OPENSEARCH_INVALID_RESPONSE;
import static io.trino.plugin.opensearch.OpenSearchErrorCode.OPENSEARCH_QUERY_FAILURE;
import static io.trino.plugin.opensearch.OpenSearchErrorCode.OPENSEARCH_SSL_INITIALIZATION_FAILURE;
import static java.lang.StrictMath.toIntExact;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.stream.Collectors.joining;
import static org.apache.hc.core5.http.ContentType.APPLICATION_JSON;
import static org.opensearch.action.search.SearchType.QUERY_THEN_FETCH;

public class OpenSearchClient
{
    private static final Logger LOG = Logger.get(OpenSearchClient.class);

    private static final JsonCodec<SearchShardsResponse> SEARCH_SHARDS_RESPONSE_CODEC = jsonCodec(SearchShardsResponse.class);
    private static final JsonCodec<NodesResponse> NODES_RESPONSE_CODEC = jsonCodec(NodesResponse.class);
    private static final JsonCodec<CountResponse> COUNT_RESPONSE_CODEC = jsonCodec(CountResponse.class);
    private static final JsonMapper JSON_MAPPER = new JsonMapperProvider().get();

    private static final Pattern ADDRESS_PATTERN = Pattern.compile("((?<cname>[^/]+)/)?(?<ip>.+):(?<port>\\d+)");
    private static final Set<String> NODE_ROLES = ImmutableSet.of("data", "data_content", "data_hot", "data_warm", "data_cold", "data_frozen");

    private final BackpressureRestHighLevelClient client;
    private final int scrollSize;
    private final Duration scrollTimeout;

    private final AtomicReference<Set<OpenSearchNode>> nodes = new AtomicReference<>(ImmutableSet.of());
    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("NodeRefresher"));
    private final AtomicBoolean started = new AtomicBoolean();
    private final Duration refreshInterval;
    private final boolean tlsEnabled;
    private final boolean ignorePublishAddress;

    private final TimeStat searchStats = new TimeStat(MILLISECONDS);
    private final TimeStat nextPageStats = new TimeStat(MILLISECONDS);
    private final TimeStat countStats = new TimeStat(MILLISECONDS);
    private final TimeStat backpressureStats = new TimeStat(MILLISECONDS);

    @Inject
    public OpenSearchClient(
            OpenSearchConfig config,
            Optional<AwsSecurityConfig> awsSecurityConfig,
            Optional<PasswordConfig> passwordConfig)
    {
        client = createClient(config, awsSecurityConfig, passwordConfig, backpressureStats);

        this.ignorePublishAddress = config.isIgnorePublishAddress();
        this.scrollSize = config.getScrollSize();
        this.scrollTimeout = config.getScrollTimeout();
        this.refreshInterval = config.getNodeRefreshInterval();
        this.tlsEnabled = config.isTlsEnabled();
    }

    @PostConstruct
    public void initialize()
    {
        if (!started.getAndSet(true)) {
            // do the first refresh eagerly
            refreshNodes();

            executor.scheduleWithFixedDelay(this::refreshNodes, refreshInterval.toMillis(), refreshInterval.toMillis(), MILLISECONDS);
        }
    }

    @PreDestroy
    public void close()
            throws IOException
    {
        executor.shutdownNow();
        client.close();
    }

    private void refreshNodes()
    {
        // discover other nodes in the cluster and add them to the client
        try {
            Set<OpenSearchNode> nodes = fetchNodes();

            HttpHost[] hosts = nodes.stream()
                    .map(OpenSearchNode::address)
                    .filter(Optional::isPresent)
                    .map(Optional::get)
                    .map(address -> {
                        try {
                            return HttpHost.create(format("%s://%s", tlsEnabled ? "https" : "http", address));
                        }
                        catch (URISyntaxException e) {
                            throw new RuntimeException(e);
                        }
                    })
                    .toArray(HttpHost[]::new);

            if (hosts.length > 0 && !ignorePublishAddress) {
                client.getLowLevelClient().setHosts(hosts);
            }

            this.nodes.set(nodes);
        }
        catch (Throwable e) {
            // Catch all exceptions here since throwing an exception from executor#scheduleWithFixedDelay method
            // suppresses all future scheduled invocations
            LOG.error(e, "Error refreshing nodes");
        }
    }

    @SuppressWarnings("deprecation")
    private static BackpressureRestHighLevelClient createClient(
            OpenSearchConfig config,
            Optional<AwsSecurityConfig> awsSecurityConfig,
            Optional<PasswordConfig> passwordConfig,
            TimeStat backpressureStats)
    {
        RestClientBuilder builder = RestClient.builder(
                config.getHosts().stream()
                        .map(httpHost -> new HttpHost(config.isTlsEnabled() ? "https" : "http", httpHost, config.getPort()))
                        .toArray(HttpHost[]::new));

        builder.setRequestConfigCallback(requestConfigBuilder -> requestConfigBuilder
                .setConnectTimeout(Timeout.ofMilliseconds(config.getConnectTimeout().toMillis()))
                .setResponseTimeout(Timeout.ofMilliseconds(config.getRequestTimeout().toMillis())));

        builder.setHttpClientConfigCallback(clientBuilder -> {
            IOReactorConfig reactorConfig = IOReactorConfig.custom()
                    .setIoThreadCount(config.getHttpThreadCount())
                    .build();

            clientBuilder.setIOReactorConfig(reactorConfig);

            if (config.isTlsEnabled()) {
                Optional<SSLContext> sslContext = buildSslContext(config.getKeystorePath(), config.getKeystorePassword(), config.getTrustStorePath(), config.getTruststorePassword());
                ClientTlsStrategyBuilder tlsStrategyBuilder = ClientTlsStrategyBuilder.create();
                sslContext.ifPresent(tlsStrategyBuilder::setSslContext);
                if (!config.isVerifyHostnames()) {
                    tlsStrategyBuilder.setHostnameVerifier(NoopHostnameVerifier.INSTANCE);
                }
                clientBuilder.setConnectionManager(PoolingAsyncClientConnectionManagerBuilder.create()
                        .setMaxConnPerRoute(config.getMaxHttpConnections())
                        .setMaxConnTotal(config.getMaxHttpConnections())
                        .setTlsStrategy(tlsStrategyBuilder.buildAsync())
                        .build());
            }
            else {
                clientBuilder.setConnectionManager(PoolingAsyncClientConnectionManagerBuilder.create()
                        .setMaxConnPerRoute(config.getMaxHttpConnections())
                        .setMaxConnTotal(config.getMaxHttpConnections())
                        .build());
            }

            passwordConfig.ifPresent(securityConfig -> {
                BasicCredentialsProvider credentials = new BasicCredentialsProvider();
                credentials.setCredentials(new AuthScope(null, -1), new UsernamePasswordCredentials(securityConfig.getUser(), securityConfig.getPassword().toCharArray()));
                clientBuilder.setDefaultCredentialsProvider(credentials);
            });

            awsSecurityConfig.ifPresent(securityConfig -> clientBuilder.addExecInterceptorLast("AwsRequestSigner", new AwsRequestSigner(
                    securityConfig.getRegion(),
                    securityConfig.getDeploymentType(),
                    getAwsCredentialsProvider(securityConfig))));

            return clientBuilder;
        });

        return new BackpressureRestHighLevelClient(builder, config, backpressureStats);
    }

    private static AwsCredentialsProvider getAwsCredentialsProvider(AwsSecurityConfig config)
    {
        AwsCredentialsProvider credentialsProvider = DefaultCredentialsProvider.builder().build();

        if (config.getAccessKey().isPresent() && config.getSecretKey().isPresent()) {
            credentialsProvider = StaticCredentialsProvider.create(AwsBasicCredentials.create(
                    config.getAccessKey().get(),
                    config.getSecretKey().get()));
        }

        if (config.getIamRole().isPresent()) {
            StsAssumeRoleCredentialsProvider.Builder credentialsProviderBuilder = StsAssumeRoleCredentialsProvider.builder()
                    .stsClient(StsClient.builder()
                            .region(Region.of(config.getRegion()))
                            .credentialsProvider(credentialsProvider)
                            .build())
                    .refreshRequest(request -> {
                        request
                                .roleArn(config.getIamRole().get())
                                .roleSessionName("trino-session");
                        config.getExternalId().ifPresent(request::externalId);
                    });
            credentialsProvider = credentialsProviderBuilder.build();
        }

        return credentialsProvider;
    }

    private static Optional<SSLContext> buildSslContext(
            Optional<File> keyStorePath,
            Optional<String> keyStorePassword,
            Optional<File> trustStorePath,
            Optional<String> trustStorePassword)
    {
        if (keyStorePath.isEmpty() && trustStorePath.isEmpty()) {
            return Optional.empty();
        }

        try {
            return Optional.of(createSSLContext(keyStorePath, keyStorePassword, trustStorePath, trustStorePassword));
        }
        catch (GeneralSecurityException | IOException e) {
            throw new TrinoException(OPENSEARCH_SSL_INITIALIZATION_FAILURE, e);
        }
    }

    private Set<OpenSearchNode> fetchNodes()
    {
        NodesResponse nodesResponse = doRequest("/_nodes/http", NODES_RESPONSE_CODEC::fromJson);

        ImmutableSet.Builder<OpenSearchNode> result = ImmutableSet.builder();
        for (Entry<String, NodesResponse.Node> entry : nodesResponse.getNodes().entrySet()) {
            String nodeId = entry.getKey();
            NodesResponse.Node node = entry.getValue();

            if (!Sets.intersection(node.getRoles(), NODE_ROLES).isEmpty()) {
                Optional<String> address = node.getAddress()
                        .flatMap(OpenSearchClient::extractAddress);

                result.add(new OpenSearchNode(nodeId, address));
            }
        }

        return result.build();
    }

    public Set<OpenSearchNode> getNodes()
    {
        return nodes.get();
    }

    public List<Shard> getSearchShards(String index)
    {
        Map<String, OpenSearchNode> nodeById = getNodes().stream()
                .collect(toImmutableMap(OpenSearchNode::id, Function.identity()));

        SearchShardsResponse shardsResponse = doRequest(format("/%s/_search_shards", index), SEARCH_SHARDS_RESPONSE_CODEC::fromJson);

        ImmutableList.Builder<Shard> shards = ImmutableList.builder();
        List<OpenSearchNode> nodes = ImmutableList.copyOf(nodeById.values());

        for (List<SearchShardsResponse.Shard> shardGroup : shardsResponse.getShardGroups()) {
            Optional<SearchShardsResponse.Shard> candidate = shardGroup.stream()
                    .filter(shard -> shard.getNode() != null && nodeById.containsKey(shard.getNode()))
                    .min(this::shardPreference);

            SearchShardsResponse.Shard chosen;
            OpenSearchNode node;
            if (candidate.isEmpty()) {
                // pick an arbitrary shard with and assign to an arbitrary node
                chosen = shardGroup.stream()
                        .min(this::shardPreference)
                        .get();
                node = nodes.get(chosen.getShard() % nodes.size());
            }
            else {
                chosen = candidate.get();
                node = nodeById.get(chosen.getNode());
            }

            shards.add(new Shard(chosen.getIndex(), chosen.getShard(), node.address()));
        }

        return shards.build();
    }

    private int shardPreference(SearchShardsResponse.Shard left, SearchShardsResponse.Shard right)
    {
        // Favor non-primary shards
        if (left.isPrimary() == right.isPrimary()) {
            return 0;
        }

        return left.isPrimary() ? 1 : -1;
    }

    public boolean indexExists(String index)
    {
        String path = format("/%s/_mappings", index);

        try {
            Response response = client.getLowLevelClient()
                    .performRequest("GET", path);

            return response.getStatusLine().getStatusCode() == 200;
        }
        catch (ResponseException e) {
            if (e.getResponse().getStatusLine().getStatusCode() == 404) {
                return false;
            }
            throw new TrinoException(OPENSEARCH_CONNECTION_ERROR, e);
        }
        catch (IOException e) {
            throw new TrinoException(OPENSEARCH_CONNECTION_ERROR, e);
        }
    }

    public List<String> getIndexes()
    {
        return doRequest("/_cat/indices?h=index,docs.count,docs.deleted&format=json&s=index:asc", body -> {
            try {
                ImmutableList.Builder<String> result = ImmutableList.builder();
                JsonNode root = JSON_MAPPER.readTree(body);
                for (int i = 0; i < root.size(); i++) {
                    String index = root.get(i).get("index").asString();
                    // make sure the index has mappings we can use to derive the schema
                    long docsCount = root.get(i).get("docs.count").asLong();
                    long deletedDocsCount = root.get(i).get("docs.deleted").asLong();
                    if (docsCount == 0 && deletedDocsCount == 0) {
                        try {
                            // without documents, the index won't have any dynamic mappings, but maybe there are some explicit ones
                            if (getIndexMetadata(index).schema().fields().isEmpty()) {
                                continue;
                            }
                        }
                        catch (TrinoException e) {
                            if (e.getErrorCode().equals(OPENSEARCH_INVALID_METADATA.toErrorCode())) {
                                continue;
                            }
                            if (e.getCause() instanceof ResponseException cause && cause.getResponse().getStatusLine().getStatusCode() == 404) {
                                continue;
                            }
                            throw e;
                        }
                    }
                    result.add(index);
                }
                return result.build();
            }
            catch (JacksonException e) {
                throw new TrinoException(OPENSEARCH_INVALID_RESPONSE, e);
            }
        });
    }

    public Map<String, List<String>> getAliases()
    {
        return doRequest("/_aliases", body -> {
            try {
                ImmutableMap.Builder<String, List<String>> result = ImmutableMap.builder();
                JsonNode root = JSON_MAPPER.readTree(body);

                for (Entry<String, JsonNode> element : root.properties()) {
                    JsonNode aliases = element.getValue().get("aliases");
                    Collection<String> aliasNames = aliases.propertyNames();
                    if (!aliasNames.isEmpty()) {
                        result.put(element.getKey(), ImmutableList.copyOf(aliasNames));
                    }
                }
                return result.buildOrThrow();
            }
            catch (JacksonException e) {
                throw new TrinoException(OPENSEARCH_INVALID_RESPONSE, e);
            }
        });
    }

    public IndexMetadata getIndexMetadata(String index)
    {
        JsonNode indices;
        try {
            indices = doRequest(format("/%s?flat_settings=true&filter_path=*.mappings,*.settings", index), JSON_MAPPER::readTree);
        }
        catch (TrinoException e) {
            if (!(e.getCause() instanceof ResponseException responseException && responseException.getResponse().getStatusLine().getStatusCode() == 403)) {
                throw e;
            }
            // Roles without access to the get index API may still read mappings, and field defaults are then fetched separately
            return toIndexMetadata(index, doRequest(format("/%s/_mappings", index), JSON_MAPPER::readTree));
        }
        IndexMetadata metadata = toIndexMetadata(index, indices);
        if (metadata.schema().fields().isEmpty() && !ImmutableSet.copyOf(indices.propertyNames()).equals(ImmutableSet.of(index))) {
            // OpenSearch Security answers a pattern or alias with only the indexes the role may get, possibly none, while the role may still read the mappings of the others
            return toIndexMetadata(index, doRequest(format("/%s/_mappings", index), JSON_MAPPER::readTree));
        }
        return metadata;
    }

    private IndexMetadata toIndexMetadata(String index, JsonNode indices)
    {
        Map<String, Set<String>> ignoredMalformedFields = ImmutableMap.of();
        if (indices.properties().stream().anyMatch(entry -> requiresFieldMappingDefaults(entry.getValue()))) {
            ignoredMalformedFields = fetchIgnoredMalformedFields(index);
        }
        ImmutableList.Builder<IndexMetadata.ObjectType> schemas = ImmutableList.builder();
        for (Entry<String, JsonNode> indexEntry : indices.properties().stream().sorted(Entry.comparingByKey()).collect(toImmutableList())) {
            Optional<Set<String>> ignoredFields = Optional.of(ImmutableSet.of());
            if (requiresFieldMappingDefaults(indexEntry.getValue())) {
                ignoredFields = Optional.ofNullable(ignoredMalformedFields.get(indexEntry.getKey()));
            }
            schemas.add(parseIndexMetadata(nullSafeNode(indexEntry.getValue(), "mappings"), ignoredFields));
        }
        List<IndexMetadata.ObjectType> indexSchemas = schemas.build();
        // An alias can also cover indexes without mappings, so the columns come from the first index with fields
        Optional<IndexMetadata.ObjectType> columns = indexSchemas.stream()
                .filter(schema -> !schema.fields().isEmpty())
                .findFirst();
        if (columns.isEmpty()) {
            return new IndexMetadata(new IndexMetadata.ObjectType(ImmutableList.of()));
        }
        List<IndexMetadata.ObjectType> otherSchemas = new ArrayList<>(indexSchemas);
        otherSchemas.remove(columns.get());
        IndexMetadata.ObjectType schema = mergeMappingSafety(columns.get(), otherSchemas);
        if (!coversSearchedIndexes(index, ImmutableSet.copyOf(indices.propertyNames()))) {
            schema = disablePredicatePushdown(schema);
        }
        return new IndexMetadata(schema);
    }

    private boolean coversSearchedIndexes(String index, Set<String> metadataIndexes)
    {
        if (metadataIndexes.equals(ImmutableSet.of(index))) {
            return true;
        }
        // OpenSearch Security can leave indexes whose metadata the role may not get out of a pattern or alias, while the scan still searches them
        Set<String> searchedIndexes;
        try {
            searchedIndexes = doRequest(format("/%s/_search_shards", index), body -> SEARCH_SHARDS_RESPONSE_CODEC.fromJson(body).getShardGroups().stream()
                    .flatMap(List::stream)
                    .map(SearchShardsResponse.Shard::getIndex)
                    .collect(toImmutableSet()));
        }
        catch (TrinoException e) {
            if (e.getCause() instanceof ResponseException responseException && responseException.getResponse().getStatusLine().getStatusCode() / 100 == 4) {
                return false;
            }
            throw e;
        }
        return metadataIndexes.containsAll(searchedIndexes);
    }

    private static boolean requiresFieldMappingDefaults(JsonNode indexMetadata)
    {
        JsonNode settings = indexMetadata.path("settings");
        return !settings.isObject()
                || (settings.has("index.mapping.ignore_malformed")
                && !settings.path("index.mapping.ignore_malformed").asString().equals("false"));
    }

    private Map<String, Set<String>> fetchIgnoredMalformedFields(String index)
    {
        try {
            return doRequest(format("/%s/_mapping/field/*?include_defaults=true&filter_path=*.mappings.*.full_name,*.mappings.*.mapping.*.ignore_malformed", index), body -> {
                ImmutableMap.Builder<String, Set<String>> result = ImmutableMap.builder();
                for (Entry<String, JsonNode> indexEntry : JSON_MAPPER.readTree(body).properties()) {
                    ImmutableSet.Builder<String> fields = ImmutableSet.builder();
                    for (JsonNode field : indexEntry.getValue().path("mappings")) {
                        for (JsonNode mapping : field.path("mapping")) {
                            if (mapping.path("ignore_malformed").asBoolean(false)) {
                                fields.add(field.path("full_name").asString());
                            }
                        }
                    }
                    result.put(indexEntry.getKey(), fields.build());
                }
                return result.buildOrThrow();
            });
        }
        catch (TrinoException e) {
            if (e.getCause() instanceof ResponseException responseException && responseException.getResponse().getStatusLine().getStatusCode() / 100 == 4) {
                // Closed indexes, and clusters that do not serve or permit the field mapping API, cannot supply field defaults
                return ImmutableMap.of();
            }
            throw e;
        }
    }

    private IndexMetadata.ObjectType parseIndexMetadata(JsonNode mappings, Optional<Set<String>> ignoredMalformedFields)
    {
        if (!mappings.iterator().hasNext()) {
            return new IndexMetadata.ObjectType(ImmutableList.of());
        }
        if (!mappings.has("properties")) {
            // Older versions of OpenSearch supported multiple "type" mappings
            // for a given index. Newer versions support only one and don't
            // expose it in the document. Here we skip it if it's present.
            mappings = mappings.iterator().next();

            if (!mappings.has("properties")) {
                return new IndexMetadata.ObjectType(ImmutableList.of());
            }
        }

        JsonNode metaNode = nullSafeNode(mappings, "_meta");

        JsonNode metaProperties = nullSafeNode(metaNode, "trino");

        // stay backwards compatible with _meta.presto namespace for meta properties for some releases
        if (metaProperties.isNull()) {
            metaProperties = nullSafeNode(metaNode, "presto");
        }

        JsonNode properties = mappings.get("properties");
        boolean unsupportedAncestor = !mappings.path("enabled").asBoolean(true)
                || !mappings.path("_source").path("enabled").asBoolean(true)
                // An absent value means the index could not supply its field defaults
                || ignoredMalformedFields.isEmpty();
        ImmutableSet.Builder<String> unsupportedFields = ImmutableSet.builder();
        unsupportedFields.addAll(ignoredMalformedFields.orElse(ImmutableSet.of()));
        collectCopyToTargets(properties, unsupportedFields);
        MappingSafety mappingSafety = new MappingSafety(
                unsupportedFields.build(),
                sourceFilterPatterns(mappings.path("_source").path("includes")),
                sourceFilterPatterns(mappings.path("_source").path("excludes")));
        return parseType(properties, metaProperties, unsupportedAncestor, "", mappingSafety);
    }

    private static IndexMetadata.ObjectType mergeMappingSafety(IndexMetadata.ObjectType schema, List<IndexMetadata.ObjectType> otherSchemas)
    {
        List<Map<String, IndexMetadata.Field>> otherFieldsByName = otherSchemas.stream()
                .map(otherSchema -> otherSchema.fields().stream()
                        .collect(toImmutableMap(IndexMetadata.Field::name, Function.identity(), (first, _) -> first)))
                .collect(toImmutableList());
        ImmutableList.Builder<IndexMetadata.Field> fields = ImmutableList.builder();
        for (IndexMetadata.Field field : schema.fields()) {
            boolean supportsPredicates = field.supportsPredicates();
            List<IndexMetadata.Field> matchingFields = new ArrayList<>();
            for (Map<String, IndexMetadata.Field> otherFields : otherFieldsByName) {
                IndexMetadata.Field matchingField = otherFields.get(field.name());
                if (matchingField == null) {
                    supportsPredicates = false;
                    continue;
                }
                matchingFields.add(matchingField);
                boolean compatibleRepresentation = field.asRawJson() == matchingField.asRawJson()
                        && field.isArray() == matchingField.isArray();
                supportsPredicates &= compatibleRepresentation && matchingField.supportsPredicates();
            }

            IndexMetadata.Type type = field.type();
            if (field.type() instanceof IndexMetadata.ObjectType objectType) {
                List<IndexMetadata.ObjectType> matchingObjectTypes = matchingFields.stream()
                        .map(IndexMetadata.Field::type)
                        .filter(IndexMetadata.ObjectType.class::isInstance)
                        .map(IndexMetadata.ObjectType.class::cast)
                        .collect(toImmutableList());
                if (matchingObjectTypes.size() != otherSchemas.size()) {
                    supportsPredicates = false;
                }
                else {
                    type = mergeMappingSafety(objectType, matchingObjectTypes);
                }
                if (!supportsPredicates) {
                    type = disablePredicatePushdown((IndexMetadata.ObjectType) type);
                }
            }
            else {
                supportsPredicates &= matchingFields.size() == otherSchemas.size()
                        && matchingFields.stream().allMatch(matchingField -> matchingField.type().equals(field.type()));
            }
            fields.add(new IndexMetadata.Field(field.asRawJson(), field.isArray(), field.name(), type, supportsPredicates));
        }
        return new IndexMetadata.ObjectType(fields.build());
    }

    private static IndexMetadata.ObjectType disablePredicatePushdown(IndexMetadata.ObjectType type)
    {
        return new IndexMetadata.ObjectType(type.fields().stream()
                .map(field -> new IndexMetadata.Field(
                        field.asRawJson(),
                        field.isArray(),
                        field.name(),
                        field.type() instanceof IndexMetadata.ObjectType objectType ? disablePredicatePushdown(objectType) : field.type(),
                        false))
                .collect(toImmutableList()));
    }

    private IndexMetadata.ObjectType parseType(JsonNode properties, JsonNode metaProperties, boolean unsupportedAncestor, String parentPath, MappingSafety mappingSafety)
    {
        ImmutableList.Builder<IndexMetadata.Field> result = ImmutableList.builder();
        for (Entry<String, JsonNode> field : properties.properties()) {
            String name = field.getKey();
            JsonNode value = field.getValue();

            // default type is object
            String type = "object";
            if (value.has("type")) {
                type = value.get("type").asString();
            }
            String path = parentPath.isEmpty() ? name : parentPath + "." + name;
            JsonNode metaNode = nullSafeNode(metaProperties, name);
            boolean isArray = !metaNode.isNull() && metaNode.has("isArray") && metaNode.get("isArray").asBoolean(false);
            boolean asRawJson = !metaNode.isNull() && metaNode.has("asRawJson") && metaNode.get("asRawJson").asBoolean(false);
            boolean supportsPredicates = !unsupportedAncestor && !asRawJson && !isArray
                    && mappingSafety.supportsPushdown(path, type.equals("object") || type.equals("nested"))
                    && mappingSupportsPredicates(type, value);

            // While it is possible to handle isArray and asRawJson in the same column by creating a ARRAY(VARCHAR) type, we chose not to take
            // this route, as it will likely lead to confusion in dealing with array syntax in Trino and potentially nested array and other
            // syntax when parsing the raw json.
            if (isArray && asRawJson) {
                throw new TrinoException(
                        OPENSEARCH_INVALID_METADATA,
                        format("A column, (%s) cannot be declared as a Trino array and also be rendered as json.", name));
            }

            switch (type) {
                case "date" -> {
                    List<String> formats = ImmutableList.of();
                    if (value.has("format")) {
                        formats = Arrays.asList(value.get("format").asString().split("\\|\\|"));
                    }
                    result.add(new IndexMetadata.Field(asRawJson, isArray, name, new IndexMetadata.DateTimeType(formats), supportsPredicates));
                }
                case "scaled_float" -> result.add(new IndexMetadata.Field(
                        asRawJson,
                        isArray,
                        name,
                        new IndexMetadata.ScaledFloatType(value.get("scaling_factor").asDouble()),
                        supportsPredicates));
                case "nested", "object" -> {
                    if (value.has("properties")) {
                        // Fields of nested objects are indexed as separate documents, and fields of disabled objects are not indexed
                        boolean unsupportedChild = unsupportedAncestor
                                || type.equals("nested")
                                || !value.path("enabled").asBoolean(true)
                                || mappingSafety.unsupportedFields().contains(path);
                        result.add(new IndexMetadata.Field(
                                asRawJson,
                                isArray,
                                name,
                                parseType(value.get("properties"), metaNode, unsupportedChild, path, mappingSafety),
                                supportsPredicates));
                    }
                    else {
                        LOG.debug("Ignoring empty object field: %s", name);
                    }
                }
                default -> result.add(new IndexMetadata.Field(asRawJson, isArray, name, new IndexMetadata.PrimitiveType(type), supportsPredicates));
            }
        }

        return new IndexMetadata.ObjectType(result.build());
    }

    private static boolean mappingSupportsPredicates(String type, JsonNode mapping)
    {
        if (!mapping.path("index").asBoolean(true) && !mapping.path("doc_values").asBoolean(true)) {
            return false;
        }
        if (mapping.has("null_value") || mapping.path("ignore_malformed").asBoolean(false)) {
            return false;
        }
        if (!type.equals("keyword")) {
            return true;
        }
        return !mapping.has("ignore_above") && !mapping.has("normalizer");
    }

    private static List<Pattern> sourceFilterPatterns(JsonNode patterns)
    {
        if (patterns.isString()) {
            return ImmutableList.of(sourceFilterPattern(patterns.asString()));
        }
        ImmutableList.Builder<Pattern> result = ImmutableList.builder();
        for (JsonNode pattern : patterns) {
            result.add(sourceFilterPattern(pattern.asString()));
        }
        return result.build();
    }

    private static Pattern sourceFilterPattern(String pattern)
    {
        String regex = Arrays.stream(pattern.split("\\*", -1))
                .map(Pattern::quote)
                .collect(joining(".*"));
        // A source filter that matches an object also matches all of its descendants
        return Pattern.compile(regex + "(?:\\..*)?", Pattern.DOTALL);
    }

    private record MappingSafety(Set<String> unsupportedFields, List<Pattern> sourceIncludes, List<Pattern> sourceExcludes)
    {
        public boolean supportsPushdown(String path, boolean objectField)
        {
            return !unsupportedFields.contains(path)
                    && (objectField || ((sourceIncludes.isEmpty() || sourceIncludes.stream().anyMatch(pattern -> pattern.matcher(path).matches()))
                    && sourceExcludes.stream().noneMatch(pattern -> pattern.matcher(path).matches())));
        }
    }

    private static void collectCopyToTargets(JsonNode properties, ImmutableSet.Builder<String> targets)
    {
        for (JsonNode mapping : properties) {
            JsonNode copyTo = mapping.path("copy_to");
            if (copyTo.isString()) {
                targets.add(copyTo.asString());
            }
            else {
                copyTo.forEach(target -> targets.add(target.asString()));
            }
            collectCopyToTargets(mapping.path("properties"), targets);
            collectCopyToTargets(mapping.path("fields"), targets);
        }
    }

    private JsonNode nullSafeNode(JsonNode jsonNode, String name)
    {
        if (jsonNode == null || jsonNode.isNull() || jsonNode.get(name) == null) {
            return NullNode.getInstance();
        }
        return jsonNode.get(name);
    }

    public String executeQuery(String index, String query)
    {
        String path = format("/%s/_search", index);

        Response response;
        try {
            response = client.getLowLevelClient()
                    .performRequest(
                            "GET",
                            path,
                            ImmutableMap.of(),
                            new ByteArrayEntity(query.getBytes(UTF_8), APPLICATION_JSON),
                            new BasicHeader("Accept-Encoding", "application/json"));
        }
        catch (IOException e) {
            throw new TrinoException(OPENSEARCH_CONNECTION_ERROR, e);
        }

        String body;
        try {
            body = EntityUtils.toString(response.getEntity(), Integer.MAX_VALUE);
        }
        catch (Exception e) {
            throw new TrinoException(OPENSEARCH_INVALID_RESPONSE, e);
        }

        return body;
    }

    public SearchResponse beginSearch(String index, int shard, QueryBuilder query, Optional<List<String>> fields, List<String> documentFields, Optional<String> sort, OptionalLong limit)
    {
        checkArgument(limit.isEmpty() || limit.orElseThrow() >= 0, "limit must be non-negative");

        SearchSourceBuilder sourceBuilder = SearchSourceBuilder.searchSource()
                .query(query);

        boolean useScroll = limit.isEmpty() || limit.orElseThrow() > scrollSize;
        if (useScroll) {
            sourceBuilder.size(scrollSize);
        }
        else {
            // Safe to cast it to int because scrollSize is int.
            sourceBuilder.size(toIntExact(limit.orElseThrow()));
        }

        sort.ifPresent(sourceBuilder::sort);

        fields.ifPresent(values -> {
            if (values.isEmpty()) {
                sourceBuilder.fetchSource(false);
            }
            else {
                sourceBuilder.fetchSource(values.toArray(new String[0]), null);
            }
        });
        documentFields.forEach(sourceBuilder::docValueField);

        LOG.debug("Begin search: %s:%s, query: %s", index, shard, sourceBuilder);

        SearchRequest request = new SearchRequest(index)
                .searchType(QUERY_THEN_FETCH)
                .preference("_shards:" + shard)
                .source(sourceBuilder);
        if (useScroll) {
            request.scroll(TimeValue.timeValueMillis(scrollTimeout.toMillis()));
        }

        long start = System.nanoTime();
        try {
            return client.search(request);
        }
        catch (IOException e) {
            throw new TrinoException(OPENSEARCH_CONNECTION_ERROR, e);
        }
        catch (OpenSearchStatusException e) {
            Throwable[] suppressed = e.getSuppressed();
            if (suppressed.length > 0) {
                Throwable cause = suppressed[0];
                if (cause instanceof ResponseException responseException) {
                    throw propagate(responseException);
                }
            }

            throw new TrinoException(OPENSEARCH_CONNECTION_ERROR, e);
        }
        finally {
            searchStats.add(Duration.nanosSince(start));
        }
    }

    public SearchResponse nextPage(String scrollId)
    {
        LOG.debug("Next page: %s", scrollId);

        SearchScrollRequest request = new SearchScrollRequest(scrollId)
                .scroll(new TimeValue(scrollTimeout.toMillis()));

        long start = System.nanoTime();
        try {
            return client.searchScroll(request);
        }
        catch (IOException e) {
            throw new TrinoException(OPENSEARCH_CONNECTION_ERROR, e);
        }
        finally {
            nextPageStats.add(Duration.nanosSince(start));
        }
    }

    public long count(String index, int shard, QueryBuilder query)
    {
        SearchSourceBuilder sourceBuilder = SearchSourceBuilder.searchSource()
                .query(query);

        LOG.debug("Count: %s:%s, query: %s", index, shard, sourceBuilder);

        long start = System.nanoTime();
        try {
            Response response;
            try {
                response = client.getLowLevelClient()
                        .performRequest(
                                "GET",
                                format("/%s/_count?preference=_shards:%s", index, shard),
                                ImmutableMap.of(),
                                new StringEntity(sourceBuilder.toString(), APPLICATION_JSON),
                                new BasicHeader("Content-Type", "application/json"));
            }
            catch (ResponseException e) {
                throw propagate(e);
            }
            catch (IOException e) {
                throw new TrinoException(OPENSEARCH_CONNECTION_ERROR, e);
            }

            try {
                return COUNT_RESPONSE_CODEC.fromJson(response.getEntity().getContent())
                        .getCount();
            }
            catch (IOException e) {
                throw new TrinoException(OPENSEARCH_INVALID_RESPONSE, e);
            }
        }
        finally {
            countStats.add(Duration.nanosSince(start));
        }
    }

    public void clearScroll(String scrollId)
    {
        ClearScrollRequest request = new ClearScrollRequest();
        request.addScrollId(scrollId);
        try {
            client.clearScroll(request);
        }
        catch (IOException e) {
            throw new TrinoException(OPENSEARCH_CONNECTION_ERROR, e);
        }
    }

    @Managed
    @Nested
    public TimeStat getSearchStats()
    {
        return searchStats;
    }

    @Managed
    @Nested
    public TimeStat getNextPageStats()
    {
        return nextPageStats;
    }

    @Managed
    @Nested
    public TimeStat getCountStats()
    {
        return countStats;
    }

    @Managed
    @Nested
    public TimeStat getBackpressureStats()
    {
        return backpressureStats;
    }

    private <T> T doRequest(String path, ResponseHandler<T> handler)
    {
        checkArgument(path.startsWith("/"), "path must be an absolute path");

        Response response;
        try {
            response = client.getLowLevelClient()
                    .performRequest("GET", path);
        }
        catch (IOException e) {
            throw new TrinoException(OPENSEARCH_CONNECTION_ERROR, e);
        }

        try (InputStream stream = response.getEntity().getContent()) {
            return handler.process(stream);
        }
        catch (IOException | JacksonException e) {
            throw new TrinoException(OPENSEARCH_INVALID_RESPONSE, e);
        }
    }

    private static TrinoException propagate(ResponseException exception)
    {
        HttpEntity entity = exception.getResponse().getEntity();

        if (entity != null && entity.getContentType() != null) {
            try {
                JsonNode reason = JSON_MAPPER.readTree(entity.getContent()).path("error")
                        .path("root_cause")
                        .path(0)
                        .path("reason");

                if (!reason.isMissingNode()) {
                    throw new TrinoException(OPENSEARCH_QUERY_FAILURE, reason.asString(), exception);
                }
            }
            catch (IOException | JacksonException e) {
                TrinoException result = new TrinoException(OPENSEARCH_QUERY_FAILURE, exception);
                result.addSuppressed(e);
                throw result;
            }
        }

        throw new TrinoException(OPENSEARCH_QUERY_FAILURE, exception);
    }

    @VisibleForTesting
    static Optional<String> extractAddress(String address)
    {
        Matcher matcher = ADDRESS_PATTERN.matcher(address);

        if (!matcher.matches()) {
            return Optional.empty();
        }

        String cname = matcher.group("cname");
        String ip = matcher.group("ip");
        String port = matcher.group("port");

        if (cname != null) {
            return Optional.of(cname + ":" + port);
        }

        return Optional.of(ip + ":" + port);
    }

    private interface ResponseHandler<T>
    {
        T process(InputStream inputStream);
    }
}
