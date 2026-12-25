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
package io.trino.plugin.salesforce;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.log.Logger;
import io.trino.plugin.base.util.Closables;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.testing.DistributedQueryRunner;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.testing.TestingSession.testSessionBuilder;

public final class SalesforceQueryRunner
{
    static final int WIDE_COLUMNS = 400;

    private SalesforceQueryRunner() {}

    /// A query runner with one catalog for each entry of the map, and the `tpch` catalog
    public static DistributedQueryRunner createQueryRunner(Map<String, Map<String, String>> catalogs)
            throws Exception
    {
        return createQueryRunner(catalogs, ImmutableMap.of());
    }

    /// As [#createQueryRunner(Map)], with extra coordinator properties, for example to serve the Web UI.
    public static DistributedQueryRunner createQueryRunner(Map<String, Map<String, String>> catalogs, Map<String, String> coordinatorProperties)
            throws Exception
    {
        DistributedQueryRunner.Builder<?> builder = DistributedQueryRunner.builder(testSessionBuilder()
                .setCatalog("salesforce")
                .setSchema("default")
                .build());
        coordinatorProperties.forEach(builder::addCoordinatorProperty);
        DistributedQueryRunner queryRunner = builder.build();
        try {
            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch");
            queryRunner.installPlugin(new SalesforcePlugin());
            for (Map.Entry<String, Map<String, String>> catalog : catalogs.entrySet()) {
                queryRunner.createCatalog(catalog.getKey(), "salesforce", catalog.getValue());
            }
            return queryRunner;
        }
        catch (Throwable e) {
            Closables.closeAllSuppress(e, queryRunner);
            throw e;
        }
    }

    public static SalesforceField field(String name, String type, boolean filterable, boolean sortable, boolean groupable, boolean aggregatable)
    {
        return new SalesforceField(name, name + " label", type, !name.equals("Id"), filterable, sortable, groupable, aggregatable, ImmutableList.of(), null);
    }

    public static void addTestObjects(TestingSalesforceServer server)
    {
        server.addObject(new SalesforceObject("Account", "Account", true, ImmutableList.of(
                field("Id", "id", true, true, true, true),
                field("Name", "string", true, true, true, true),
                field("Industry", "picklist", true, true, true, true),
                field("AnnualRevenue", "currency", true, true, false, true),
                field("NumberOfEmployees", "int", true, true, false, true),
                field("Active__c", "boolean", true, true, true, false),
                field("CreatedDate", "datetime", true, true, false, true),
                field("LastActivityDate", "date", true, true, true, true),
                new SalesforceField("OwnerId", "Owner ID", "reference", false, true, true, true, true, ImmutableList.of("User"), "Owner"),
                field("BillingAddress", "address", false, false, false, false),
                field("Score__c", "double", true, true, false, true),
                field("Rating__c", "double", true, true, false, true),
                field("Description", "textarea", false, false, false, false),
                field("Photo", "base64", false, false, false, false))));
        server.addObject(new SalesforceObject("Invoice__c", "Invoice", true, ImmutableList.of(
                field("Id", "id", true, true, true, true),
                field("Amount__c", "double", true, true, false, true))));
        server.addObject(new SalesforceObject("ns__Managed__c", "Managed", true, ImmutableList.of(
                field("Id", "id", true, true, true, true))));
        // more columns than fit in a request header of 8 kB
        server.addObject(new SalesforceObject("Wide__c", "Wide", true, IntStream.range(0, WIDE_COLUMNS)
                .mapToObj(i -> field("Column_With_A_Long_Name_%03d__c".formatted(i), "string", true, true, true, true))
                .collect(toImmutableList())));
        // Salesforce counts the records of such an object with COUNT() only
        server.addObject(new SalesforceObject("FlowView", "Flow View", true, ImmutableList.of(
                field("Id", "id", true, true, true, false),
                field("IsActive", "boolean", true, true, true, false),
                field("Size", "long", true, true, true, true))));
        server.addObject(new SalesforceObject("Hidden", "Hidden", false, ImmutableList.of()));
    }

    /// Starts Trino with the catalog `salesforce` for a real organization, configured with the
    /// environment variables SALESFORCE_INSTANCE_URL, SALESFORCE_CLIENT_ID and SALESFORCE_CLIENT_SECRET.
    public static void main(String[] args)
            throws Exception
    {
        DistributedQueryRunner queryRunner = createQueryRunner(
                ImmutableMap.of("salesforce", ImmutableMap.of(
                        "salesforce.instance-url", System.getenv("SALESFORCE_INSTANCE_URL"),
                        "salesforce.client-id", System.getenv("SALESFORCE_CLIENT_ID"),
                        "salesforce.client-secret", System.getenv("SALESFORCE_CLIENT_SECRET"))),
                ImmutableMap.of(
                        "http-server.http.port", "8080",
                        "web-ui.authentication.type", "fixed",
                        "web-ui.user", "webapp-user"));
        Logger log = Logger.get(SalesforceQueryRunner.class);
        log.info("======== SERVER STARTED ========");
        log.info("\n====\n%s\n====", queryRunner.getCoordinator().getBaseUrl());
        log.info("Tables: %s", List.copyOf(queryRunner.execute("SHOW TABLES").getOnlyColumnAsSet()).size());
    }
}
