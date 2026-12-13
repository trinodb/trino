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
package io.trino.tests.product.hive;

import io.trino.testing.containers.HadoopContainer;
import io.trino.testing.containers.KerberosContainer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Multi-catalog Kerberos impersonation environment testing HDFS+HMS keytab,
 * HDFS-only keytab, credential cache, and cross-realm keytab catalogs in one cluster.
 */
public class HiveKerberosMultiImpersonationEnvironment
        extends HiveKerberosImpersonationEnvironment
{
    private static final String OTHER_HDFS_KEYTAB = "/etc/trino/hdfs-other.keytab";
    private static final String OTHER_HIVE_KEYTAB = "/etc/trino/hive-other.keytab";
    private static final String KDC_OTHER_HDFS_KEYTAB = "/keytabs/hdfs-other.keytab";
    private static final String KDC_OTHER_HIVE_KEYTAB = "/keytabs/hive-other.keytab";
    private static final String OTHER_REALM_AUTH_TO_LOCAL = "RULE:[2:$1@$0](.*@OTHER.TRINO.TEST)s/@.*// DEFAULT";

    public List<String> getImpersonationCatalogs()
    {
        return List.of("hive", "hive_hdfs_only", "hive_ccache", "hive_cross_realm");
    }

    @Override
    protected List<PrincipalSpec> getAdditionalPrincipals()
    {
        return List.of(
                new PrincipalSpec(HDFS_PRINCIPAL, KDC_OTHER_HDFS_KEYTAB, true),
                new PrincipalSpec(HIVE_PRINCIPAL, KDC_OTHER_HIVE_KEYTAB, true));
    }

    @Override
    protected void writeAdditionalKeytabs(Path keytabDir)
            throws IOException
    {
        writeKeytab(keytabDir, "hdfs-other.keytab", KDC_OTHER_HDFS_KEYTAB);
        writeKeytab(keytabDir, "hive-other.keytab", KDC_OTHER_HIVE_KEYTAB);
    }

    @Override
    protected void writeCredentialCaches(Path keytabDir)
            throws IOException
    {
        String principal = TRINO_PRINCIPAL + "@" + kdc.getRealm();
        byte[] credentialCache = kdc.createCredentialCache(principal, KDC_TRINO_KEYTAB_PATH);
        Path credentialCachePath = keytabDir.resolve("trino-krbcc");
        Files.write(credentialCachePath, credentialCache);
        credentialCachePath.toFile().setReadable(true, false);
    }

    @Override
    protected Map<String, String> getAdditionalTrinoKeytabs()
    {
        return Map.of(
                "hdfs-other.keytab", OTHER_HDFS_KEYTAB,
                "hive-other.keytab", OTHER_HIVE_KEYTAB);
    }

    @Override
    protected Map<String, String> getCoreSiteProperties()
    {
        Map<String, String> properties = new LinkedHashMap<>(super.getCoreSiteProperties());
        properties.put("hadoop.proxyuser.hdfs.hosts", "*");
        properties.put("hadoop.proxyuser.hdfs.groups", "*");
        properties.put("hadoop.proxyuser.hdfs.users", "*");
        // Shared across catalogs in this consolidated environment; rule ends in DEFAULT so same-realm principals are unchanged.
        properties.put("hadoop.security.auth_to_local", OTHER_REALM_AUTH_TO_LOCAL);
        return Map.copyOf(properties);
    }

    @Override
    protected Map<String, String> getHdfsClientSiteProperties()
    {
        return Map.of("hadoop.security.auth_to_local", OTHER_REALM_AUTH_TO_LOCAL);
    }

    @Override
    protected Map<String, Map<String, String>> getAdditionalCatalogs()
    {
        String realm = kdc.getRealm();
        String metastoreUri = "thrift://" + HadoopContainer.HOST_NAME + ":" + HadoopContainer.HIVE_METASTORE_PORT;
        String servicePrincipal = HIVE_PRINCIPAL + "@" + realm;
        String trinoPrincipal = TRINO_PRINCIPAL + "@" + realm;

        Map<String, String> hdfsOnlyCatalog = HiveCatalogPropertiesBuilder.hiveCatalog(metastoreUri)
                .withHadoopFileSystem()
                .withPartitionProcedures()
                .withCommonProperties()
                .put("hive.metastore.authentication.type", "KERBEROS")
                .put("hive.metastore.service.principal", servicePrincipal)
                .put("hive.metastore.client.principal", trinoPrincipal)
                .put("hive.metastore.client.keytab", TRINO_KEYTAB)
                .put("hive.hdfs.authentication.type", "KERBEROS")
                .put("hive.hdfs.impersonation.enabled", "true")
                .put("hive.hdfs.trino.principal", trinoPrincipal)
                .put("hive.hdfs.trino.keytab", TRINO_KEYTAB)
                .put("hive.security", "sql-standard")
                .put("hive.non-managed-table-writes-enabled", "true")
                .build();

        Map<String, String> ccacheCatalog = HiveCatalogPropertiesBuilder.hiveCatalog(metastoreUri)
                .withHadoopFileSystem()
                .withPartitionProcedures()
                .withCommonProperties()
                .put("hive.metastore.authentication.type", "KERBEROS")
                .put("hive.metastore.service.principal", servicePrincipal)
                .put("hive.metastore.client.principal", trinoPrincipal)
                .put("hive.metastore.client.credential-cache.location", TRINO_CREDENTIAL_CACHE)
                .put("hive.metastore.thrift.impersonation.enabled", "true")
                .put("hive.hdfs.authentication.type", "KERBEROS")
                .put("hive.hdfs.impersonation.enabled", "true")
                .put("hive.hdfs.trino.principal", trinoPrincipal)
                .put("hive.hdfs.trino.credential-cache.location", TRINO_CREDENTIAL_CACHE)
                .put("hive.security", "sql-standard")
                .put("hive.non-managed-table-writes-enabled", "true")
                .build();

        Map<String, String> crossRealmCatalog = HiveCatalogPropertiesBuilder.hiveCatalog(metastoreUri)
                .withHadoopFileSystem()
                .withPartitionProcedures()
                .withCommonProperties()
                .put("hive.metastore.authentication.type", "KERBEROS")
                .put("hive.metastore.service.principal", servicePrincipal)
                .put("hive.metastore.client.principal", HIVE_PRINCIPAL + "@" + KerberosContainer.OTHER_REALM)
                .put("hive.metastore.client.keytab", OTHER_HIVE_KEYTAB)
                .put("hive.hdfs.authentication.type", "KERBEROS")
                .put("hive.hdfs.impersonation.enabled", "true")
                .put("hive.hdfs.trino.principal", HDFS_PRINCIPAL + "@" + KerberosContainer.OTHER_REALM)
                .put("hive.hdfs.trino.keytab", OTHER_HDFS_KEYTAB)
                .put("hive.non-managed-table-writes-enabled", "true")
                .build();

        Map<String, Map<String, String>> catalogs = new LinkedHashMap<>(super.getAdditionalCatalogs());
        catalogs.put("hive_hdfs_only", hdfsOnlyCatalog);
        catalogs.put("hive_ccache", ccacheCatalog);
        catalogs.put("hive_cross_realm", crossRealmCatalog);
        return Map.copyOf(catalogs);
    }
}
