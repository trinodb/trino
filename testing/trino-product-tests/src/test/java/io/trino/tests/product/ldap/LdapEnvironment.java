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
package io.trino.tests.product.ldap;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.testing.TestingProperties;
import io.trino.testing.containers.environment.ProductTestEnvironment;
import io.trino.tests.product.utils.HostMappingDnsResolver;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.startupcheck.IsRunningStartupCheckStrategy;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import javax.naming.Context;
import javax.naming.NameAlreadyBoundException;
import javax.naming.NamingException;
import javax.naming.directory.Attribute;
import javax.naming.directory.Attributes;
import javax.naming.directory.BasicAttribute;
import javax.naming.directory.BasicAttributes;
import javax.naming.directory.DirContext;
import javax.naming.directory.InitialDirContext;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Stream;

import static io.trino.testing.containers.TrinoProductTestContainer.configureTrinoContainer;
import static java.lang.String.format;

/**
 * LDAP environment with referral-enabled OpenLDAP over LDAPS and a fallback file password authenticator.
 */
public class LdapEnvironment
        extends ProductTestEnvironment
{
    private static final String OPENLDAP_REFERRALS_IMAGE = "ghcr.io/trinodb/testing/almalinux9-oj17-openldap-referrals:" + TestingProperties.getDockerImagesVersion();
    private static final int LDAP_PORT = 389;
    private static final int LDAPS_PORT = 636;
    private static final int HTTPS_PORT = 8443;
    private static final String DEFAULT_TRINO_IMAGE = "trinodb/trino:latest";
    private static final String TRINO_IMAGE_PROPERTY = "trino.product-tests.image";

    private static final String DEFAULT_USER = "DefaultGroupUser";
    private static final String ORPHAN_USER = "OrphanUser";
    private static final String LDAP_PASSWORD = "LDAPPass123";
    private static final String ONLY_FILE_USER = "OnlyFileUser";
    private static final String FILE_USER_PASSWORD = "FILEPass123";
    private static final String ONLY_FILE_USER_PASSWORD = "secondFILEPass123";
    private static final String DEFAULT_USER_FILE_PASSWORD_HASH = "$2y$10$xA36wzOAnGWJmukr/zItyOrOyXPD6prgszOCN93MyFUpMAbGKcklm";
    private static final String ONLY_FILE_USER_PASSWORD_HASH = "$2y$10$002FmBq75Pos5V5esmi2k.86UpK6BbJRYHt9fpehdj1pJ6xZy5c1S";
    private static final String BASE_DN = "dc=trino,dc=testldap,dc=com";
    private static final String AMERICA_ORG_DN = "ou=America," + BASE_DN;
    private static final String ASIA_ORG_DN = "ou=Asia," + BASE_DN;

    private static final String CLI_CONTAINER_PATH = "/docker/trino-cli";
    // Path where certs are stored inside the Trino container
    private static final String TRINO_CERTS_DIR = "/etc/trino/certs";
    private static final String TRINO_HTTPS_CERT_RESOURCE = "oauth2/cert/trino.pem";
    private static final String TRINO_HTTPS_CERT_FILE = "trino-server.pem";
    private static final String TRINO_LDAP_CLIENT_CERT_FILE = "trino-client-for-ldap.pem";
    private static final String TRINO_TRUSTSTORE_RESOURCE = "oauth2/cert/truststore.jks";
    private static final String TRUSTSTORE_PASSWORD = "123456";
    private static final String TRINO_HOST = "trino";

    private Network network;
    private GenericContainer<?> ldapServer;
    private GenericContainer<?> trinoContainer;
    private Path truststorePath;
    private Path cliJarPath;
    private Path tempCertsDir;

    @Override
    public void start()
    {
        if (trinoContainer != null && trinoContainer.isRunning()) {
            return;
        }

        network = Network.newNetwork();

        // Start OpenLDAP server with both SSL and non-SSL ports
        ldapServer = new GenericContainer<>(DockerImageName.parse(OPENLDAP_REFERRALS_IMAGE))
                .withNetwork(network)
                .withNetworkAliases("ldapserver")
                .withExposedPorts(LDAP_PORT, LDAPS_PORT)
                .withStartupCheckStrategy(new IsRunningStartupCheckStrategy())
                .waitingFor(Wait.forLogMessage(".*success: slapd entered RUNNING state.*", 1))
                .withStartupTimeout(Duration.ofMinutes(5));
        ldapServer.start();

        // Extract certificates from LDAP container to host
        try {
            tempCertsDir = Files.createTempDirectory("ldap-certs-");
            generateLdapClientCertificate();
            extractCertFromContainer("openldap-certificate.pem");
            extractClasspathResource(TRINO_HTTPS_CERT_RESOURCE, TRINO_HTTPS_CERT_FILE);
            extractClasspathResource(TRINO_TRUSTSTORE_RESOURCE, "cacerts.jks");
            truststorePath = tempCertsDir.resolve("cacerts.jks");
        }
        catch (IOException e) {
            throw new RuntimeException("Failed to extract certificates from LDAP container", e);
        }

        // Create LDAP users and groups using the non-SSL port
        try {
            setupLdapUsersAndGroups();
        }
        catch (NamingException e) {
            throw new RuntimeException("Failed to setup LDAP users and groups", e);
        }

        // Find CLI jar for CLI tests
        cliJarPath = findCliJar();

        // Start Trino with HTTPS and LDAP authentication using the standard Trino image
        trinoContainer = configureTrinoContainer(new GenericContainer<>(DockerImageName.parse(getDefaultTrinoImage())))
                .withNetwork(network)
                .withNetworkAliases(TRINO_HOST)
                .withExposedPorts(HTTPS_PORT);

        // Copy certificates from the LDAP container into the Trino container.
        // Host bind mounts are brittle on Linux CI because the extracted temp directory may not be
        // readable by the Trino container user even when the files exist.
        copyCertToTrinoContainer(trinoContainer, "cacerts.jks");
        copyCertToTrinoContainer(trinoContainer, TRINO_HTTPS_CERT_FILE);
        copyCertToTrinoContainer(trinoContainer, TRINO_LDAP_CLIENT_CERT_FILE);
        copyCertToTrinoContainer(trinoContainer, "openldap-certificate.pem");

        // Copy CLI jar into container with executable permissions. Artifact downloads on CI do not
        // preserve the executable bit reliably, which breaks direct execution from bind mounts.
        if (cliJarPath != null) {
            trinoContainer.withCopyFileToContainer(MountableFile.forHostPath(cliJarPath, 0755), CLI_CONTAINER_PATH);
        }

        // Configure Trino for HTTPS, LDAPS, and file fallback authentication
        configureTrino(trinoContainer);

        // Wait for Trino to fully start including password authenticator loading
        // Using log message wait because the HTTPS endpoint (/v1/info) becomes available
        // before password authenticators are fully loaded
        trinoContainer.waitingFor(Wait.forLogMessage(".*SERVER STARTED.*", 1)
                .withStartupTimeout(Duration.ofMinutes(2)));

        trinoContainer.start();
    }

    private void configureTrino(GenericContainer<?> container)
    {
        container.withCopyToContainer(
                Transferable.of(getConfigProperties()),
                "/etc/trino/config.properties");

        container.withCopyToContainer(
                Transferable.of(getLdapPasswordAuthenticatorProperties()),
                "/etc/trino/password-authenticator.properties");

        container.withCopyToContainer(
                Transferable.of(
                        """
                        password-authenticator.name=file
                        file.password-file=etc/password.db
                        """),
                "/etc/trino/file-authenticator.properties");

        // bcrypt hashes for FILE_USER_PASSWORD and ONLY_FILE_USER_PASSWORD
        container.withCopyToContainer(
                Transferable.of(
                        """
                        %s:%s
                        %s:%s
                        """.formatted(
                                DEFAULT_USER,
                                DEFAULT_USER_FILE_PASSWORD_HASH,
                                ONLY_FILE_USER,
                                ONLY_FILE_USER_PASSWORD_HASH)),
                "/etc/trino/password.db");
    }

    private static String getDefaultTrinoImage()
    {
        return System.getProperty(TRINO_IMAGE_PROPERTY, DEFAULT_TRINO_IMAGE);
    }

    private static String getConfigProperties()
    {
        return """
               node.id=trino-coordinator
               node.environment=test
               coordinator=true
               node-scheduler.include-coordinator=true
               query.max-memory=1GB
               query.max-memory-per-node=1GB
               discovery.uri=http://localhost:8080
               http-server.http.port=8080
               http-server.https.port=8443
               http-server.https.enabled=true
               http-server.https.keystore.path=%s/%s
               http-server.authentication.type=PASSWORD
               password-authenticator.config-files=etc/password-authenticator.properties,etc/file-authenticator.properties
               internal-communication.shared-secret=internal-shared-secret
               catalog.management=dynamic
               """.formatted(TRINO_CERTS_DIR, TRINO_HTTPS_CERT_FILE);
    }

    private static String getLdapPasswordAuthenticatorProperties()
    {
        return """
               password-authenticator.name=ldap
               ldap.url=ldaps://ldapserver:636
               ldap.ssl.keystore.path=%s/%s
               ldap.ssl.truststore.path=%s/openldap-certificate.pem
               ldap.user-bind-pattern=uid=${USER},ou=America,dc=trino,dc=testldap,dc=com:uid=${USER},ou=Asia,dc=trino,dc=testldap,dc=com
               ldap.user-base-dn=ou=World,dc=trino,dc=testldap,dc=com
               ldap.ignore-referrals=false
               ldap.group-auth-pattern=(&(objectClass=inetOrgPerson)(uid=${USER})(memberof=cn=DefaultGroup,ou=America,dc=trino,dc=testldap,dc=com))
               """.formatted(TRINO_CERTS_DIR, TRINO_LDAP_CLIENT_CERT_FILE, TRINO_CERTS_DIR);
    }

    public String expectedWrongLdapPasswordMessage()
    {
        return "Authentication failed: Access Denied: Invalid credentials";
    }

    private void extractCertFromContainer(String certFileName)
            throws IOException
    {
        Path targetPath = tempCertsDir.resolve(certFileName);
        ldapServer.copyFileFromContainer("/etc/openldap/certs/" + certFileName, targetPath.toString());
    }

    private void generateLdapClientCertificate()
            throws IOException
    {
        // TODO: Burn this into the LDAP test image once the JUnit product-test migration settles.
        String command =
                """
                set -euo pipefail
                tmpdir=$(mktemp -d)
                openssl req -new -newkey rsa:4096 -nodes \
                    -keyout "$tmpdir/client.key" \
                    -out "$tmpdir/client.csr" \
                    -subj "/CN=trino/OU=TEST/O=TRINO/L=Chennai/ST=TN/C=IN"
                cert="/tmp/%s"
                signed_cert="$tmpdir/client.crt"
                openssl x509 -req -sha256 \
                    -in "$tmpdir/client.csr" \
                    -CA /etc/openldap/certs/openldap-certificate.pem \
                    -CAkey /etc/openldap/certs/private.pem \
                    -CAcreateserial \
                    -CAserial "$tmpdir/client.srl" \
                    -out "$signed_cert" \
                    -days 36500
                cat "$tmpdir/client.key" "$signed_cert" > "$cert"
                rm -rf "$tmpdir"
                """.formatted(TRINO_LDAP_CLIENT_CERT_FILE);
        try {
            ExecResult result = ldapServer.execInContainer("sh", "-lc", command);
            if (result.getExitCode() != 0) {
                throw new IOException("Failed to generate LDAP client certificate: " + result.getStderr());
            }
        }
        catch (IOException e) {
            throw e;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while generating LDAP client certificate", e);
        }

        ldapServer.copyFileFromContainer("/tmp/" + TRINO_LDAP_CLIENT_CERT_FILE, tempCertsDir.resolve(TRINO_LDAP_CLIENT_CERT_FILE).toString());
    }

    private void extractClasspathResource(String resourcePath, String outputFileName)
            throws IOException
    {
        try (var input = getClass().getClassLoader().getResourceAsStream(resourcePath)) {
            if (input == null) {
                throw new IOException("Resource not found: " + resourcePath);
            }
            Files.copy(input, tempCertsDir.resolve(outputFileName));
        }
    }

    private void copyCertToTrinoContainer(GenericContainer<?> container, String certFileName)
    {
        container.withCopyFileToContainer(
                MountableFile.forHostPath(tempCertsDir.resolve(certFileName)),
                TRINO_CERTS_DIR + "/" + certFileName);
    }

    @SuppressWarnings("BanJNDI")
    private void setupLdapUsersAndGroups()
            throws NamingException
    {
        DirContext context = createLdapContext();
        try {
            // Create organizations
            createOrganization(context, "America", BASE_DN);
            createOrganization(context, "Asia", BASE_DN);

            // Create users in Asia org (default)
            createUser(context, DEFAULT_USER, ASIA_ORG_DN, LDAP_PASSWORD);
            createUser(context, ORPHAN_USER, ASIA_ORG_DN, LDAP_PASSWORD);

            // Create authorized group containing only DEFAULT_USER
            createGroup(context, "DefaultGroup", AMERICA_ORG_DN, "uid=" + DEFAULT_USER + "," + ASIA_ORG_DN);
        }
        finally {
            context.close();
        }
    }

    @SuppressWarnings("BanJNDI")
    private DirContext createLdapContext()
    {
        String ldapUrl = format("ldap://%s:%d", ldapServer.getHost(), ldapServer.getMappedPort(LDAP_PORT));
        Map<String, String> environment = ImmutableMap.<String, String>builder()
                .put(Context.INITIAL_CONTEXT_FACTORY, "com.sun.jndi.ldap.LdapCtxFactory")
                .put(Context.PROVIDER_URL, ldapUrl)
                .put(Context.SECURITY_AUTHENTICATION, "simple")
                .put(Context.SECURITY_PRINCIPAL, "cn=admin," + BASE_DN)
                .put(Context.SECURITY_CREDENTIALS, "admin")
                .buildOrThrow();
        try {
            Properties properties = new Properties();
            properties.putAll(environment);
            return new InitialDirContext(properties);
        }
        catch (NamingException e) {
            throw new RuntimeException("Connection to LDAP server failed", e);
        }
    }

    @SuppressWarnings("BanJNDI")
    private void createOrganization(DirContext context, String name, String baseDn)
            throws NamingException
    {
        Attributes attrs = new BasicAttributes();
        Attribute objectClass = new BasicAttribute("objectClass");
        objectClass.add("top");
        objectClass.add("organizationalUnit");
        attrs.put(objectClass);
        attrs.put("ou", name);
        try {
            context.createSubcontext("ou=" + name + "," + baseDn, attrs);
        }
        catch (NameAlreadyBoundException _) {
            // Organization already exists in the LDAP directory - ignore
        }
    }

    @SuppressWarnings("BanJNDI")
    private void createUser(DirContext context, String userName, String orgDn, String password)
            throws NamingException
    {
        Attributes attrs = new BasicAttributes();
        Attribute objectClass = new BasicAttribute("objectClass");
        objectClass.add("person");
        objectClass.add("inetOrgPerson");
        attrs.put(objectClass);
        attrs.put("cn", userName);
        attrs.put("sn", userName);
        attrs.put("userPassword", password);
        try {
            context.createSubcontext("uid=" + userName + "," + orgDn, attrs);
        }
        catch (NameAlreadyBoundException _) {
            // User already exists in the LDAP directory - ignore
        }
    }

    @SuppressWarnings("BanJNDI")
    private String createGroup(DirContext context, String groupName, String orgDn, String initialMemberDn)
            throws NamingException
    {
        String groupDn = "cn=" + groupName + "," + orgDn;
        Attributes attrs = new BasicAttributes();
        Attribute objectClass = new BasicAttribute("objectClass");
        objectClass.add("groupOfNames");
        attrs.put(objectClass);
        attrs.put("cn", groupName);
        attrs.put("member", initialMemberDn);
        try {
            context.createSubcontext(groupDn, attrs);
        }
        catch (NameAlreadyBoundException _) {
            // Group already exists in the LDAP directory - ignore
        }
        return groupDn;
    }

    // ==================== ProductTestEnvironment Methods ====================

    @Override
    public Connection createTrinoConnection()
            throws SQLException
    {
        return createStrictJdbcConnection(getDefaultUser(), getDefaultPassword());
    }

    /**
     * Creates a JDBC connection to Trino using LDAP authentication.
     */
    @Override
    public Connection createTrinoConnection(String user)
    {
        throw new UnsupportedOperationException("LDAP connections require both user and password; use createTrinoConnection(String, String)");
    }

    public Connection createTrinoConnection(String user, String password)
            throws SQLException
    {
        return createStrictJdbcConnection(user, password);
    }

    private Connection createStrictJdbcConnection(String user, String password)
            throws SQLException
    {
        String url = format(
                "jdbc:trino://%s:%d?SSL=true&SSLTrustStorePath=%s&SSLTrustStorePassword=%s",
                getTrinoHostName(),
                trinoContainer.getMappedPort(HTTPS_PORT),
                getTruststorePath(),
                getTruststorePassword());

        Properties properties = new Properties();
        properties.setProperty("user", user);
        if (password != null) {
            properties.setProperty("password", password);
        }
        properties.setProperty("dnsResolver", HostMappingDnsResolver.class.getName());
        properties.setProperty("dnsResolverContext", "%s=%s".formatted(
                getTrinoHostName(), trinoContainer.getHost()));

        return DriverManager.getConnection(url, properties);
    }

    @Override
    public String getTrinoJdbcUrl()
    {
        return trinoContainer != null
                ? format("jdbc:trino://%s:%d", trinoContainer.getHost(), trinoContainer.getMappedPort(HTTPS_PORT))
                : null;
    }

    @Override
    public boolean isRunning()
    {
        return trinoContainer != null && trinoContainer.isRunning();
    }

    @Override
    protected void doClose()
    {
        if (truststorePath != null) {
            truststorePath = null;
        }
        if (trinoContainer != null) {
            trinoContainer.close();
            trinoContainer = null;
        }
        if (ldapServer != null) {
            ldapServer.close();
            ldapServer = null;
        }
        if (network != null) {
            network.close();
            network = null;
        }
        if (tempCertsDir != null) {
            try {
                // Clean up temp cert files
                try (Stream<Path> stream = Files.walk(tempCertsDir)) {
                    stream.sorted(Comparator.reverseOrder())
                            .forEach(path -> {
                                try {
                                    Files.deleteIfExists(path);
                                }
                                catch (IOException e) {
                                    // Ignore cleanup errors
                                }
                            });
                }
            }
            catch (IOException e) {
                // Ignore cleanup errors
            }
            tempCertsDir = null;
        }
    }

    // ==================== CLI Execution Methods ====================

    /**
     * Executes a CLI command with the given user credentials.
     */
    public ExecResult executeCli(String user, String password, String... args)
            throws IOException, InterruptedException
    {
        List<String> command = new ArrayList<>();
        command.add(CLI_CONTAINER_PATH);
        command.add("--server");
        command.add(format("https://%s:%d", getTrinoHostName(), HTTPS_PORT));
        command.add("--truststore-path");
        command.add(TRINO_CERTS_DIR + "/cacerts.jks");
        command.add("--truststore-password");
        command.add(TRUSTSTORE_PASSWORD);
        command.add("--user");
        command.add(user);
        command.add("--password");

        for (String arg : args) {
            command.add(arg);
        }

        // Set TRINO_PASSWORD environment variable via bash
        // Use escapeForBash for the password value (wraps in single quotes)
        return trinoContainer.execInContainer(
                ImmutableList.<String>builder()
                        .add("/bin/bash", "-c")
                        .add("TRINO_PASSWORD=" + escapeForBash(password) + " " + String.join(" ", escapeCommand(command)))
                        .build()
                        .toArray(new String[0]));
    }

    private List<String> escapeCommand(List<String> command)
    {
        return command.stream()
                .map(this::escapeForBash)
                .toList();
    }

    private String escapeForBash(String value)
    {
        return "'" + value.replace("'", "'\\''") + "'";
    }

    private static Path findCliJar()
    {
        String version = TestingProperties.getProjectVersion();
        Path projectRoot = findProjectRoot();
        if (projectRoot == null) {
            return null;
        }
        Path cliJar = projectRoot.resolve("client/trino-cli/target/trino-cli-" + version + "-executable.jar");
        if (Files.exists(cliJar)) {
            return cliJar;
        }
        // Fallback for local layouts where only the plain jar is available.
        Path plainCliJar = projectRoot.resolve("client/trino-cli/target/trino-cli-" + version + ".jar");
        if (Files.exists(plainCliJar)) {
            return plainCliJar;
        }
        return null;
    }

    private static Path findProjectRoot()
    {
        Path current = Path.of(System.getProperty("user.dir")).toAbsolutePath();
        while (current != null) {
            Path clientDir = current.resolve("client");
            Path cliPom = clientDir.resolve("trino-cli/pom.xml");
            if (Files.exists(cliPom)) {
                return current;
            }
            current = current.getParent();
        }
        return null;
    }

    // ==================== Getter Methods ====================

    public String getTrinoHostName()
    {
        return TRINO_HOST;
    }

    public String getTruststorePath()
    {
        return truststorePath.toAbsolutePath().toString();
    }

    public String getTruststorePassword()
    {
        return TRUSTSTORE_PASSWORD;
    }

    public String getDefaultUser()
    {
        return DEFAULT_USER;
    }

    public String getDefaultPassword()
    {
        return LDAP_PASSWORD;
    }

    public String getOrphanUser()
    {
        return ORPHAN_USER;
    }

    public String getFileUserPassword()
    {
        return FILE_USER_PASSWORD;
    }

    public String getOnlyFileUser()
    {
        return ONLY_FILE_USER;
    }

    public String getOnlyFileUserPassword()
    {
        return ONLY_FILE_USER_PASSWORD;
    }
}
