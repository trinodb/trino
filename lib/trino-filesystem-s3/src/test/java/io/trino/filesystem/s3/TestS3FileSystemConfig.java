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
package io.trino.filesystem.s3;

import com.google.common.collect.ImmutableMap;
import com.google.common.net.HostAndPort;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.filesystem.s3.S3FileSystemConfig.ObjectCannedAcl;
import io.trino.filesystem.s3.S3FileSystemConfig.S3AuthType;
import io.trino.filesystem.s3.S3FileSystemConfig.S3ChecksumAlgorithm;
import io.trino.filesystem.s3.S3FileSystemConfig.S3SseType;
import io.trino.filesystem.s3.S3FileSystemConfig.StorageClassType;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.filesystem.s3.S3FileSystemConfig.RetryMode.LEGACY;
import static io.trino.filesystem.s3.S3FileSystemConfig.RetryMode.STANDARD;
import static io.trino.filesystem.s3.S3FileSystemConfig.SignerType.Aws4Signer;
import static io.trino.filesystem.s3.S3FileSystemConfig.StorageClassType.STANDARD_IA;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MINUTES;

public class TestS3FileSystemConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(S3FileSystemConfig.class)
                .setAwsAccessKey(null)
                .setAwsSecretKey(null)
                .setEndpoint(null)
                .setRegion(null)
                .setPathStyleAccess(false)
                .setExpectContinueEnabled(true)
                .setChunkedEncodingEnabled(true)
                .setIamRole(null)
                .setRoleSessionName("trino-filesystem")
                .setRoleSessionDuration(new Duration(1, HOURS))
                .setPresignedUriLifetimeValidationEnabled(false)
                .setExternalId(null)
                .setStsEndpoint(null)
                .setStsRegion(null)
                .setStorageClass(StorageClassType.STANDARD)
                .setSignerType(null)
                .setCannedAcl(ObjectCannedAcl.NONE)
                .setChecksumAlgorithm(S3ChecksumAlgorithm.DEFAULT)
                .setSseType(S3SseType.NONE)
                .setRetryMode(LEGACY)
                .setMaxErrorRetries(20)
                .setSseKmsKeyId(null)
                .setAuthType(S3AuthType.DEFAULT)
                .setSseCustomerKey(null)
                .setStreamingPartSize(DataSize.of(32, MEGABYTE))
                .setStreamingMaxConcurrentUploads(2)
                .setRequesterPays(false)
                .setMaxConnections(500)
                .setConnectionTtl(null)
                .setConnectionMaxIdleTime(null)
                .setSocketConnectTimeout(null)
                .setSocketTimeout(null)
                .setTcpKeepAlive(false)
                .setHttpProxy(null)
                .setHttpProxySecure(false)
                .setNonProxyHosts(null)
                .setHttpProxyUsername(null)
                .setHttpProxyPassword(null)
                .setHttpProxyPreemptiveBasicProxyAuth(false)
                .setCrossRegionAccessEnabled(false)
                .setApplicationId("Trino")
                .setLakeFormationAccessGrantsEnabled(false)
                .setLakeFormationAccessGrantsFallbackEnabled(true));
    }

    private static void addCommonProperties(ImmutableMap.Builder<String, String> builder)
    {
        builder.put("s3.endpoint", "endpoint.example.com")
                .put("s3.region", "eu-central-1")
                .put("s3.path-style-access", "true")
                .put("s3.expect-continue-enabled", "false")
                .put("s3.chunked-encoding-enabled", "false")
                .put("s3.role-session-name", "mysession")
                .put("s3.role-session-duration", "90m")
                .put("s3.storage-class", "STANDARD_IA")
                .put("s3.signer-type", "Aws4Signer")
                .put("s3.canned-acl", "BUCKET_OWNER_FULL_CONTROL")
                .put("s3.checksum-algorithm", "CRC32C")
                .put("s3.retry-mode", "STANDARD")
                .put("s3.max-error-retries", "12")
                .put("s3.sse.type", "KMS")
                .put("s3.sse.kms-key-id", "mykey")
                .put("s3.sse.customer-key", "customerKey")
                .put("s3.streaming.part-size", "42MB")
                .put("s3.streaming.max-concurrent-uploads", "4")
                .put("s3.requester-pays", "true")
                .put("s3.max-connections", "42")
                .put("s3.connection-ttl", "1m")
                .put("s3.connection-max-idle-time", "2m")
                .put("s3.socket-connect-timeout", "3m")
                .put("s3.socket-timeout", "4m")
                .put("s3.tcp-keep-alive", "true")
                .put("s3.http-proxy", "localhost:8888")
                .put("s3.http-proxy.secure", "true")
                .put("s3.http-proxy.non-proxy-hosts", "test1,test2,test3")
                .put("s3.http-proxy.username", "test")
                .put("s3.http-proxy.password", "test")
                .put("s3.http-proxy.preemptive-basic-auth", "true")
                .put("s3.application-id", "application id")
                .put("s3.cross-region-access", "true")
                .put("s3.lake-formation-access-grants.enabled", "true")
                .put("s3.lake-formation-access-grants.enable-fallback", "false");
    }

    private static S3FileSystemConfig setCommonConfig(S3FileSystemConfig config)
    {
        return config
                .setEndpoint("endpoint.example.com")
                .setRegion("eu-central-1")
                .setPathStyleAccess(true)
                .setExpectContinueEnabled(false)
                .setChunkedEncodingEnabled(false)
                .setRoleSessionName("mysession")
                .setRoleSessionDuration(new Duration(90, MINUTES))
                .setStorageClass(STANDARD_IA)
                .setSignerType(Aws4Signer)
                .setCannedAcl(ObjectCannedAcl.BUCKET_OWNER_FULL_CONTROL)
                .setChecksumAlgorithm(S3ChecksumAlgorithm.CRC32C)
                .setStreamingPartSize(DataSize.of(42, MEGABYTE))
                .setStreamingMaxConcurrentUploads(4)
                .setRetryMode(STANDARD)
                .setMaxErrorRetries(12)
                .setSseType(S3SseType.KMS)
                .setSseKmsKeyId("mykey")
                .setSseCustomerKey("customerKey")
                .setRequesterPays(true)
                .setMaxConnections(42)
                .setConnectionTtl(new Duration(1, MINUTES))
                .setConnectionMaxIdleTime(new Duration(2, MINUTES))
                .setSocketConnectTimeout(new Duration(3, MINUTES))
                .setSocketTimeout(new Duration(4, MINUTES))
                .setTcpKeepAlive(true)
                .setHttpProxy(HostAndPort.fromParts("localhost", 8888))
                .setHttpProxySecure(true)
                .setNonProxyHosts("test1, test2, test3")
                .setHttpProxyUsername("test")
                .setHttpProxyPassword("test")
                .setHttpProxyPreemptiveBasicProxyAuth(true)
                .setCrossRegionAccessEnabled(true)
                .setApplicationId("application id")
                .setLakeFormationAccessGrantsEnabled(true)
                .setLakeFormationAccessGrantsFallbackEnabled(false);
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        ImmutableMap.Builder<String, String> builder = ImmutableMap.<String, String>builder()
                .put("s3.auth-type", "IAM_ROLE")
                .put("s3.aws-access-key", "abc123")
                .put("s3.aws-secret-key", "secret")
                .put("s3.iam-role", "myrole")
                .put("s3.external-id", "myid")
                .put("s3.sts.endpoint", "sts.example.com")
                .put("s3.sts.region", "us-west-2")
                .put("s3.presigned-uri.lifetime-validation.enabled", "true");
        addCommonProperties(builder);
        Map<String, String> properties = builder.buildOrThrow();

        S3FileSystemConfig expected = setCommonConfig(new S3FileSystemConfig()
                .setAuthType(S3AuthType.IAM_ROLE)
                .setPresignedUriLifetimeValidationEnabled(true)
                .setAwsAccessKey("abc123")
                .setAwsSecretKey("secret")
                .setIamRole("myrole")
                .setExternalId("myid")
                .setStsEndpoint("sts.example.com")
                .setStsRegion("us-west-2"));

        assertFullMapping(properties, expected);
    }

    @Test
    public void testAnonymousAuthTypeMapping()
    {
        ImmutableMap.Builder<String, String> builder = ImmutableMap.<String, String>builder()
                .put("s3.auth-type", "ANONYMOUS");
        addCommonProperties(builder);
        Map<String, String> properties = builder.buildOrThrow();

        S3FileSystemConfig expected = setCommonConfig(new S3FileSystemConfig()
                .setAuthType(S3AuthType.ANONYMOUS));

        assertFullMapping(properties, expected, Set.of(
                "s3.aws-access-key",
                "s3.aws-secret-key",
                "s3.iam-role",
                "s3.external-id",
                "s3.sts.endpoint",
                "s3.sts.region",
                "s3.presigned-uri.lifetime-validation.enabled"));
    }

    @Test
    public void testSSEWithCustomerKeyValidation()
    {
        assertFailsValidation(new S3FileSystemConfig()
                        .setSseType(S3SseType.CUSTOMER),
                "sseWithCustomerKeyConfigValid",
                "s3.sse.customer-key has to be set for server-side encryption with customer-provided key",
                AssertTrue.class);
    }

    private static final String CREDENTIAL_FREE_MESSAGE = "s3.auth-type=ANONYMOUS and s3.auth-type=WEB_IDENTITY cannot be used with other authentication properties (s3.aws-access-key, s3.aws-secret-key, s3.external-id, s3.sts.endpoint, s3.sts.region)";
    private static final String IAM_ROLE_MESSAGE = "s3.iam-role must be set when, and only when, s3.auth-type=IAM_ROLE";

    @Test
    public void testAnonymousAuthTypeWithAccessKey()
    {
        assertFailsValidation(
                new S3FileSystemConfig()
                        .setAuthType(S3AuthType.ANONYMOUS)
                        .setAwsAccessKey("test-key"),
                "credentialFreeAuthTypeValid",
                CREDENTIAL_FREE_MESSAGE,
                AssertTrue.class);
    }

    @Test
    public void testAnonymousAuthTypeWithSecretKey()
    {
        assertFailsValidation(
                new S3FileSystemConfig()
                        .setAuthType(S3AuthType.ANONYMOUS)
                        .setAwsSecretKey("test-secret"),
                "credentialFreeAuthTypeValid",
                CREDENTIAL_FREE_MESSAGE,
                AssertTrue.class);
    }

    @Test
    public void testAnonymousAuthTypeWithExternalId()
    {
        assertFailsValidation(
                new S3FileSystemConfig()
                        .setAuthType(S3AuthType.ANONYMOUS)
                        .setExternalId("external-id"),
                "credentialFreeAuthTypeValid",
                CREDENTIAL_FREE_MESSAGE,
                AssertTrue.class);
    }

    @Test
    public void testAnonymousAuthTypeWithStsEndpoint()
    {
        assertFailsValidation(
                new S3FileSystemConfig()
                        .setAuthType(S3AuthType.ANONYMOUS)
                        .setStsEndpoint("sts.example.com"),
                "credentialFreeAuthTypeValid",
                CREDENTIAL_FREE_MESSAGE,
                AssertTrue.class);
    }

    @Test
    public void testAnonymousAuthTypeWithStsRegion()
    {
        assertFailsValidation(
                new S3FileSystemConfig()
                        .setAuthType(S3AuthType.ANONYMOUS)
                        .setStsRegion("us-west-2"),
                "credentialFreeAuthTypeValid",
                CREDENTIAL_FREE_MESSAGE,
                AssertTrue.class);
    }

    @Test
    public void testWebIdentityAuthTypeWithAccessKey()
    {
        assertFailsValidation(
                new S3FileSystemConfig()
                        .setAuthType(S3AuthType.WEB_IDENTITY)
                        .setAwsAccessKey("test-key"),
                "credentialFreeAuthTypeValid",
                CREDENTIAL_FREE_MESSAGE,
                AssertTrue.class);
    }

    @Test
    public void testAnonymousAuthTypeWithIamRole()
    {
        assertFailsValidation(
                new S3FileSystemConfig()
                        .setAuthType(S3AuthType.ANONYMOUS)
                        .setIamRole("arn:aws:iam::123456789012:role/test"),
                "iamRolePresenceValid",
                IAM_ROLE_MESSAGE,
                AssertTrue.class);
    }

    @Test
    public void testIamRoleAuthTypeWithoutIamRole()
    {
        assertFailsValidation(
                new S3FileSystemConfig()
                        .setAuthType(S3AuthType.IAM_ROLE),
                "iamRolePresenceValid",
                IAM_ROLE_MESSAGE,
                AssertTrue.class);
    }

    @Test
    public void testDefaultAuthTypeWithIamRole()
    {
        assertFailsValidation(
                new S3FileSystemConfig()
                        .setAuthType(S3AuthType.DEFAULT)
                        .setIamRole("arn:aws:iam::123456789012:role/test"),
                "iamRolePresenceValid",
                IAM_ROLE_MESSAGE,
                AssertTrue.class);
    }

    private static final String PRESIGNED_URI_LIFETIME_VALIDATION_MESSAGE = "s3.presigned-uri.lifetime-validation.enabled requires s3.auth-type=IAM_ROLE, s3.auth-type=WEB_IDENTITY, or s3.aws-access-key and s3.aws-secret-key";

    @Test
    public void testPresignedUriLifetimeValidationRejectsDefaultCredentialsChain()
    {
        assertFailsValidation(
                new S3FileSystemConfig()
                        .setPresignedUriLifetimeValidationEnabled(true),
                "presignedUriLifetimeValidationAuthValid",
                PRESIGNED_URI_LIFETIME_VALIDATION_MESSAGE,
                AssertTrue.class);
    }

    @Test
    public void testPresignedUriLifetimeValidationRejectsAnonymous()
    {
        assertFailsValidation(
                new S3FileSystemConfig()
                        .setAuthType(S3AuthType.ANONYMOUS)
                        .setPresignedUriLifetimeValidationEnabled(true),
                "presignedUriLifetimeValidationAuthValid",
                PRESIGNED_URI_LIFETIME_VALIDATION_MESSAGE,
                AssertTrue.class);
    }

    @Test
    public void testPresignedUriLifetimeValidationAcceptsSupportedCredentials()
    {
        assertValidates(new S3FileSystemConfig()
                .setAuthType(S3AuthType.IAM_ROLE)
                .setIamRole("arn:aws:iam::123456789012:role/test")
                .setPresignedUriLifetimeValidationEnabled(true));
        assertValidates(new S3FileSystemConfig()
                .setAuthType(S3AuthType.WEB_IDENTITY)
                .setPresignedUriLifetimeValidationEnabled(true));
        assertValidates(new S3FileSystemConfig()
                .setAwsAccessKey("access")
                .setAwsSecretKey("secret")
                .setPresignedUriLifetimeValidationEnabled(true));
        // Without validation, the default credentials chain stays allowed
        assertValidates(new S3FileSystemConfig());
    }

    @Test
    public void testDefaultAuthTypeAllowsStsOverridesForMappedRoles()
    {
        // s3.external-id and s3.sts.* support security-mapping roles in the DEFAULT branch.
        assertValidates(
                new S3FileSystemConfig()
                        .setAuthType(S3AuthType.DEFAULT)
                        .setExternalId("external-id")
                        .setStsEndpoint("sts.example.com")
                        .setStsRegion("us-west-2"));
    }

    @Test
    public void testStreamingMaxConcurrentUploadsValidation()
    {
        assertValidates(new S3FileSystemConfig().setStreamingMaxConcurrentUploads(1));
        assertFailsValidation(
                new S3FileSystemConfig().setStreamingMaxConcurrentUploads(0),
                "streamingMaxConcurrentUploads",
                "must be greater than or equal to 1",
                Min.class);
    }
}
