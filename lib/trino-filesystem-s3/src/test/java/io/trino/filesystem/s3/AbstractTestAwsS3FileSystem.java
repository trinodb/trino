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

import org.junit.jupiter.api.AfterAll;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.EncryptionType;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.ServerSideEncryptionRule;
import software.amazon.awssdk.services.s3.model.Tag;

import java.net.URI;
import java.time.Instant;
import java.util.List;

import static io.trino.testing.SystemEnvironmentUtils.isEnvSet;
import static io.trino.testing.SystemEnvironmentUtils.requireEnv;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.time.temporal.ChronoUnit.HOURS;
import static java.time.temporal.ChronoUnit.SECONDS;

abstract class AbstractTestAwsS3FileSystem
        extends AbstractTestS3FileSystem
{
    private String accessKey;
    private String secretKey;
    private String region;
    private String endpoint;
    private String bucket;

    @Override
    protected void initEnvironment()
    {
        accessKey = requireEnv("AWS_ACCESS_KEY_ID");
        secretKey = requireEnv("AWS_SECRET_ACCESS_KEY");
        region = requireEnv("AWS_REGION");

        if (isEnvSet("AWS_ENDPOINT")) {
            endpoint = requireEnv("AWS_ENDPOINT");
        }
        else {
            endpoint = "https://s3." + region + ".amazonaws.com";
        }

        bucket = createEphemeralBucket();
    }

    @AfterAll
    void deleteEphemeralBucket()
    {
        if (bucket == null) {
            return;
        }
        String bucketToDelete = bucket;
        bucket = null;
        try (S3Client s3Client = createBaseS3Client()) {
            deleteEphemeralBucket(s3Client, bucketToDelete);
        }
    }

    @Override
    protected String bucket()
    {
        return bucket;
    }

    @Override
    protected S3Client createS3Client()
    {
        return createBaseS3Client();
    }

    protected final S3Client createBaseS3Client()
    {
        return S3Client.builder()
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey)))
                .region(Region.of(region))
                .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .endpointOverride(URI.create(endpoint))
                .build();
    }

    protected S3FileSystemConfig createS3FileSystemConfig()
    {
        return new S3FileSystemConfig()
                .setAwsAccessKey(accessKey)
                .setAwsSecretKey(secretKey)
                .setRegion(region)
                .setEndpoint(endpoint)
                .setStreamingPartSize(STREAMING_PART_SIZE);
    }

    private String createEphemeralBucket()
    {
        String bucketName = "trino-s3fs-ci-" + randomNameSuffix();
        try (S3Client s3Client = createBaseS3Client()) {
            s3Client.createBucket(request -> {
                request.bucket(bucketName);
                // LocationConstraint is not allowed for us-east-1
                if (!region.equals(Region.US_EAST_1.id())) {
                    request.createBucketConfiguration(config -> config.locationConstraint(region));
                }
            });
            try {
                s3Client.waiter().waitUntilBucketExists(request -> request.bucket(bucketName));

                // Tag after creation with PutBucketTagging rather than CreateBucketConfiguration.tags,
                // which requires s3:TagResource (not granted to the CI IAM user). The "environment=test"
                // and "ttl" tags allow the daily AWS cleanup job to delete leaked buckets after expiry.
                String ttl = Instant.now().plus(2, HOURS).truncatedTo(SECONDS).toString();
                s3Client.putBucketTagging(request -> request
                        .bucket(bucketName)
                        .tagging(tagging -> tagging.tagSet(
                                Tag.builder().key("environment").value("test").build(),
                                Tag.builder().key("ttl").value(ttl).build())));

                // AWS S3 blocks SSE-C by default on new buckets; unblock it for SSE-C tests.
                s3Client.putBucketEncryption(request -> request
                        .bucket(bucketName)
                        .serverSideEncryptionConfiguration(config -> config.rules(List.of(
                                ServerSideEncryptionRule.builder()
                                        .blockedEncryptionTypes(blocked -> blocked.encryptionType(EncryptionType.NONE))
                                        .build()))));
            }
            catch (Throwable t) {
                try {
                    deleteEphemeralBucket(s3Client, bucketName);
                }
                catch (Throwable cleanupFailure) {
                    t.addSuppressed(cleanupFailure);
                }
                throw t;
            }
        }
        return bucketName;
    }

    private static void deleteEphemeralBucket(S3Client s3Client, String bucketName)
    {
        for (ListObjectsV2Response page : s3Client.listObjectsV2Paginator(request -> request.bucket(bucketName))) {
            List<ObjectIdentifier> objects = page.contents().stream()
                    .map(object -> ObjectIdentifier.builder().key(object.key()).build())
                    .toList();
            if (!objects.isEmpty()) {
                DeleteObjectsResponse response = s3Client.deleteObjects(request -> request
                        .bucket(bucketName)
                        .delete(delete -> delete.objects(objects)));
                if (response.hasErrors()) {
                    throw new IllegalStateException("Failed to delete objects from bucket %s: %s".formatted(bucketName, response.errors()));
                }
            }
        }
        s3Client.deleteBucket(request -> request.bucket(bucketName));
    }
}
