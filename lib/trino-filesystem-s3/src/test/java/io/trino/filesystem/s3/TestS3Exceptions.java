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

import io.trino.filesystem.TrinoFileSystemException;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;

import java.io.IOException;

import static io.trino.filesystem.s3.S3Exceptions.handleS3Exception;
import static org.assertj.core.api.Assertions.assertThat;

final class TestS3Exceptions
{
    @Test
    void testLakeFormationDenialIsUnrecoverableAndNamed()
    {
        IOException exception = handleS3Exception(
                lakeFormationCredentialFailure("AccessDeniedException", "Insufficient Lake Formation permission(s) on s3://bucket/table"),
                "Failed to open S3 file: s3://bucket/table/file.parquet");

        assertThat(exception)
                .isInstanceOf(TrinoFileSystemException.class)
                .hasMessage("Failed to open S3 file: s3://bucket/table/file.parquet: Lake Formation did not grant S3 access: Insufficient Lake Formation permission(s) on s3://bucket/table");
    }

    @Test
    void testLakeFormationThrottlingStaysRetryable()
    {
        IOException exception = handleS3Exception(
                lakeFormationCredentialFailure("ThrottlingException", "Rate exceeded"),
                "Failed to open S3 file: s3://bucket/file");

        assertThat(exception)
                .isNotInstanceOf(TrinoFileSystemException.class)
                .hasMessage("Failed to open S3 file: s3://bucket/file: Lake Formation did not grant S3 access: Rate exceeded");
    }

    @Test
    void testOtherClientErrorUnchanged()
    {
        IOException exception = handleS3Exception(SdkClientException.create("Unable to execute HTTP request"), "Failed to open S3 file: s3://bucket/file");

        assertThat(exception)
                .isNotInstanceOf(TrinoFileSystemException.class)
                .hasMessage("Failed to open S3 file: s3://bucket/file");
    }

    // Same shape as LakeFormationAccessGrantsIdentityProvider: SdkClientException wrapping the cached Lake Formation error
    private static SdkClientException lakeFormationCredentialFailure(String errorCode, String errorMessage)
    {
        AwsServiceException lakeFormationError = AwsServiceException.builder()
                .statusCode(400)
                .message(errorMessage)
                .awsErrorDetails(AwsErrorDetails.builder()
                        .serviceName("LakeFormation")
                        .errorCode(errorCode)
                        .errorMessage(errorMessage)
                        .build())
                .build();
        return SdkClientException.create("Failed to resolve Lake Formation credentials", new RuntimeException(lakeFormationError));
    }
}
