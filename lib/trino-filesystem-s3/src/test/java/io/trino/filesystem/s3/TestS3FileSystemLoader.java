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

import io.opentelemetry.api.OpenTelemetry;
import io.trino.filesystem.s3.S3FileSystemConfig.S3AuthType;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3Client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestS3FileSystemLoader
{
    @Test
    void testCreateClientWithLakeFormationAccessGrants()
    {
        S3FileSystemConfig config = new S3FileSystemConfig()
                .setRegion("us-east-1")
                .setLakeFormationAccessGrantsEnabled(true);
        S3FileSystemLoader loader = new S3FileSystemLoader(OpenTelemetry.noop(), config, new S3FileSystemStats());
        try (S3Client client = loader.createClient()) {
            assertThat(client).isNotNull();
        }
        finally {
            loader.destroy();
        }
    }

    @Test
    void testLakeFormationAccessGrantsRejectsIamRole()
    {
        S3FileSystemConfig config = new S3FileSystemConfig()
                .setRegion("us-east-1")
                .setAuthType(S3AuthType.IAM_ROLE)
                .setIamRole("arn:aws:iam::123456789012:role/test")
                .setLakeFormationAccessGrantsEnabled(true);
        S3FileSystemLoader loader = new S3FileSystemLoader(OpenTelemetry.noop(), config, new S3FileSystemStats());
        try {
            assertThatThrownBy(loader::createClient)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("requires s3.auth-type=DEFAULT");
        }
        finally {
            loader.destroy();
        }
    }
}
