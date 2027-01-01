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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.weakref.jmx.MBeanExporter;
import org.weakref.jmx.testing.TestingMBeanServer;
import software.amazon.awssdk.metrics.MetricCollector;

import javax.management.MBeanServer;
import javax.management.ObjectName;

import static java.net.HttpURLConnection.HTTP_NOT_MODIFIED;
import static org.assertj.core.api.Assertions.assertThat;
import static software.amazon.awssdk.core.internal.metrics.SdkErrorType.SERVER_ERROR;
import static software.amazon.awssdk.core.metrics.CoreMetric.API_CALL_SUCCESSFUL;
import static software.amazon.awssdk.core.metrics.CoreMetric.ERROR_TYPE;
import static software.amazon.awssdk.core.metrics.CoreMetric.OPERATION_NAME;
import static software.amazon.awssdk.core.metrics.CoreMetric.SERVICE_ID;
import static software.amazon.awssdk.http.HttpMetric.HTTP_STATUS_CODE;

final class TestS3FileSystemStats
{
    @ParameterizedTest
    @ValueSource(strings = {
            "HeadObject",
            "GetObject",
            "ListObjectsV2",
            "PutObject",
            "DeleteObject",
            "DeleteObjects",
            "CreateMultipartUpload",
            "CompleteMultipartUpload",
            "AbortMultipartUpload",
            "UploadPart",
    })
    void testApiCallsExportedToJmx(String operation)
            throws Exception
    {
        S3FileSystemStats stats = new S3FileSystemStats();
        MBeanServer mbeanServer = new TestingMBeanServer();
        new MBeanExporter(mbeanServer).export("test:name=stats", stats);

        MetricCollector collector = MetricCollector.create("ApiCall");
        collector.reportMetric(SERVICE_ID, "S3");
        collector.reportMetric(OPERATION_NAME, operation);
        collector.reportMetric(API_CALL_SUCCESSFUL, true);
        stats.newMetricPublisher().publish(collector.collect());

        assertThat(mbeanServer.getAttribute(new ObjectName("test:name=stats"), operation + ".Calls.TotalCount")).isEqualTo(1L);
    }

    @Test
    void testUnchangedObjectIsNotFailure()
    {
        S3FileSystemStats stats = new S3FileSystemStats();

        MetricCollector collector = MetricCollector.create("ApiCall");
        collector.reportMetric(SERVICE_ID, "S3");
        collector.reportMetric(OPERATION_NAME, "GetObject");
        collector.reportMetric(API_CALL_SUCCESSFUL, false);
        MetricCollector attempt = collector.createChild("ApiCallAttempt");
        attempt.reportMetric(HTTP_STATUS_CODE, HTTP_NOT_MODIFIED);
        attempt.reportMetric(ERROR_TYPE, SERVER_ERROR.toString());
        stats.newMetricPublisher().publish(collector.collect());

        assertThat(stats.getGetObject().getCalls().getTotalCount()).isEqualTo(1);
        assertThat(stats.getGetObject().getFailures().getTotalCount()).isEqualTo(0);
        assertThat(stats.getGetObject().getServerErrors().getTotalCount()).isEqualTo(0);
        assertThat(stats.getTotal().getFailures().getTotalCount()).isEqualTo(0);
        assertThat(stats.getTotal().getServerErrors().getTotalCount()).isEqualTo(0);
    }
}
