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
package io.trino.server;

import com.google.common.collect.ImmutableMap;
import com.google.inject.Injector;
import com.google.inject.Module;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.node.NodeInfo;
import io.trino.FeaturesConfig;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.server.security.SecurityConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static org.assertj.core.api.Assertions.assertThat;

public class TestInternalCommunicationModule
{
    @Test
    public void testDefaultDataIntegrityVerificationWithoutInternalHttps()
    {
        FeaturesConfig featuresConfig = createFeaturesConfig(ImmutableMap.of());
        assertThat(featuresConfig.getExchangeDataIntegrityVerification())
                .isEqualTo(DataIntegrityVerification.ABORT);
    }

    @Test
    public void testDefaultDataIntegrityVerificationWithAutomaticInternalHttps()
    {
        FeaturesConfig featuresConfig = createFeaturesConfig(ImmutableMap.of(
                "http-server.https.enabled", "true",
                "internal-communication.https.required", "true",
                "internal-communication.shared-secret", "a".repeat(32)));
        assertThat(featuresConfig.getExchangeDataIntegrityVerification())
                .isEqualTo(DataIntegrityVerification.NONE);
    }

    @Test
    public void testDefaultDataIntegrityVerificationWithManualInternalHttps(@TempDir Path tempDir)
            throws IOException
    {
        Path keystoreFile = Files.createFile(tempDir.resolve("keystore.jks"));
        FeaturesConfig featuresConfig = createFeaturesConfig(ImmutableMap.of(
                "http-server.https.enabled", "true",
                "internal-communication.https.required", "true",
                "internal-communication.https.keystore.path", keystoreFile.toString(),
                "internal-communication.shared-secret", "secret"));
        assertThat(featuresConfig.getExchangeDataIntegrityVerification())
                .isEqualTo(DataIntegrityVerification.NONE);
    }

    @Test
    public void testExplicitDataIntegrityVerificationOverridesInternalHttpsDefault()
    {
        FeaturesConfig abortConfig = createFeaturesConfig(ImmutableMap.of(
                "http-server.https.enabled", "true",
                "internal-communication.https.required", "true",
                "internal-communication.shared-secret", "a".repeat(32),
                "exchange.data-integrity-verification", "ABORT"));
        assertThat(abortConfig.getExchangeDataIntegrityVerification())
                .isEqualTo(DataIntegrityVerification.ABORT);

        FeaturesConfig retryConfig = createFeaturesConfig(ImmutableMap.of(
                "http-server.https.enabled", "true",
                "internal-communication.https.required", "true",
                "internal-communication.shared-secret", "a".repeat(32),
                "exchange.data-integrity-verification", "RETRY"));
        assertThat(retryConfig.getExchangeDataIntegrityVerification())
                .isEqualTo(DataIntegrityVerification.RETRY);
    }

    @Test
    public void testInternalHttpsWithFaultTolerantExecutionDefaults()
    {
        FeaturesConfig featuresConfig = createFeaturesConfig(
                ImmutableMap.of(
                        "http-server.https.enabled", "true",
                        "internal-communication.https.required", "true",
                        "internal-communication.shared-secret", "a".repeat(32)),
                binder -> configBinder(binder).bindConfigDefaults(FeaturesConfig.class, FeaturesConfig::applyFaultTolerantExecutionDefaults));
        assertThat(featuresConfig.getExchangeDataIntegrityVerification())
                .isEqualTo(DataIntegrityVerification.NONE);
        assertThat(featuresConfig.getExchangeCompressionCodec())
                .isEqualTo(LZ4);
    }

    private static FeaturesConfig createFeaturesConfig(Map<String, String> properties, Module... additionalModules)
    {
        Bootstrap bootstrap = new Bootstrap(
                new InternalCommunicationModule(),
                binder -> {
                    binder.bind(NodeInfo.class).toInstance(new NodeInfo("test"));
                    binder.bind(StartupStatus.class).toInstance(new StartupStatus());
                    configBinder(binder).bindConfig(SecurityConfig.class);
                    configBinder(binder).bindConfig(FeaturesConfig.class);
                    for (Module module : additionalModules) {
                        binder.install(module);
                    }
                });
        Injector injector = bootstrap
                .doNotInitializeLogging()
                .setRequiredConfigurationProperties(properties)
                .initialize();
        return injector.getInstance(FeaturesConfig.class);
    }
}
