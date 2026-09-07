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
package io.trino.server.ui;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;

public class TestWebUiConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(WebUiConfig.class)
                .setEnabled(true)
                .setPreviewEnabled(true)
                .setLegacyEnabled(false)
                .setQueryEditorEnabled(false)
                .setQueryEditorInsecureAuthenticationEnabled(false));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        // The query editor requires the Web UI, so its properties are mapped separately from web-ui.enabled=false
        assertFullMapping(
                ImmutableMap.of(
                        "web-ui.enabled", "false",
                        "web-ui.preview.enabled", "false",
                        "web-ui.legacy.enabled", "true"),
                new WebUiConfig()
                        .setEnabled(false)
                        .setPreviewEnabled(false)
                        .setLegacyEnabled(true),
                ImmutableSet.of(
                        "web-ui.query-editor.enabled",
                        "web-ui.query-editor.insecure-authentication.enabled"));

        assertFullMapping(
                ImmutableMap.of(
                        "web-ui.query-editor.enabled", "true",
                        "web-ui.query-editor.insecure-authentication.enabled", "true"),
                new WebUiConfig()
                        .setQueryEditorEnabled(true)
                        .setQueryEditorInsecureAuthenticationEnabled(true),
                ImmutableSet.of(
                        "web-ui.enabled",
                        "web-ui.preview.enabled",
                        "web-ui.legacy.enabled"));
    }
}
