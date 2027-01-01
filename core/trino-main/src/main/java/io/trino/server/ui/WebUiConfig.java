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

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import jakarta.validation.constraints.AssertTrue;

public class WebUiConfig
{
    private boolean enabled = true;
    private boolean previewEnabled = true;
    private boolean legacyEnabled;
    private boolean queryEditorEnabled;
    private boolean queryEditorInsecureAuthenticationEnabled;

    public boolean isEnabled()
    {
        return enabled;
    }

    @Deprecated
    public boolean isPreviewEnabled()
    {
        return previewEnabled;
    }

    public boolean isLegacyEnabled()
    {
        return legacyEnabled;
    }

    public boolean isLegacyUiAvailable()
    {
        return legacyEnabled || !previewEnabled;
    }

    public boolean isQueryEditorEnabled()
    {
        return queryEditorEnabled;
    }

    @Config("web-ui.query-editor.enabled")
    @ConfigDescription("Enable SQL query execution from the Web UI query editor")
    public WebUiConfig setQueryEditorEnabled(boolean queryEditorEnabled)
    {
        this.queryEditorEnabled = queryEditorEnabled;
        return this;
    }

    public boolean isQueryEditorInsecureAuthenticationEnabled()
    {
        return queryEditorInsecureAuthenticationEnabled;
    }

    @Config("web-ui.query-editor.insecure-authentication.enabled")
    @ConfigDescription("Allow the Web UI query editor with fixed user or insecure Web UI authentication")
    public WebUiConfig setQueryEditorInsecureAuthenticationEnabled(boolean queryEditorInsecureAuthenticationEnabled)
    {
        this.queryEditorInsecureAuthenticationEnabled = queryEditorInsecureAuthenticationEnabled;
        return this;
    }

    @AssertTrue(message = "web-ui.query-editor.enabled requires web-ui.enabled to be true")
    public boolean isQueryEditorConfigValid()
    {
        return enabled || !queryEditorEnabled;
    }

    @Config("web-ui.enabled")
    public WebUiConfig setEnabled(boolean enabled)
    {
        this.enabled = enabled;
        return this;
    }

    @Deprecated
    @Config("web-ui.preview.enabled")
    public WebUiConfig setPreviewEnabled(boolean previewEnabled)
    {
        this.previewEnabled = previewEnabled;
        return this;
    }

    @Config("web-ui.legacy.enabled")
    public WebUiConfig setLegacyEnabled(boolean legacyEnabled)
    {
        this.legacyEnabled = legacyEnabled;
        return this;
    }
}
