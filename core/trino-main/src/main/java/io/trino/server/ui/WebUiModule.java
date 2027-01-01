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

import com.google.common.collect.ImmutableSet;
import com.google.inject.Binder;
import com.google.inject.Scopes;
import io.airlift.configuration.AbstractConfigurationAwareModule;

import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.airlift.jaxrs.JaxrsBinder.jaxrsBinder;
import static java.util.Locale.ENGLISH;

public class WebUiModule
        extends AbstractConfigurationAwareModule
{
    private static final Set<String> INSECURE_AUTHENTICATION_TYPES = ImmutableSet.of("fixed", "insecure");

    @Override
    protected void setup(Binder binder)
    {
        jaxrsBinder(binder).bind(WebUiStaticResource.class);
        jaxrsBinder(binder).bind(WebUiLegacyStaticResource.class);

        configBinder(binder).bindConfig(WebUiConfig.class);

        WebUiConfig webUiConfig = buildConfigObject(WebUiConfig.class);
        if (webUiConfig.isEnabled() && webUiConfig.isQueryEditorEnabled() && !webUiConfig.isQueryEditorInsecureAuthenticationEnabled()) {
            // These types let anyone who can reach the Web UI run SQL, so they need an explicit opt-in
            String authentication = buildConfigObject(WebUiAuthenticationConfig.class).getAuthentication();
            checkArgument(
                    authentication == null || !INSECURE_AUTHENTICATION_TYPES.contains(authentication.toLowerCase(ENGLISH)),
                    "web-ui.query-editor.enabled with web-ui.authentication.type=%s requires web-ui.query-editor.insecure-authentication.enabled=true",
                    authentication);
        }
        if (webUiConfig.isEnabled()) {
            install(new WebUiFrontendModule());
            install(new WebUiLegacyAuthenticationModule());
            jaxrsBinder(binder).bind(ClusterResource.class);
            jaxrsBinder(binder).bind(ClusterStatsResource.class);
            jaxrsBinder(binder).bind(UiQueryResource.class);
            if (webUiConfig.isQueryEditorEnabled()) {
                jaxrsBinder(binder).bind(UiStatementResource.class);
            }
        }
        else {
            binder.bind(WebUiAuthenticationFilter.class).to(DisabledWebUiAuthenticationFilter.class).in(Scopes.SINGLETON);
        }
    }
}
