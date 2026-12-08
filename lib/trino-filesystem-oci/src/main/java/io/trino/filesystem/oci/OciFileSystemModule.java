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
package io.trino.filesystem.oci;

import com.google.inject.Binder;
import com.google.inject.Scopes;
import io.airlift.configuration.AbstractConfigurationAwareModule;

import static io.airlift.configuration.ConfigBinder.configBinder;

public class OciFileSystemModule
        extends AbstractConfigurationAwareModule
{
    @Override
    protected void setup(Binder binder)
    {
        configBinder(binder).bindConfig(OciFileSystemConfig.class);
        binder.bind(OciClientFactory.class).in(Scopes.SINGLETON);
        binder.bind(OciFileSystemFactory.class).in(Scopes.SINGLETON);

        switch (buildConfigObject(OciFileSystemConfig.class).getAuthType()) {
            case API_KEY -> install(new OciApiKeyAuthModule());
            case WORKLOAD_IDENTITY -> binder.bind(OciAuth.class).to(OciWorkloadIdentityAuth.class).in(Scopes.SINGLETON);
            case INSTANCE_PRINCIPAL -> binder.bind(OciAuth.class).to(OciInstancePrincipalAuth.class).in(Scopes.SINGLETON);
        }
    }
}
