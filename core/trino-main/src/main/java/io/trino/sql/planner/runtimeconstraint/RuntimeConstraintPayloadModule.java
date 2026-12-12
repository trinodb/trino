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
package io.trino.sql.planner.runtimeconstraint;

import com.google.inject.Binder;
import com.google.inject.Module;
import com.google.inject.Scopes;
import com.google.inject.multibindings.ProvidesIntoSet;
import tools.jackson.databind.JacksonModule;

import static com.google.inject.multibindings.Multibinder.newSetBinder;

/// Binds the registry of runtime constraint payload kinds. An integration adds a kind with
/// `newSetBinder(binder, RuntimeConstraintPayloadType.class).addBinding().toInstance(...)` on every node.
public class RuntimeConstraintPayloadModule
        implements Module
{
    @Override
    public void configure(Binder binder)
    {
        newSetBinder(binder, RuntimeConstraintPayloadType.class);
        binder.bind(RuntimeConstraintPayloadTypes.class).in(Scopes.SINGLETON);
    }

    @ProvidesIntoSet
    public static JacksonModule payloadTypesModule(RuntimeConstraintPayloadTypes types)
    {
        return types.jacksonModule();
    }
}
