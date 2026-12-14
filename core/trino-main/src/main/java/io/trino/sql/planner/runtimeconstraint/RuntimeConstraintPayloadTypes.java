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

import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import tools.jackson.databind.JacksonModule;
import tools.jackson.databind.jsontype.NamedType;
import tools.jackson.databind.module.SimpleModule;

import java.util.HashSet;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// The payload kinds registered in addition to Trino's own kinds.
public final class RuntimeConstraintPayloadTypes
{
    public static final String MEMBERSHIP = "membership";
    public static final String BOUND = "bound";

    private final Set<RuntimeConstraintPayloadType> types;

    public RuntimeConstraintPayloadTypes()
    {
        this(ImmutableSet.of());
    }

    @Inject
    public RuntimeConstraintPayloadTypes(Set<RuntimeConstraintPayloadType> types)
    {
        this.types = ImmutableSet.copyOf(requireNonNull(types, "types is null"));
        Set<String> names = new HashSet<>();
        names.add(MEMBERSHIP);
        names.add(BOUND);
        Set<Class<?>> classes = new HashSet<>();
        classes.add(RuntimeMembershipPayload.class);
        classes.add(RuntimeBoundPayload.class);
        for (RuntimeConstraintPayloadType type : this.types) {
            checkArgument(names.add(type.name()), "Duplicate runtime constraint payload type name: %s", type.name());
            checkArgument(classes.add(type.payloadClass()), "Duplicate runtime constraint payload type class: %s", type.payloadClass().getName());
        }
    }

    /// A Jackson module that lets transport serialize and deserialize the registered kinds by name.
    public JacksonModule jacksonModule()
    {
        SimpleModule module = new SimpleModule(RuntimeConstraintPayloadTypes.class.getSimpleName());
        types.forEach(type -> module.registerSubtypes(new NamedType(type.payloadClass(), type.name())));
        return module;
    }
}
