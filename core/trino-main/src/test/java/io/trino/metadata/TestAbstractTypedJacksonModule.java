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
package io.trino.metadata;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.BeanDescription;
import tools.jackson.databind.SerializationConfig;
import tools.jackson.databind.exc.InvalidDefinitionException;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.module.SimpleModule;
import tools.jackson.databind.ser.BeanPropertyWriter;
import tools.jackson.databind.ser.ValueSerializerModifier;

import java.lang.reflect.Type;
import java.util.List;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestAbstractTypedJacksonModule
{
    @ParameterizedTest
    @EnumSource(Serialization.class)
    public void testSerializerModifiersApplyToSubtypes(Serialization serialization)
    {
        ListMultimap<Class<?>, String> modifiers = ArrayListMultimap.create();
        JsonMapper mapper = new JsonMapperProvider()
                .withModules(ImmutableSet.of(recordingModule("recording", modifiers), new TestHandleModule()))
                .get();

        TestHandle handle = new TestHandle("table");
        String json = serialization.toJson(mapper, Handle.class, handle);

        assertThat(modifiers.get(TestHandle.class)).containsExactly("recording");
        assertThat(json).contains("\"@type\":\"test\"");
        assertThat(mapper.readValue(json, Handle.class)).isEqualTo(handle);
    }

    @ParameterizedTest
    @EnumSource(Serialization.class)
    public void testTypeIdOnlyWrittenForSubtypes(Serialization serialization)
    {
        JsonMapper mapper = new JsonMapperProvider()
                .withModules(ImmutableSet.of(new TestHandleModule()))
                .get();

        assertThat(serialization.toJson(mapper, Handle.class, new TestHandle("table"))).isEqualTo("{\"@type\":\"test\",\"name\":\"table\"}");
        assertThat(mapper.writeValueAsString(new TestBean("bean"))).isEqualTo("{\"name\":\"bean\"}");
    }

    @ParameterizedTest
    @EnumSource(Serialization.class)
    public void testTypeIdWrittenForListElements(Serialization serialization)
    {
        JsonMapper mapper = new JsonMapperProvider()
                .withModules(ImmutableSet.of(new TestHandleModule()))
                .get();

        List<Handle> handles = ImmutableList.of(new TestHandle("table"));
        String json = "[{\"@type\":\"test\",\"name\":\"table\"}]";

        var listOfHandles = new TypeReference<List<Handle>>() {};
        assertThat(serialization.toJson(mapper, listOfHandles.getType(), handles))
                .isEqualTo(json);
        assertThat(mapper.readValue(json, listOfHandles)).isEqualTo(handles);
    }

    @ParameterizedTest
    @EnumSource(Serialization.class)
    public void testSerializerModifiersKeepMapperOrder(Serialization serialization)
    {
        ListMultimap<Class<?>, String> modifiers = ArrayListMultimap.create();
        JsonMapper mapper = new JsonMapperProvider()
                .withModules(ImmutableSet.of(recordingModule("first", modifiers), recordingModule("second", modifiers), new TestHandleModule()))
                .get();

        mapper.writeValueAsString(new TestBean("bean"));
        serialization.toJson(mapper, Handle.class, new TestHandle("table"));

        assertThat(modifiers.get(TestBean.class)).containsExactlyInAnyOrder("first", "second");
        assertThat(modifiers.get(TestHandle.class)).isEqualTo(modifiers.get(TestBean.class));
    }

    @ParameterizedTest
    @EnumSource(Serialization.class)
    public void testSerializerModifiersPerMapper(Serialization serialization)
    {
        ListMultimap<Class<?>, String> modifiers = ArrayListMultimap.create();
        TestHandleModule handleModule = new TestHandleModule();
        JsonMapper left = new JsonMapperProvider()
                .withModules(ImmutableSet.of(recordingModule("left", modifiers), handleModule))
                .get();
        JsonMapper right = new JsonMapperProvider()
                .withModules(ImmutableSet.of(recordingModule("right", modifiers), handleModule))
                .get();

        serialization.toJson(left, Handle.class, new TestHandle("table"));
        serialization.toJson(right, Handle.class, new TestHandle("table"));

        assertThat(modifiers.get(TestHandle.class)).containsExactly("left", "right");
    }

    private static SimpleModule recordingModule(String name, ListMultimap<Class<?>, String> modifiers)
    {
        return new SimpleModule(name).setSerializerModifier(new ValueSerializerModifier()
        {
            @Override
            public List<BeanPropertyWriter> changeProperties(SerializationConfig config, BeanDescription.Supplier beanDescription, List<BeanPropertyWriter> beanProperties)
            {
                modifiers.put(beanDescription.getBeanClass(), name);
                return beanProperties;
            }
        });
    }

    enum Serialization
    {
        // Serializes the value as its runtime class
        JSON_MAPPER {
            @Override
            String toJson(JsonMapper mapper, Type declaredType, Object value)
            {
                return mapper.writeValueAsString(value);
            }
        },
        // Serializes the value as the declared type, which also applies to the elements of a declared container type
        JSON_CODEC {
            @Override
            String toJson(JsonMapper mapper, Type declaredType, Object value)
            {
                JsonCodec<Object> codec = new JsonCodecFactory(mapper).jsonCodec(declaredType);
                // FIXME: JsonCodec's customization by AbstractTypedJacksonModule uses wrong type to deserialize
                //  when the declared type is an abstract base type
                assertThatThrownBy(() -> codec.toJson(value))
                        .cause()
                        .isInstanceOf(InvalidDefinitionException.class)
                        .hasMessageContaining("No serializer found for class");
                // fallback so that the tests can proceed
                return JSON_MAPPER.toJson(mapper, declaredType, value);
            }
        };

        abstract String toJson(JsonMapper mapper, Type declaredType, Object value);
    }

    public record TestBean(String name) {}

    public interface Handle {}

    public static class TestHandle
            implements Handle
    {
        private final String name;

        @JsonCreator
        public TestHandle(@JsonProperty("name") String name)
        {
            this.name = requireNonNull(name, "name is null");
        }

        @JsonProperty
        public String getName()
        {
            return name;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof TestHandle that && name.equals(that.name);
        }

        @Override
        public int hashCode()
        {
            return name.hashCode();
        }
    }

    private static class TestHandleModule
            extends AbstractTypedJacksonModule<Handle>
    {
        public TestHandleModule()
        {
            super(Handle.class, _ -> "test", _ -> TestHandle.class);
        }
    }
}
