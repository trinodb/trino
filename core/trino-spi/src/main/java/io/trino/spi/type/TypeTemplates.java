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
package io.trino.spi.type;

import io.trino.spi.type.TemplateParameter.NumericArgument;
import io.trino.spi.type.TemplateParameter.TextArgument;
import io.trino.spi.type.TemplateParameter.TextVariable;
import io.trino.spi.type.TemplateParameter.TypeArgument;
import io.trino.spi.type.TypeTemplate.TypeApplication;
import io.trino.spi.type.TypeTemplate.TypeVariable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/// Operations over [TypeTemplate] — binding it to ground types, and lifting a ground
/// [TypeDescriptor] into one.
public final class TypeTemplates
{
    private TypeTemplates() {}

    /// Substitutes the given type- and numeric-variable bindings, producing a ground type descriptor.
    public static TypeDescriptor bind(TypeTemplate template, Map<String, TypeDescriptor> typeBindings, Map<String, Long> numericBindings)
    {
        return bind(template, typeBindings, numericBindings, Map.of());
    }

    /// Substitutes the given type-, numeric-, and text-variable bindings, producing a ground type
    /// descriptor. A text variable bound to empty is the parameter's absence, such as the default
    /// collation of a character string type.
    public static TypeDescriptor bind(TypeTemplate template, Map<String, TypeDescriptor> typeBindings, Map<String, Long> numericBindings, Map<String, Optional<String>> textBindings)
    {
        return switch (template) {
            case TypeVariable(String name) -> {
                TypeDescriptor binding = typeBindings.get(name);
                if (binding == null) {
                    throw new IllegalArgumentException("No binding for type variable " + name);
                }
                yield binding;
            }
            case TypeApplication(String base, List<TemplateParameter> parameters) -> {
                List<TypeParameter> bound = new ArrayList<>(parameters.size());
                for (TemplateParameter parameter : parameters) {
                    if (parameter instanceof TextVariable(String name)) {
                        Optional<String> value = textBindings.get(name);
                        if (value == null) {
                            throw new IllegalArgumentException("No binding for text variable " + name);
                        }
                        value.map(TypeParameter::textParameter).ifPresent(bound::add);
                        continue;
                    }
                    bound.add(bind(parameter, typeBindings, numericBindings, textBindings));
                }
                yield new TypeDescriptor(base, bound);
            }
        };
    }

    private static TypeParameter bind(TemplateParameter parameter, Map<String, TypeDescriptor> typeBindings, Map<String, Long> numericBindings, Map<String, Optional<String>> textBindings)
    {
        return switch (parameter) {
            case TypeArgument(Optional<String> name, TypeTemplate type) -> TypeParameter.typeParameter(name, bind(type, typeBindings, numericBindings, textBindings));
            case NumericArgument(NumericExpression value) -> TypeParameter.numericParameter(NumericExpressions.evaluate(value, numericBindings).longValueExact());
            case TextArgument(String value) -> TypeParameter.textParameter(value);
            case TextVariable(String name) -> throw new IllegalArgumentException("Unbound text variable: " + name);
        };
    }

    /// Lowers a ground template to a type descriptor. Fails if the template carries an unbound variable.
    public static TypeDescriptor toTypeDescriptor(TypeTemplate template)
    {
        return bind(template, Map.of(), Map.of());
    }

    /// Lowers a list of ground templates to type descriptors. Fails if any template carries an unbound variable.
    public static List<TypeDescriptor> toTypeDescriptors(List<TypeTemplate> types)
    {
        return types.stream()
                .map(TypeTemplates::toTypeDescriptor)
                .toList();
    }

    /// Whether the template contains a calculated (numeric-variable or expression) parameter — i.e. a numeric
    /// parameter that is not a fixed literal. A bare type variable is not "calculated" (it is generic).
    public static boolean isCalculated(TypeTemplate template)
    {
        return switch (template) {
            case TypeVariable(String _) -> false;
            case TypeApplication(String _, List<TemplateParameter> parameters) -> parameters.stream().anyMatch(TypeTemplates::isCalculated);
        };
    }

    private static boolean isCalculated(TemplateParameter parameter)
    {
        return switch (parameter) {
            case TypeArgument(Optional<String> _, TypeTemplate type) -> isCalculated(type);
            case NumericArgument(NumericExpression value) -> !(value instanceof NumericExpression.Literal);
            case TextArgument _ -> false;
            case TextVariable _ -> true;
        };
    }

    /// Lifts a ground type descriptor into a template: every parameter is lifted structurally, with a
    /// numeric parameter becoming a literal numeric argument.
    public static TypeTemplate fromTypeDescriptor(TypeDescriptor descriptor)
    {
        List<TemplateParameter> parameters = new ArrayList<>(descriptor.getParameters().size());
        for (TypeParameter parameter : descriptor.getParameters()) {
            parameters.add(fromTypeParameter(parameter));
        }
        return new TypeApplication(descriptor.getBase(), parameters);
    }

    private static TemplateParameter fromTypeParameter(TypeParameter parameter)
    {
        return switch (parameter) {
            case TypeParameter.Type(Optional<String> name, TypeDescriptor type) -> new TypeArgument(name, fromTypeDescriptor(type));
            case TypeParameter.Numeric(long value) -> new NumericArgument(new NumericExpression.Literal(value));
            case TypeParameter.Text(String value) -> new TextArgument(value);
        };
    }

    public static TypeTemplate typeVariable(String name)
    {
        return new TypeVariable(name);
    }

    public static NumericExpression numericVariable(String name)
    {
        return new NumericExpression.Variable(name);
    }

    /// An unbounded `varchar` of the collation a collation variable binds: `varchar COLLATE c`
    /// in an annotated signature.
    public static TypeTemplate collatedVarchar(String collationVariable)
    {
        return collatedVarchar(new NumericExpression.Literal(VarcharType.UNBOUNDED_LENGTH), collationVariable);
    }

    /// A `varchar` of the given length and of the collation a collation variable binds:
    /// `varchar(x) COLLATE c` in an annotated signature.
    public static TypeTemplate collatedVarchar(NumericExpression length, String collationVariable)
    {
        return new TypeApplication(StandardTypes.VARCHAR, List.of(new NumericArgument(length), new TextVariable(collationVariable)));
    }

    public static TemplateParameter argument(TypeTemplate type)
    {
        return new TypeArgument(Optional.empty(), type);
    }

    public static TemplateParameter argument(NumericExpression value)
    {
        return new NumericArgument(value);
    }

    public static TypeTemplate type(String base)
    {
        return new TypeApplication(base, List.of());
    }

    public static TypeTemplate type(String base, TemplateParameter... arguments)
    {
        return new TypeApplication(base, List.of(arguments));
    }

    public static TypeTemplate type(String base, TypeTemplate... parameters)
    {
        List<TemplateParameter> arguments = new ArrayList<>(parameters.length);
        for (TypeTemplate parameter : parameters) {
            arguments.add(argument(parameter));
        }
        return new TypeApplication(base, arguments);
    }

    public static TypeTemplate type(String base, NumericExpression... parameters)
    {
        List<TemplateParameter> arguments = new ArrayList<>(parameters.length);
        for (NumericExpression parameter : parameters) {
            arguments.add(argument(parameter));
        }
        return new TypeApplication(base, arguments);
    }

    public static TypeTemplate arrayType(TypeTemplate elementType)
    {
        return type("array", elementType);
    }

    public static TypeTemplate mapType(TypeTemplate keyType, TypeTemplate valueType)
    {
        return type("map", keyType, valueType);
    }

    public static TypeTemplate functionType(TypeTemplate first, TypeTemplate... rest)
    {
        List<TemplateParameter> parameters = new ArrayList<>(rest.length + 1);
        parameters.add(new TypeArgument(Optional.empty(), first));
        for (TypeTemplate type : rest) {
            parameters.add(new TypeArgument(Optional.empty(), type));
        }
        return new TypeApplication("function", parameters);
    }

    public static TypeTemplate rowType(List<TemplateParameter> fields)
    {
        return new TypeApplication("row", List.copyOf(fields));
    }

    public static TypeTemplate rowType(TypeTemplate... fieldTypes)
    {
        List<TemplateParameter> fields = new ArrayList<>(fieldTypes.length);
        for (TypeTemplate fieldType : fieldTypes) {
            fields.add(argument(fieldType));
        }
        return new TypeApplication("row", fields);
    }
}
