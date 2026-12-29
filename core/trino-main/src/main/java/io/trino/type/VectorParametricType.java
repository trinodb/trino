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
package io.trino.type;

import io.trino.spi.type.ParametricType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeParameter;
import io.trino.spi.type.VectorType;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;

public final class VectorParametricType
        implements ParametricType
{
    public static final VectorParametricType VECTOR = new VectorParametricType();

    @Override
    public String getName()
    {
        return StandardTypes.VECTOR;
    }

    @Override
    public Type createType(TypeManager typeManager, List<TypeParameter> parameters)
    {
        if (parameters.size() != 2 ||
                !(parameters.get(0) instanceof TypeParameter.Numeric(long dimension)) ||
                !(parameters.get(1) instanceof TypeParameter.Type(_, var coordinateDescriptor))) {
            throw new IllegalArgumentException("Expected vector(dimension, coordinate_type), got vector" + parameters);
        }
        checkArgument(dimension >= 1, "Vector dimension must be positive: %s", dimension);
        checkArgument(dimension <= Integer.MAX_VALUE, "Vector dimension is too large: %s", dimension);
        return new VectorType((int) dimension, typeManager.getType(coordinateDescriptor));
    }
}
