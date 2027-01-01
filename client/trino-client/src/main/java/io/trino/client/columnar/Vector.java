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
package io.trino.client.columnar;

import java.util.List;
import java.util.function.IntFunction;

/**
 * A decoded view of one column of a batch. Values are created only when they are read.
 */
abstract class Vector
{
    private static final int NO_VALIDITY = -1;

    protected final byte[] data;
    private final int validityOffset;

    protected Vector(byte[] data, int validityOffset)
    {
        this.data = data;
        this.validityOffset = validityOffset;
    }

    protected Vector()
    {
        this(new byte[0], NO_VALIDITY);
    }

    /**
     * Returns the value of a position that is not null.
     */
    protected abstract Object value(int position);

    protected boolean isNull(int position)
    {
        return validityOffset != NO_VALIDITY && (data[validityOffset + (position >> 3)] & (1 << (position & 7))) == 0;
    }

    public final Object get(int position)
    {
        return isNull(position) ? null : value(position);
    }

    /**
     * Writes consecutive values into one column of the rows. Vectors of common types repeat this loop in their own
     * class, so that the JIT compiler sees one kind of value in it.
     */
    public void copyTo(Object[][] rows, int rowCount, int column, int start)
    {
        for (int i = 0; i < rowCount; i++) {
            rows[i][column] = get(start + i);
        }
    }

    /**
     * Any vector whose values are not read in a hot loop.
     */
    static final class ComputedVector
            extends Vector
    {
        private final IntFunction<Object> values;

        ComputedVector(byte[] data, int validityOffset, IntFunction<Object> values)
        {
            super(data, validityOffset);
            this.values = values;
        }

        @Override
        protected Object value(int position)
        {
            return values.apply(position);
        }
    }

    /**
     * Values which are already decoded, including nulls.
     */
    static final class ObjectVector
            extends Vector
    {
        private final List<Object> values;

        ObjectVector(List<Object> values)
        {
            this.values = values;
        }

        @Override
        protected Object value(int position)
        {
            return values.get(position);
        }
    }

    static final class ConstantVector
            extends Vector
    {
        private final Object value;

        ConstantVector(Object value)
        {
            this.value = value;
        }

        @Override
        protected Object value(int position)
        {
            return value;
        }

        @Override
        public void copyTo(Object[][] rows, int rowCount, int column, int start)
        {
            for (int i = 0; i < rowCount; i++) {
                rows[i][column] = value;
            }
        }
    }

    /**
     * Decodes each distinct value once, and shares the decoded object between the positions which have it.
     */
    static final class DictionaryVector
            extends Vector
    {
        private final Vector dictionary;
        private final int[] ids;
        private final Object[] decoded;

        DictionaryVector(Vector dictionary, int dictionarySize, int[] ids)
        {
            this.dictionary = dictionary;
            this.ids = ids;
            this.decoded = new Object[dictionarySize];
        }

        @Override
        protected Object value(int position)
        {
            int id = ids[position];
            Object value = decoded[id];
            if (value == null) {
                value = dictionary.get(id);
                decoded[id] = value;
            }
            return value;
        }

        @Override
        public void copyTo(Object[][] rows, int rowCount, int column, int start)
        {
            for (int i = 0; i < rowCount; i++) {
                rows[i][column] = value(start + i);
            }
        }
    }
}
