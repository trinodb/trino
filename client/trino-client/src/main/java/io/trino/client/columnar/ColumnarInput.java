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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;

import static com.google.common.base.Verify.verify;
import static io.trino.client.columnar.ColumnarFormat.ALIGNMENT;
import static java.nio.ByteOrder.LITTLE_ENDIAN;

/**
 * Reads the buffers of encoded rows in order.
 */
final class ColumnarInput
{
    private static final VarHandle SHORT = MethodHandles.byteArrayViewVarHandle(short[].class, LITTLE_ENDIAN);
    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);
    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);

    private final byte[] data;
    private final int limit;
    private int position;

    ColumnarInput(byte[] data, int limit)
    {
        this.data = data;
        this.limit = limit;
    }

    public byte[] data()
    {
        return data;
    }

    public boolean isFinished()
    {
        return position == limit;
    }

    public void skipToEnd()
    {
        position = limit;
    }

    /**
     * Moves past a buffer and returns where it starts.
     */
    public int skip(long length)
    {
        int start = position;
        long end = start + ((length + ALIGNMENT - 1) & -ALIGNMENT);
        verify(length >= 0 && end <= limit, "Encoded rows end at %s but a buffer ends at %s", limit, end);
        position = (int) end;
        return start;
    }

    public int[] readInts(int count)
    {
        int start = skip((long) count * Integer.BYTES);
        int[] values = new int[count];
        ByteBuffer.wrap(data, start, count * Integer.BYTES).order(LITTLE_ENDIAN).asIntBuffer().get(values);
        return values;
    }

    static short getShort(byte[] data, int offset)
    {
        return (short) SHORT.get(data, offset);
    }

    static int getInt(byte[] data, int offset)
    {
        return (int) INT.get(data, offset);
    }

    static long getLong(byte[] data, int offset)
    {
        return (long) LONG.get(data, offset);
    }
}
