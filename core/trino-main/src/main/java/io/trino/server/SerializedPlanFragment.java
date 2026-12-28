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
package io.trino.server;

import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.json.JsonCodec;
import io.trino.sql.planner.PlanFragment;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.SerializableString;
import tools.jackson.core.io.SerializedString;
import tools.jackson.databind.SerializationContext;
import tools.jackson.databind.ValueSerializer;
import tools.jackson.databind.annotation.JsonSerialize;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

@ThreadSafe
public final class SerializedPlanFragment
{
    @GuardedBy("this")
    private PlanFragment planFragment;
    @GuardedBy("this")
    private JsonCodec<PlanFragment> planFragmentCodec;
    private volatile RawJsonBytes serializedJson;

    public SerializedPlanFragment(PlanFragment planFragment, JsonCodec<PlanFragment> planFragmentCodec)
    {
        this.planFragment = requireNonNull(planFragment, "planFragment is null");
        this.planFragmentCodec = requireNonNull(planFragmentCodec, "planFragmentCodec is null");
    }

    RawJsonBytes getSerializedJson()
    {
        RawJsonBytes result = serializedJson;
        if (result == null) {
            synchronized (this) {
                result = serializedJson;
                if (result == null) {
                    result = new RawJsonBytes(planFragmentCodec.toJsonBytes(planFragment));
                    serializedJson = result;
                    planFragment = null;
                    planFragmentCodec = null;
                }
            }
        }
        return result;
    }

    @JsonSerialize(using = RawJsonBytes.Serializer.class)
    public static final class RawJsonBytes
            implements SerializableString
    {
        private final byte[] utf8Bytes;

        RawJsonBytes(byte[] utf8Bytes)
        {
            this.utf8Bytes = requireNonNull(utf8Bytes, "utf8Bytes is null");
        }

        @Override
        public String getValue()
        {
            return new String(utf8Bytes, UTF_8);
        }

        @Override
        public int charLength()
        {
            return getValue().length();
        }

        @Override
        public char[] asQuotedChars()
        {
            return new SerializedString(getValue()).asQuotedChars();
        }

        @Override
        public byte[] asUnquotedUTF8()
        {
            return utf8Bytes;
        }

        @Override
        public byte[] asQuotedUTF8()
        {
            return new SerializedString(getValue()).asQuotedUTF8();
        }

        @Override
        public int appendQuotedUTF8(byte[] buffer, int offset)
        {
            return new SerializedString(getValue()).appendQuotedUTF8(buffer, offset);
        }

        @Override
        public int appendQuoted(char[] buffer, int offset)
        {
            return new SerializedString(getValue()).appendQuoted(buffer, offset);
        }

        @Override
        public int appendUnquotedUTF8(byte[] buffer, int offset)
        {
            int length = utf8Bytes.length;
            if (length > buffer.length - offset) {
                return -1;
            }
            System.arraycopy(utf8Bytes, 0, buffer, offset, length);
            return length;
        }

        @Override
        public int appendUnquoted(char[] buffer, int offset)
        {
            return -1;
        }

        @Override
        public int writeQuotedUTF8(OutputStream out)
                throws IOException
        {
            return new SerializedString(getValue()).writeQuotedUTF8(out);
        }

        @Override
        public int writeUnquotedUTF8(OutputStream out)
                throws IOException
        {
            out.write(utf8Bytes);
            return utf8Bytes.length;
        }

        @Override
        public int putQuotedUTF8(ByteBuffer buffer)
                throws IOException
        {
            return new SerializedString(getValue()).putQuotedUTF8(buffer);
        }

        @Override
        public int putUnquotedUTF8(ByteBuffer buffer)
        {
            int length = utf8Bytes.length;
            if (length > buffer.remaining()) {
                return -1;
            }
            buffer.put(utf8Bytes);
            return length;
        }

        public static final class Serializer
                extends ValueSerializer<RawJsonBytes>
        {
            @Override
            public void serialize(RawJsonBytes value, JsonGenerator generator, SerializationContext context)
            {
                generator.writeRawValue(value);
            }
        }
    }
}
