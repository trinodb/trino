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
package io.trino.sql.gen.columnar;

import static io.trino.spi.block.Bitmap.isSet;

final class ColumnarFilterUtils
{
    private ColumnarFilterUtils() {}

    static boolean isValid(long[] validity, int rawBitOffset, int position)
    {
        return isSet(validity, rawBitOffset, position);
    }

    // Returns 0 or 1 instead of a boolean, so that callers can combine bits without a branch
    static int bit(long[] words, int index)
    {
        return (int) (words[index >>> 6] >>> index) & 1;
    }
}
