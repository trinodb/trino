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

import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;

import static io.trino.spi.type.DateType.DATE;

/// Identifies implicit coercions that can fail. Implicit coercions widen their input, but a few
/// cannot represent every input value:
///
/// - `DATE` to `TIMESTAMP(p)` overflows the microseconds of the timestamp beyond roughly
///   292,000 years from the epoch.
/// - `DATE` or `TIMESTAMP(p)` to `TIMESTAMP(p) WITH TIME ZONE` with a precision of at most 3
///   overflows the packed milliseconds beyond roughly 71,000 years from the epoch.
/// - A map coercion rebuilds the map, and a key coercion that is not injective, such as
///   `BIGINT` to `DOUBLE`, can produce duplicate keys.
///
/// An optimization that removes or moves a coercion must account for these failures: a failure
/// that decides the result of a query must be raised.
public final class CoercionFailures
{
    private CoercionFailures() {}

    /// Returns false only if the implicit coercion from `source` to `target` succeeds on every
    /// non-null input. Map coercions are always treated as fallible. The caller must have
    /// established that `source` can be coerced to `target`.
    public static boolean mayFail(Type source, Type target)
    {
        if (source.equals(target)) {
            return false;
        }
        if (source instanceof ArrayType sourceArray && target instanceof ArrayType targetArray) {
            return mayFail(sourceArray.getElementType(), targetArray.getElementType());
        }
        if (source instanceof RowType sourceRow && target instanceof RowType targetRow) {
            for (int field = 0; field < sourceRow.getFields().size(); field++) {
                if (mayFail(sourceRow.getFields().get(field).getType(), targetRow.getFields().get(field).getType())) {
                    return true;
                }
            }
            return false;
        }
        if (source instanceof MapType && target instanceof MapType) {
            return true;
        }
        if (source.equals(DATE) && target instanceof TimestampType) {
            return true;
        }
        if (target instanceof TimestampWithTimeZoneType timestampWithTimeZone && (source.equals(DATE) || source instanceof TimestampType)) {
            return timestampWithTimeZone.isShort();
        }
        return false;
    }
}
