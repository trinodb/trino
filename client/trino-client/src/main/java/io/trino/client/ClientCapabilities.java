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
package io.trino.client;

public enum ClientCapabilities
{
    PATH,

    /**
     * Whether clients support datetime types with variable precision
     * timestamp(p) with time zone
     * timestamp(p) without time zone
     * time(p) with time zone
     * time(p) without time zone
     * When this capability is not set, the server returns datetime types with precision = 3
     */
    PARAMETRIC_DATETIME,

    /// Whether clients support parametric interval type metadata and day-time interval values with
    /// variable fractional-seconds precision, including intervals nested in arrays, maps, and rows.
    /// Such a value renders exactly as many fractional digits as its declared precision — none for a
    /// precision-0 interval, up to twelve for picoseconds — whereas an older client reads the
    /// fractional digits as milliseconds and requires them to be present. When this capability is not
    /// set, the server returns bare interval family names without type parameters, and day-time
    /// interval values rounded to milliseconds in the legacy three-digit form.
    PARAMETRIC_INTERVAL,

    /**
     * Whether client supports the `NUMBER` type. When this capability is not set, the server returns `varchar` for `NUMBER` columns.
     */
    NUMBER,

    /**
     * Whether client supports the `VARIANT` type.
     * When neither this capability nor `VARIANT_BINARY` are set, the server returns `json` for `VARIANT` columns.
     */
    VARIANT,

    /**
     * Whether client supports the `VARIANT` type encoded as a binary payload on the wire.
     */
    VARIANT_BINARY,

    /**
     * Whether clients support the session authorization set/reset feature
     */
    SESSION_AUTHORIZATION,

    /// Whether the client carries the SQL-session collation that `SET COLLATION` sets: it sends the
    /// collation in the collation request header and applies the set and reset collation response
    /// headers. When this capability is not set, `SET COLLATION` fails.
    COLLATION,
}
