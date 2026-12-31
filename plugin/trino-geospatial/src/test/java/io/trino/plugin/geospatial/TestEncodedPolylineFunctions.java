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
package io.trino.plugin.geospatial;

import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.plugin.geospatial.GeometryType.GEOMETRY;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestEncodedPolylineFunctions
{
    private QueryAssertions assertions;

    @BeforeAll
    public void init()
    {
        assertions = new QueryAssertions();
        assertions.addPlugin(new GeoPlugin());
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testFromEncodedPolyline()
    {
        assertThat(assertions.function("from_encoded_polyline", "''"))
                .hasType(GEOMETRY)
                .matches("ST_GeometryFromText('LINESTRING EMPTY')");

        assertThat(assertions.function("from_encoded_polyline", "'iiqeFjs_jV'"))
                .hasType(GEOMETRY)
                .matches("ST_GeometryFromText('LINESTRING EMPTY')");

        assertThat(assertions.function("from_encoded_polyline", "'_p~iF~ps|U_ulLnnqC_mqNvxq`@'"))
                .hasType(GEOMETRY)
                .matches("ST_GeometryFromText('LINESTRING (-120.2 38.5, -120.95 40.7, -126.45300000000002 43.252)')");

        assertThat(assertions.expression("from_encoded_polyline(to_encoded_polyline(ST_GeometryFromText('MULTIPOINT (-120.2 38.5)')))"))
                .hasType(GEOMETRY)
                .matches("ST_GeometryFromText('LINESTRING EMPTY')");
    }

    @Test
    public void testLargeCoordinatesRoundTrip()
    {
        assertLargeCoordinatesRoundTrip("LINESTRING (0 0, 20000 -20000)");
        assertLargeCoordinatesRoundTrip("LINESTRING (0 0, 10737.41824 -10737.41825)");
        assertLargeCoordinatesRoundTrip("LINESTRING (10000 -10000, 20000 -20000, 40000 -40000)");
        assertLargeCoordinatesRoundTrip("LINESTRING (0 0, 40000000000000 -40000000000000)");
    }

    private void assertLargeCoordinatesRoundTrip(String wkt)
    {
        assertThat(assertions.expression("ST_AsText(from_encoded_polyline(to_encoded_polyline(ST_GeometryFromText(wkt))))")
                .binding("wkt", "'%s'".formatted(wkt)))
                .hasType(VARCHAR)
                .isEqualTo(wkt);
    }

    @Test
    public void testFromEncodedPolylineValueRange()
    {
        assertThat(assertions.expression("ST_AsText(from_encoded_polyline(polyline))")
                .binding("polyline", "'??}~~~~~~~~~~~F~~~~~~~~~~~~F'"))
                .hasType(VARCHAR)
                .isEqualTo("LINESTRING (0 0, -46116860184273.88 46116860184273.88)");

        assertInvalidPolyline("??~~~~~~~~~~~~G?", "Invalid encoded polyline: value out of range");
        assertInvalidPolyline("??~~~~~~~~~~~~_?", "Invalid encoded polyline: value out of range");
        assertInvalidPolyline("_".repeat(13) + "??", "Invalid encoded polyline: value out of range");
        assertInvalidPolyline("~~~~~~~~~~~~F?".repeat(3), "Invalid encoded polyline: value out of range");
        assertInvalidPolyline("?~~~~~~~~~~~~F".repeat(3), "Invalid encoded polyline: value out of range");
    }

    @Test
    public void testFromTruncatedEncodedPolyline()
    {
        assertInvalidPolyline("A", "Invalid encoded polyline: unexpected end of input");
        assertInvalidPolyline("_", "Invalid encoded polyline: unexpected end of input");
        assertInvalidPolyline("A_", "Invalid encoded polyline: unexpected end of input");
        assertInvalidPolyline("_p~iF~ps|U_ulL", "Invalid encoded polyline: unexpected end of input");
        assertInvalidPolyline("_p~iF~ps|U_ulLnnqC_mqNvxq`", "Invalid encoded polyline: unexpected end of input");
    }

    @Test
    public void testFromEncodedPolylineInvalidCharacter()
    {
        assertInvalidPolyline("_p~iF~ps|U_ulLnnq _mqNvxq`@", "Invalid encoded polyline: invalid character at position 18");
        assertInvalidPolyline("??>?", "Invalid encoded polyline: invalid character at position 3");
        assertInvalidPolyline("??\u007F??", "Invalid encoded polyline: invalid character at position 3");
        assertInvalidPolyline("??\u0105??", "Invalid encoded polyline: invalid character at position 3");
    }

    private void assertInvalidPolyline(String polyline, String message)
    {
        assertTrinoExceptionThrownBy(assertions.function("from_encoded_polyline", "'%s'".formatted(polyline))::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage(message);

        assertThat(assertions.expression("TRY(from_encoded_polyline(polyline))")
                .binding("polyline", "'%s'".formatted(polyline)))
                .isNull(GEOMETRY);
    }

    @Test
    public void testToEncodedPolyline()
    {
        assertThat(assertions.function("to_encoded_polyline", "ST_GeometryFromText('LINESTRING EMPTY')"))
                .hasType(VARCHAR)
                .isEqualTo("");

        assertThat(assertions.function("to_encoded_polyline", "ST_GeometryFromText('LINESTRING (-120.2 38.5, -120.95 40.7, -126.453 43.252)')"))
                .hasType(VARCHAR)
                .isEqualTo("_p~iF~ps|U_ulLnnqC_mqNvxq`@");

        assertThat(assertions.function("to_encoded_polyline", "ST_GeometryFromText('LINESTRING (-120.2 38.5, -120.95 40.7, -126.453 43.252, -128.318 46.102)')"))
                .hasType(VARCHAR)
                .isEqualTo("_p~iF~ps|U_ulLnnqC_mqNvxq`@oskPfgkJ");

        assertThat(assertions.function("to_encoded_polyline", "ST_GeometryFromText('MULTIPOINT EMPTY')"))
                .hasType(VARCHAR)
                .isEqualTo("");

        assertThat(assertions.function("to_encoded_polyline", "ST_GeometryFromText('MULTIPOINT (-120.2 38.5)')"))
                .hasType(VARCHAR)
                .isEqualTo("_p~iF~ps|U");

        assertThat(assertions.function("to_encoded_polyline", "ST_GeometryFromText('MULTIPOINT (-120.2 38.5, -120.95 40.7, -126.453 43.252)')"))
                .hasType(VARCHAR)
                .isEqualTo("_p~iF~ps|U_ulLnnqC_mqNvxq`@");

        assertThat(assertions.function("to_encoded_polyline", "ST_GeometryFromText('MULTIPOINT (-120.2 38.5, -120.95 40.7, -126.453 43.252, -128.318 46.102)')"))
                .hasType(VARCHAR)
                .isEqualTo("_p~iF~ps|U_ulLnnqC_mqNvxq`@oskPfgkJ");

        assertTrinoExceptionThrownBy(assertions.expression("to_encoded_polyline(ST_GeometryFromText('POINT (-120.2 38.5)'))")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT);

        assertTrinoExceptionThrownBy(assertions.expression("to_encoded_polyline(ST_GeometryFromText('MULTILINESTRING ((-122.39174 37.77701, -122.39174 37.77701))'))")::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT);
    }

    @Test
    public void testToEncodedPolylineValueRange()
    {
        assertLargeCoordinatesRoundTrip("LINESTRING (46116860184273.875 -46116860184273.88, 92233720368547.75 -92233720368547.77)");
        assertLargeCoordinatesRoundTrip("LINESTRING (40000000000000 0, 80000000000000 0, 92233720368547.77 0)");

        assertCannotEncode("LINESTRING (0 0, 1e14 0)");
        assertCannotEncode("LINESTRING (0 0, 50000000000000 -50000000000000)");
        assertCannotEncode("LINESTRING (46116860184273.88 0, 40000000000000 0)");
        assertCannotEncode("LINESTRING (0 -46116860184273.89, 0 -40000000000000)");
        assertCannotEncode("LINESTRING (0 -30000000000000, 0 30000000000000)");
        assertCannotEncode("LINESTRING (-40000000000000 0, -80000000000000 0, 80000000000000 0)");
        assertCannotEncode("LINESTRING (40000000000000 0, 80000000000000 0, 92233720368547.78 0)");
        assertCannotEncode("LINESTRING (0 -40000000000000, 0 -80000000000000, 0 -92233720368547.78)");
        assertCannotEncode("MULTIPOINT (0 0, 0 1e14)");
    }

    @Test
    public void testToEncodedPolylineNonFiniteCoordinates()
    {
        assertCannotEncode("LINESTRING (0 0, Infinity 0)");
        assertCannotEncode("LINESTRING (0 -Infinity, 0 0)");
        assertCannotEncode("LINESTRING (0 0, NaN 0)");
        assertCannotEncode("LINESTRING (0 NaN, 0 0)");
        assertCannotEncode("MULTIPOINT (0 0, 0 Infinity)");
        assertCannotEncode("MULTIPOINT (-Infinity 0, 0 0)");
    }

    private void assertCannotEncode(String wkt)
    {
        assertTrinoExceptionThrownBy(assertions.function("to_encoded_polyline", "ST_GeometryFromText('%s')".formatted(wkt))::evaluate)
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("Cannot encode polyline: value out of range");

        assertThat(assertions.expression("TRY(to_encoded_polyline(ST_GeometryFromText(wkt)))")
                .binding("wkt", "'%s'".formatted(wkt)))
                .isNull(VARCHAR);
    }

    @Test
    public void testEncodedPolylineMetadata()
    {
        assertThat(assertions.function("ST_SRID", "from_encoded_polyline('_p~iF~ps|U_ulLnnqC_mqNvxq`@')"))
                .hasType(INTEGER)
                .isEqualTo(0);

        assertThat(assertions.function("ST_CoordDim", "from_encoded_polyline('_p~iF~ps|U_ulLnnqC_mqNvxq`@')"))
                .hasType(TINYINT)
                .isEqualTo((byte) 2);

        assertThat(assertions.function("to_encoded_polyline", "ST_SetSRID(ST_GeometryFromText('LINESTRING Z (-120.2 38.5 1, -120.95 40.7 2, -126.453 43.252 3)'), 4326)"))
                .hasType(VARCHAR)
                .isEqualTo("_p~iF~ps|U_ulLnnqC_mqNvxq`@");
    }
}
