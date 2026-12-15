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
package io.trino.geospatial;

import org.junit.jupiter.api.Test;

import static java.lang.Math.nextDown;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRectangle
{
    @Test
    public void testClamp()
    {
        Rectangle rectangle = new Rectangle(-1, 2, 3, 5);

        assertThat(rectangle.clampX(0.5)).isEqualTo(0.5);
        assertThat(rectangle.clampX(-1)).isEqualTo(-1);
        assertThat(rectangle.clampX(-7)).isEqualTo(-1);
        assertThat(rectangle.clampX(Double.NEGATIVE_INFINITY)).isEqualTo(-1);
        assertThat(rectangle.clampX(3)).isEqualTo(nextDown(3.0));
        assertThat(rectangle.clampX(7)).isEqualTo(nextDown(3.0));
        assertThat(rectangle.clampX(Double.POSITIVE_INFINITY)).isEqualTo(nextDown(3.0));
        assertThat(rectangle.clampX(Double.NaN)).isNaN();

        assertThat(rectangle.clampY(4)).isEqualTo(4);
        assertThat(rectangle.clampY(2)).isEqualTo(2);
        assertThat(rectangle.clampY(0)).isEqualTo(2);
        assertThat(rectangle.clampY(5)).isEqualTo(nextDown(5.0));
        assertThat(rectangle.clampY(9)).isEqualTo(nextDown(5.0));
    }
}
