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
package io.trino.execution.executor.scheduler;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestReservation
{
    @Test
    public void testFailedRegisterReturnsSlot()
    {
        Reservation<String> reservation = new Reservation<>(2);
        assertThat(reservation.tryReserve()).isTrue();
        reservation.register("T1");

        assertThat(reservation.tryReserve()).isTrue();
        assertThatThrownBy(() -> reservation.register("T1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Already acquired: T1");
        assertThat(reservation.availableSlots()).isEqualTo(1);
        assertThat(reservation.reservations()).containsExactly("T1");

        reservation.release("T1");
        assertThat(reservation.availableSlots()).isEqualTo(2);
    }
}
