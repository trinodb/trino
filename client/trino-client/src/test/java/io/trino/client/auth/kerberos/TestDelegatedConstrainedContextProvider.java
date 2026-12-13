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
package io.trino.client.auth.kerberos;

import io.trino.client.ClientException;
import org.ietf.jgss.GSSCredential;
import org.ietf.jgss.GSSName;
import org.ietf.jgss.Oid;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestDelegatedConstrainedContextProvider
{
    @Test
    void testExpiredCredentialRejected()
    {
        DelegatedConstrainedContextProvider provider = new DelegatedConstrainedContextProvider(new TestingGssCredential(59));
        assertThatThrownBy(() -> provider.getContext("HTTP@trino.example.com"))
                .isInstanceOf(ClientException.class)
                .hasMessage("Kerberos credential is expired: 59 seconds");
    }

    private static final class TestingGssCredential
            implements GSSCredential
    {
        private final int remainingLifetime;

        private TestingGssCredential(int remainingLifetime)
        {
            this.remainingLifetime = remainingLifetime;
        }

        @Override
        public void dispose()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getRemainingLifetime()
        {
            return remainingLifetime;
        }

        @Override
        public GSSName getName()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public GSSName getName(Oid mech)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getRemainingInitLifetime(Oid mech)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getRemainingAcceptLifetime(Oid mech)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getUsage()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getUsage(Oid mech)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Oid[] getMechs()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void add(GSSName name, int initLifetime, int acceptLifetime, Oid mech, int usage)
        {
            throw new UnsupportedOperationException();
        }
    }
}
