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
import org.ietf.jgss.GSSException;
import org.ietf.jgss.GSSName;
import org.ietf.jgss.Oid;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDelegatedConstrainedContextProvider
{
    @Test
    void testExpiredCredentialRejected()
    {
        DelegatedConstrainedContextProvider provider = new DelegatedConstrainedContextProvider(new TestingGssCredential(() -> 59));
        assertThatThrownBy(() -> provider.getContext("HTTP@trino.example.com"))
                .isInstanceOf(ClientException.class)
                .hasMessage("Kerberos credential is expired: 59 seconds");

        DelegatedConstrainedContextProvider zeroLifetimeProvider = new DelegatedConstrainedContextProvider(new TestingGssCredential(() -> 0));
        assertThatThrownBy(() -> zeroLifetimeProvider.getContext("HTTP@trino.example.com"))
                .isInstanceOf(ClientException.class)
                .hasMessage("Kerberos credential is expired: 0 seconds");
    }

    @Test
    void testRemainingLifetimeExceptionsPropagated()
    {
        GSSException gssException = new GSSException(GSSException.NO_CRED);
        DelegatedConstrainedContextProvider gssProvider = new DelegatedConstrainedContextProvider(new TestingGssCredential(() -> {
            throw gssException;
        }));
        assertThatThrownBy(() -> gssProvider.getContext("HTTP@trino.example.com"))
                .isSameAs(gssException);

        IllegalStateException disposedException = new IllegalStateException("This credential is no longer valid");
        DelegatedConstrainedContextProvider disposedProvider = new DelegatedConstrainedContextProvider(new TestingGssCredential(() -> {
            throw disposedException;
        }));
        assertThatThrownBy(() -> disposedProvider.getContext("HTTP@trino.example.com"))
                .isSameAs(disposedException);
    }

    @FunctionalInterface
    private interface LifetimeSupplier
    {
        int getRemainingLifetime()
                throws GSSException;
    }

    private static final class TestingGssCredential
            implements GSSCredential
    {
        private final LifetimeSupplier lifetimeSupplier;

        private TestingGssCredential(LifetimeSupplier lifetimeSupplier)
        {
            this.lifetimeSupplier = lifetimeSupplier;
        }

        @Override
        public void dispose()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getRemainingLifetime()
                throws GSSException
        {
            return lifetimeSupplier.getRemainingLifetime();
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
