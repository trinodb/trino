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
package io.trino.filesystem.oci;

import com.oracle.bmc.model.BmcException;
import io.trino.filesystem.TrinoFileSystemException;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;

import static com.google.common.base.Throwables.getCausalChain;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.net.HttpURLConnection.HTTP_PRECON_FAILED;

final class OciExceptions
{
    private static final int HTTP_RANGE_NOT_SATISFIABLE = 416;

    private OciExceptions() {}

    /**
     * Translates an OCI SDK exception into an {@link IOException}, classifying it at throw time:
     * fatal errors (for example a {@code 403 Forbidden}) become a {@link TrinoFileSystemException}
     * so that callers stop retrying, while transient errors (throttling, {@code 5xx}, client side IO
     * errors) surface as a plain {@link IOException} so that callers may retry.
     */
    static IOException handleOciException(BmcException exception, String message)
    {
        // the SDK keeps the InterruptedException of an interrupted request, or the InterruptedIOException of an interrupted body read, among the causes
        if (getCausalChain(exception).stream().anyMatch(OciExceptions::isInterrupt)) {
            Thread.currentThread().interrupt();
            InterruptedIOException interruptedException = new InterruptedIOException(message);
            interruptedException.initCause(exception);
            return interruptedException;
        }
        if (isUnrecoverable(exception)) {
            return new TrinoFileSystemException(message, exception);
        }
        return new IOException(message, exception);
    }

    static boolean isInterrupt(Throwable throwable)
    {
        // a SocketTimeoutException is an InterruptedIOException, but reports a timeout
        return throwable instanceof InterruptedException || (throwable instanceof InterruptedIOException && !(throwable instanceof SocketTimeoutException));
    }

    static boolean isNotFound(BmcException exception)
    {
        return exception.getStatusCode() == HTTP_NOT_FOUND;
    }

    static boolean isObjectNotFound(BmcException exception)
    {
        return isNotFound(exception) && "ObjectNotFound".equals(exception.getServiceCode());
    }

    static boolean isPreconditionFailed(BmcException exception)
    {
        return exception.getStatusCode() == HTTP_PRECON_FAILED;
    }

    static boolean isRangeNotSatisfiable(BmcException exception)
    {
        return exception.getStatusCode() == HTTP_RANGE_NOT_SATISFIABLE;
    }

    private static boolean isUnrecoverable(BmcException exception)
    {
        // Client-side errors (IO errors, connection resets, ...) and timeouts are transient and worth retrying.
        if (exception.isClientSide() || exception.isTimeout()) {
            return false;
        }
        return switch (exception.getStatusCode()) {
            case 408, 429 -> false;
            default -> exception.getStatusCode() < 500;
        };
    }
}
