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
package io.trino.sql.planner.v2.unnesting;

/**
 * Stops the unnesting of a subquery that the algorithm does not support. It never leaves this package.
 */
final class UnsupportedSubqueryException
        extends RuntimeException
{
    UnsupportedSubqueryException(String message)
    {
        // This is control flow, so nobody needs the stack trace
        super(message, null, false, false);
    }
}
