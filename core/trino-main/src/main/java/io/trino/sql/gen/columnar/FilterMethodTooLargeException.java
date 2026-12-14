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

/**
 * A generated filter method too large to JIT compile or define, so the filter is evaluated row by row.
 */
final class FilterMethodTooLargeException
        extends UnsupportedOperationException
{
    FilterMethodTooLargeException()
    {
        super("Columnar filter method is too large to JIT compile or define");
    }
}
