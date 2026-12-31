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
package io.trino.parquet.writer;

/// Decides which variant columns of a file are shredded. A schema that is given to the writer already shredded is always used.
public enum VariantShreddingMode
{
    /// Write all variants in binary form.
    DISABLED,
    /// Shred a variant the way it is shredded in the input. The schema of the file is the schema of the first shredded page,
    /// which must be among the first pages of the file: the writer buffers pages until it knows the schema of every variant,
    /// up to 4096 rows or 4 MiB, and at most half a row group. A variant without a shredded page by then is written in binary
    /// form in the whole file.
    PRESERVE,
    /// Choose the shredding schema from the values in the first pages of the file, up to the same limit.
    AUTO,
}
