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
package io.trino.sql.gen.tile;

/// What a projection in one driver remembers about the pages that it has evaluated.
final class TileHistory
{
    private boolean otherRowFailed;

    /// Returns true if a function has failed, and possibly only for a row that does not need it.
    ///
    /// In `a + b / c`, most tiles have such a row if `c` is zero where `a` is null. An exception costs more than the calls of a whole
    /// tile, so the rest of this page and all later pages only call functions for needed rows.
    public boolean hasOtherRowFailed()
    {
        return otherRowFailed;
    }

    public void setOtherRowFailed()
    {
        otherRowFailed = true;
    }
}
