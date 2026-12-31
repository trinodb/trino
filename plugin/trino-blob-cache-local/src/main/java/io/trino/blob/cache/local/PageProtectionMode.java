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
package io.trino.blob.cache.local;

/**
 * How pages are protected on disk. Exactly one applies, as encryption also detects all damage.
 */
public enum PageProtectionMode
{
    /**
     * Only detects blocks that are missing or misplaced, which is most but not all of what a power loss
     * can leave behind. Changed data is not noticed.
     */
    NONE,
    /**
     * Detects all accidental damage.
     */
    CHECKSUM,
    /**
     * Makes pages unreadable without the key, and detects all damage and manipulation.
     */
    ENCRYPTED,
}
