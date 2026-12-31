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
package io.trino.execution.v2;

import com.google.errorprone.annotations.ThreadSafe;
import io.trino.metadata.Split;

/**
 * One receiver per remote source pipeline. Locations may arrive before the first
 * reader starts and after the last one binds. Only noMoreSplits ends delivery.
 */
@ThreadSafe
public interface RemoteSplitReceiver
{
    void addSplit(Split split);

    void noMoreSplits();
}
