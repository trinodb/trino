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
package io.trino.operator.aggregation.state;

import io.trino.annotation.UsedByGeneratedCode;

/**
 * The state of one row of {@link FlatStateRows}, the base class of the generated views (see {@link FlatStateCompiler}).
 * The fields are public so that a row input function (see {@link RowInputFunctionCompiler}) can use them without a call.
 */
@UsedByGeneratedCode
public abstract class FlatStateView
{
    public final byte[] slab;
    // the offsets in the slab of the state's wide and narrow parts
    public final int wideOffset;
    public final int narrowOffset;
    // the sum of the adds to the field kept outside the row, see FlatStateFactory.PendingAdd
    public long pending;

    protected FlatStateView(byte[] slab, int wideOffset, int narrowOffset)
    {
        this.slab = slab;
        this.wideOffset = wideOffset;
        this.narrowOffset = narrowOffset;
    }
}
