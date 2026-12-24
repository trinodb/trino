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

import io.trino.operator.project.SelectedPositions;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.gen.tile.TileProgram.Load;
import io.trino.sql.gen.tile.TileProgram.Scratch;
import jakarta.annotation.Nullable;

import static io.trino.operator.project.RowFieldPageProjection.getRowField;
import static io.trino.sql.gen.tile.TileLoader.createTileLoader;

/// The registers of a program for one page.
///
/// The register of a column is filled when a step first reads it in a tile. As in the row-wise code, a column that no row
/// needs is therefore never loaded from the page, which can be expensive.
final class TileRegisters
{
    private final SourcePage page;
    private final SelectedPositions selectedPositions;
    private final int capacity;
    private final TileRegister[] registers;
    /// By register, and null for registers that are not a column.
    private final Column[] columns;
    private int start;
    private int length;

    public TileRegisters(TileProgram program, SourcePage page, SelectedPositions selectedPositions, int capacity)
    {
        this.page = page;
        this.selectedPositions = selectedPositions;
        this.capacity = capacity;

        registers = new TileRegister[program.registerCount()];
        for (int register = 0; register < registers.length; register++) {
            registers[register] = new TileRegister();
        }
        for (TileProgram.Constant constant : program.constants()) {
            registers[constant.register()].setValues(constant.storage(), constant.values(), 0);
            registers[constant.register()].setValidity(constant.validity(), 0);
        }
        for (Scratch scratch : program.scratch()) {
            registers[scratch.register()].setValues(scratch.storage(), scratch.storage().allocate(capacity), 0);
        }
        columns = new Column[registers.length];
        for (Load load : program.loads()) {
            columns[load.register()] = new Column(load);
        }
    }

    public void startTile(int start, int length)
    {
        this.start = start;
        this.length = length;
    }

    /// Returns a register to read, which loads its rows if it is a column.
    public TileRegister read(int register)
    {
        Column column = columns[register];
        if (column != null) {
            column.load(registers[register]);
        }
        return registers[register];
    }

    /// Returns a register to write.
    public TileRegister output(int register)
    {
        return registers[register];
    }

    private final class Column
    {
        private final Load load;
        @Nullable
        private TileLoader loader;
        private int loadedStart = -1;

        private Column(Load load)
        {
            this.load = load;
        }

        private void load(TileRegister register)
        {
            if (loadedStart == start) {
                return;
            }
            if (loader == null) {
                loader = createTileLoader(register, load.zeroOffset(), getRowField(page.getBlock(load.channel()), load.fields()), selectedPositions, capacity);
            }
            loader.load(start, length);
            loadedStart = start;
        }
    }
}
