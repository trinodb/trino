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
package io.trino.parquet.reader;

import io.trino.memory.context.LocalMemoryContext;
import io.trino.parquet.PresenceField;
import io.trino.parquet.reader.decoders.ValueDecoder.LevelsDecoderProvider;

import java.util.Optional;

import static io.trino.parquet.reader.flat.RowRangesIterator.createRowRangesIterator;
import static java.util.Objects.requireNonNull;

/**
 * Reads only definition and repetition levels from a Parquet column without decoding values or dictionaries.
 * Used to determine parent struct presence when all projected children of a struct are absent from the file.
 */
final class LevelsOnlyColumnReader
        implements LevelsReader
{
    private final NestedLevelReader levelReader;

    LevelsOnlyColumnReader(PresenceField field, LevelsDecoderProvider levelsDecoderProvider, LocalMemoryContext memoryContext)
    {
        requireNonNull(field, "field is null");
        this.levelReader = new NestedLevelReader(
                field.descriptor(),
                field.descriptor().getMaxDefinitionLevel(),
                field.descriptor().getMaxRepetitionLevel(),
                levelsDecoderProvider,
                memoryContext,
                false);
    }

    @Override
    public void close()
    {
        levelReader.close();
    }

    @Override
    public boolean hasPageReader()
    {
        return levelReader.hasPageReader();
    }

    @Override
    public int getDataPageReadCount()
    {
        return levelReader.getDataPageReadCount();
    }

    @Override
    public void setPageReader(PageReader pageReader, Optional<FilteredRowRanges> rowRanges)
    {
        levelReader.setPageReader(pageReader, createRowRangesIterator(rowRanges));
        pageReader.skipDictionaryPage();
    }

    @Override
    public void prepareNextRead(int batchSize)
    {
        levelReader.prepareNextRead(batchSize);
    }

    @Override
    public ColumnLevels readLevels()
    {
        return levelReader.readLevels();
    }
}
