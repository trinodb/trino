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
package io.trino.filesystem.viewfs;

import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.AbstractTestTrinoFileSystem;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.filesystem.viewfs.ViewFsConfiguration.ParseResult;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

public class TestViewFileSystem
        extends AbstractTestTrinoFileSystem
{
    private MemoryFileSystem memoryFileSystem;
    private TrinoFileSystem viewFileSystem;

    @BeforeAll
    void setUp()
    {
        memoryFileSystem = new MemoryFileSystem();
        ViewFsConfiguration configuration = ((ParseResult.Supported) ViewFsConfiguration.parse(ImmutableMap.of(
                "fs.viewfs.mounttable.cluster.linkMergeSlash", "memory:///mounted"))).configuration();
        viewFileSystem = new ViewFileSystem(configuration, memoryFileSystem);
    }

    @AfterAll
    void tearDown()
    {
        viewFileSystem = null;
        memoryFileSystem = null;
    }

    @Override
    protected boolean isHierarchical()
    {
        return false;
    }

    @Override
    protected boolean normalizesListFilesResult()
    {
        return true;
    }

    @Override
    protected TrinoFileSystem getFileSystem()
    {
        return viewFileSystem;
    }

    @Override
    protected Location getRootLocation()
    {
        return Location.of("viewfs://cluster/");
    }

    @Override
    protected void verifyFileSystemIsEmpty()
    {
        assertThat(memoryFileSystem.isEmpty()).isTrue();
    }

    @Test
    @Override
    public void testPaths()
            throws IOException
    {
        // ViewFS normalizes virtual "." and ".." path segments and rejects traversal above root
        testPathHierarchical();
    }
}
