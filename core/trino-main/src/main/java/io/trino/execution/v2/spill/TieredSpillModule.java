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
package io.trino.execution.v2.spill;

import com.google.inject.Binder;
import com.google.inject.Key;
import com.google.inject.Module;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.Singleton;

import java.util.concurrent.ScheduledExecutorService;

import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.bootstrap.ClosingBinder.closingBinder;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.weakref.jmx.guice.ExportBinder.newExporter;

public class TieredSpillModule
        implements Module
{
    @Override
    public void configure(Binder binder)
    {
        binder.bind(SpillDisks.class).in(Scopes.SINGLETON);
        binder.bind(NodeDiskManager.class).in(Scopes.SINGLETON);
        binder.bind(TieredSpillStorage.class).in(Scopes.SINGLETON);
        newExporter(binder).export(TieredSpillStorage.class).withGeneratedName();
        newOptionalBinder(binder, SpillStorage.class).setBinding().to(TieredSpillStorage.class);
        newOptionalBinder(binder, SpillSegmentStore.class).setBinding().to(TieredSpillStorage.class);
        closingBinder(binder).registerExecutor(Key.get(ScheduledExecutorService.class, ForTieredSpill.class));
    }

    @Provides
    @Singleton
    @ForTieredSpill
    public static ScheduledExecutorService createScheduler()
    {
        return newSingleThreadScheduledExecutor(daemonThreadsNamed("tiered-spill"));
    }
}
