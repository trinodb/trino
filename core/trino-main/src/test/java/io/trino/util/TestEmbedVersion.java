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
package io.trino.util;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestEmbedVersion
{
    private final EmbedVersion embedVersion = new EmbedVersion("123-some-test-version");

    @Test
    public void testEmbedVersionInRunnable()
    {
        AtomicInteger counter = new AtomicInteger();
        embedVersion.embedVersion((Runnable) counter::incrementAndGet).run();
        assertThat(counter.get()).isEqualTo(1);

        assertThatThrownBy(() ->
                embedVersion.embedVersion((Runnable) () -> {
                    throw new RuntimeException("Zonky zonk");
                }).run())
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Zonky zonk")
                .hasStackTraceContaining("at io.trino.$gen.Trino_123_some_test_version___Runnable.run");
    }

    @Test
    public void testEmbedVersionInCallable()
            throws Exception
    {
        AtomicInteger counter = new AtomicInteger();
        String value = embedVersion.embedVersion(() -> {
            return "abc" + counter.incrementAndGet();
        }).call();
        assertThat(value).isEqualTo("abc1");
        assertThat(counter.get()).isEqualTo(1);

        assertThatThrownBy(() ->
                embedVersion.embedVersion((Callable<String>) () -> {
                    throw new RuntimeException("Zonky zonk");
                }).call())
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Zonky zonk")
                .hasStackTraceContaining("at io.trino.$gen.Trino_123_some_test_version___Callable.call")
                .hasNoCause();

        assertThatThrownBy(() ->
                embedVersion.embedVersion((Callable<String>) () -> {
                    throw new IOException("a checked exception");
                }).call())
                .isInstanceOf(IOException.class)
                .hasMessage("a checked exception")
                .hasStackTraceContaining("at io.trino.$gen.Trino_123_some_test_version___Callable.call")
                .hasNoCause();
    }

    @Test
    public void testCollidingVersionNamesShareClasses()
    {
        // "collision-1-0" and "collision-1_0" normalize to the same generated class name;
        // constructing embedders for both must not attempt to define that name twice
        EmbedVersion first = new EmbedVersion("collision-1-0");
        EmbedVersion second = new EmbedVersion("collision-1_0");

        AtomicInteger counter = new AtomicInteger();
        Runnable firstWrapped = first.embedVersion((Runnable) counter::incrementAndGet);
        Runnable secondWrapped = second.embedVersion((Runnable) counter::incrementAndGet);

        // the two versions normalize to the same class name, so they must share one class
        assertThat(secondWrapped.getClass()).isSameAs(firstWrapped.getClass());

        firstWrapped.run();
        secondWrapped.run();
        assertThat(counter.get()).isEqualTo(2);
    }

    @Test
    public void testGeneratedTopologyStackWalkerAndThreadName()
            throws Exception
    {
        AtomicInteger counter = new AtomicInteger();
        AtomicReference<StackWalker.StackFrame> runnableFrame = new AtomicReference<>();
        String threadName = Thread.currentThread().getName();
        Runnable wrappedRunnable = embedVersion.embedVersion((Runnable) () -> {
            counter.incrementAndGet();
            runnableFrame.set(generatedFrame("run"));
            assertThat(Thread.currentThread().getName()).isEqualTo(threadName);
        });

        assertThat(wrappedRunnable.getClass().isHidden()).isFalse();
        assertThat(wrappedRunnable.getClass().getInterfaces()).containsExactly(Runnable.class);
        wrappedRunnable.run();
        wrappedRunnable.run();
        assertThat(counter).hasValue(2);
        assertThat(runnableFrame.get().getClassName()).isEqualTo(wrappedRunnable.getClass().getName());
        assertThat(runnableFrame.get().getMethodName()).isEqualTo("run");

        Runnable secondRunnable = embedVersion.embedVersion((Runnable) () -> {});
        assertThat(secondRunnable).isNotSameAs(wrappedRunnable);
        assertThat(secondRunnable.getClass()).isSameAs(wrappedRunnable.getClass());

        AtomicReference<StackWalker.StackFrame> callableFrame = new AtomicReference<>();
        Callable<String> wrappedCallable = embedVersion.embedVersion(() -> {
            callableFrame.set(generatedFrame("call"));
            return null;
        });
        assertThat(wrappedCallable.getClass().isHidden()).isFalse();
        assertThat(wrappedCallable.getClass().getInterfaces()).containsExactly(Callable.class);
        assertThat(wrappedCallable.call()).isNull();
        assertThat(callableFrame.get().getClassName()).isEqualTo(wrappedCallable.getClass().getName());
        assertThat(callableFrame.get().getMethodName()).isEqualTo("call");
    }

    @Test
    public void testErrorPropagationNullAndLongVersionTruncation()
            throws Exception
    {
        AtomicReference<Error> error = new AtomicReference<>();
        assertThatThrownBy(() -> embedVersion.embedVersion((Runnable) () -> {
            error.set(new AssertionError("boom"));
            throw error.get();
        }).run())
                .isSameAs(error.get())
                .hasStackTraceContaining("at io.trino.$gen.Trino_123_some_test_version___Runnable.run");

        assertThatThrownBy(() -> embedVersion.embedVersion((Runnable) null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("runnable is null");
        assertThatThrownBy(() -> embedVersion.embedVersion((Callable<Object>) null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("callable is null");

        assertThat(new EmbedVersion((String) null).embedVersion((Runnable) () -> {}).getClass().getName())
                .startsWith("io.trino.$gen.Trino_null___Runnable");
        assertThat(new EmbedVersion("").embedVersion((Runnable) () -> {}).getClass().getName())
                .startsWith("io.trino.$gen.Trino____Runnable");
        assertThat(new EmbedVersion("a-b.c+d /?").embedVersion((Runnable) () -> {}).getClass().getName())
                .startsWith("io.trino.$gen.Trino_a_b_c_d_____");

        // Long versions exceeding the truncation limit must preserve both ___Runnable and ___Callable
        // suffixes without colliding with each other, and two long versions sharing their truncated
        // prefix must reuse the same cached class pair.
        String longPrefix = "v".repeat(60_000);
        EmbedVersion firstLong = new EmbedVersion(longPrefix + "_one");
        EmbedVersion secondLong = new EmbedVersion(longPrefix + "_two");
        Runnable longRunnable = firstLong.embedVersion((Runnable) () -> {});
        Callable<String> longCallable = firstLong.embedVersion(() -> "ok");
        assertThat(longRunnable.getClass().getName()).contains("___Runnable");
        assertThat(longCallable.getClass().getName()).contains("___Callable");
        assertThat(longRunnable.getClass()).isNotSameAs(longCallable.getClass());
        assertThat(longRunnable.getClass().getName().length()).isLessThanOrEqualTo(57_343);
        assertThat(secondLong.embedVersion((Runnable) () -> {}).getClass()).isSameAs(longRunnable.getClass());
        assertThat(longCallable.call()).isEqualTo("ok");

        // Characters like \u4e00 encode to 3 bytes each in modified UTF-8, so byte-based truncation
        // must keep the full class name within the JVM's 65,535-byte limit.
        String longNonAscii = "\u4e00".repeat(30_000);
        Runnable nonAsciiRunnable = new EmbedVersion(longNonAscii + "_one").embedVersion((Runnable) () -> {});
        Callable<String> nonAsciiCallable = new EmbedVersion(longNonAscii + "_two").embedVersion(() -> "ok");
        assertThat(nonAsciiRunnable.getClass().getName()).contains("___Runnable");
        assertThat(nonAsciiCallable.getClass().getName()).contains("___Callable");
        assertThat(nonAsciiCallable.call()).isEqualTo("ok");
    }

    private static StackWalker.StackFrame generatedFrame(String methodName)
    {
        return StackWalker.getInstance().walk(frames -> frames
                .filter(frame -> frame.getClassName().startsWith("io.trino.$gen.Trino_"))
                .filter(frame -> frame.getMethodName().equals(methodName))
                .findFirst()
                .orElseThrow());
    }
}
