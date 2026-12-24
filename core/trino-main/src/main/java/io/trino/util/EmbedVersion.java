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

import com.google.inject.Inject;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.trino.spi.NodeVersion;
import io.trino.spi.VersionEmbedder;

import java.lang.invoke.MethodHandle;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.util.CompilerUtils.defineNamedClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.CompilerUtils.returnExpression;
import static io.trino.util.CompilerUtils.toJavaIdentifierString;
import static io.trino.util.Reflection.constructorMethodHandle;
import static java.lang.String.format;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

public class EmbedVersion
        implements VersionEmbedder
{
    // Cap normalized version by modified UTF-8 bytes well below the JVM 65,535-byte class name
    // limit so the package, prefix, and "___Runnable"/"___Callable" suffixes are never truncated
    // off and colliding long versions share a single cached class pair.
    private static final int MAX_VERSION_NAME_BYTES = 50_000;

    // the version classes are named, and a name can only be defined once in the shared
    // generated class loader, so instances with the same version share the classes
    private static final ConcurrentMap<String, VersionClasses> CLASSES = new ConcurrentHashMap<>();

    private record VersionClasses(Class<?> runnableClass, Class<?> callableClass) {}

    private final MethodHandle runnableConstructor;
    private final MethodHandle callableConstructor;

    @Inject
    public EmbedVersion(NodeVersion version)
    {
        this(version.version());
    }

    public EmbedVersion(String version)
    {
        // two version strings can normalize to the same generated class name (e.g. through
        // non-identifier characters or length truncation), so key the shared map on the
        // normalized, bounded version string to avoid duplicate class definition failures.
        String normalizedVersion = normalizeVersion(version);
        VersionClasses classes = CLASSES.computeIfAbsent(normalizedVersion, EmbedVersion::createClasses);
        this.runnableConstructor = constructorMethodHandle(classes.runnableClass(), Runnable.class);
        this.callableConstructor = constructorMethodHandle(classes.callableClass(), Callable.class);
    }

    private static String normalizeVersion(String version)
    {
        String normalized = toJavaIdentifierString(String.valueOf(version));
        int encodedBytes = 0;
        for (int index = 0; index < normalized.length(); index++) {
            char ch = normalized.charAt(index);
            int charBytes;
            if (ch >= 0x0001 && ch <= 0x007F) {
                charBytes = 1;
            }
            else if (ch <= 0x07FF) {
                charBytes = 2;
            }
            else {
                charBytes = 3;
            }
            if (encodedBytes + charBytes > MAX_VERSION_NAME_BYTES) {
                return normalized.substring(0, index);
            }
            encodedBytes += charBytes;
        }
        return normalized;
    }

    private static VersionClasses createClasses(String normalizedVersion)
    {
        return new VersionClasses(
                createWrapperClass(format("Trino_%s___Runnable", normalizedVersion), Runnable.class, "run", void.class),
                createWrapperClass(format("Trino_%s___Callable", normalizedVersion), Callable.class, "call", Object.class));
    }

    private static Class<?> createWrapperClass(String baseClassName, Class<?> interfaceType, String methodName, Class<?> returnType)
    {
        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc(baseClassName))
                .access(PUBLIC, FINAL)
                .addInterface(interfaceType);

        FieldDefinition field = classDefinition.field("delegate", interfaceType)
                .access(PRIVATE, FINAL)
                .build();

        Parameter parameter = arg("delegate", interfaceType);
        MethodDefinition constructor = classDefinition.constructor(parameter)
                .access(PUBLIC);
        constructor.body()
                .invokeSuperConstructor()
                .append(constructor.thisVariable().setField(field, parameter))
                .ret();

        MethodDefinition method = classDefinition.method(methodName, returnType)
                .access(PUBLIC);
        returnExpression(method.body(), method.thisVariable().getField(field).invoke(methodName, returnType));

        // defined as a named class: the version bearing name must stay visible in stack
        // traces, which hidden class frames are not
        return defineNamedClass(classDefinition.build(), interfaceType);
    }

    @Override
    public Runnable embedVersion(Runnable runnable)
    {
        requireNonNull(runnable, "runnable is null");
        try {
            return (Runnable) runnableConstructor.invoke(runnable);
        }
        catch (Throwable throwable) {
            throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    @Override
    public <T> Callable<T> embedVersion(Callable<T> callable)
    {
        requireNonNull(callable, "callable is null");
        try {
            @SuppressWarnings("unchecked")
            Callable<T> wrapped = (Callable<T>) callableConstructor.invoke(callable);
            return wrapped;
        }
        catch (Throwable throwable) {
            throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    public static EmbedVersion testingVersionEmbedder()
    {
        return new EmbedVersion("testversion");
    }
}
