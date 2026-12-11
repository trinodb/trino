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
import io.airlift.classfile.BytecodeExpression;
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
import static io.airlift.classfile.DescriptorUtils.classDesc;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.util.CompilerUtils.defineNamedClass;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static io.trino.util.CompilerUtils.makeClassDesc;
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
    private final MethodHandle runnableConstructor;
    private final MethodHandle callableConstructor;

    @Inject
    public EmbedVersion(NodeVersion version)
    {
        this(version.version());
    }

    // the version classes are named, and a name can only be defined once in the shared
    // generated class loader, so instances with the same version share the classes
    private static final ConcurrentMap<String, VersionClasses> CLASSES = new ConcurrentHashMap<>();

    private record VersionClasses(Class<?> runnableClass, Class<?> callableClass) {}

    public EmbedVersion(String version)
    {
        // two version strings can normalize to the same generated class name (e.g. through
        // non-identifier characters), so key the shared map on the normalized base name
        // rather than the raw version to avoid a duplicate class definition failure. The key
        // omits the suffix makeClassDesc appends when class dumping is on, which is unique
        // per call and would otherwise make every instance miss and leak a class pair.
        String classKey = toJavaIdentifierString(format("Trino_%s___Runnable", version));
        VersionClasses classes = CLASSES.computeIfAbsent(classKey, _ -> createClasses(version));
        this.runnableConstructor = constructorMethodHandle(classes.runnableClass(), Runnable.class);
        this.callableConstructor = constructorMethodHandle(classes.callableClass(), Callable.class);
    }

    private static VersionClasses createClasses(String version)
    {
        return new VersionClasses(
                createWrapperClass(format("Trino_%s___Runnable", version), Runnable.class, "run", void.class),
                createWrapperClass(format("Trino_%s___Callable", version), Callable.class, "call", Object.class));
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
                .comment("super();")
                .invokeSuperConstructor()
                .append(constructor.thisVariable().setField(field, parameter))
                .ret();

        MethodDefinition method = classDefinition.method(methodName, returnType)
                .access(PUBLIC);
        if (isClassDumpEnabled()) {
            method.body().comment("delegate.%s();".formatted(methodName));
        }
        BytecodeExpression delegateCall = method.thisVariable()
                .getField(field)
                .invokeInterface(classDesc(interfaceType), methodName, methodType(returnType));
        if (returnType == void.class) {
            method.body().append(delegateCall).ret();
        }
        else {
            method.body().ret(delegateCall);
        }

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
