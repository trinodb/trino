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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableMap;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.lang.String.format;
import static java.lang.invoke.MethodHandles.lookup;
import static java.lang.invoke.MethodHandles.privateLookupIn;
import static java.util.Objects.requireNonNull;

public final class IsolatedClass
{
    private IsolatedClass() {}

    // the bytes of the isolated framework classes never change at runtime, so each
    // isolation reuses one cached copy instead of re-reading the class file resource
    private static final ClassValue<byte[]> BYTECODE = new ClassValue<>()
    {
        @Override
        protected byte[] computeValue(Class<?> clazz)
        {
            try (InputStream stream = clazz.getClassLoader().getResourceAsStream(clazz.getName().replace('.', '/') + ".class")) {
                checkArgument(stream != null, "Could not obtain byte code for class %s", clazz.getName());
                return stream.readAllBytes();
            }
            catch (IOException e) {
                throw new RuntimeException(format("Could not obtain byte code for class %s", clazz.getName()), e);
            }
        }
    };

    public static <T> Class<? extends T> isolateClass(
            ClassLoader parentClassLoader,
            Class<T> publicBaseClass,
            Class<? extends T> implementationClass,
            Class<?>... additionalClasses)
    {
        requireNonNull(parentClassLoader, "parentClassLoader is null");
        ImmutableMap.Builder<String, byte[]> builder = ImmutableMap.builder();
        builder.put(implementationClass.getName(), BYTECODE.get(implementationClass));
        for (Class<?> additionalClass : additionalClasses) {
            builder.put(additionalClass.getName(), BYTECODE.get(additionalClass));
        }

        // load classes into a private class loader
        IsolatedClassLoader isolatedClassLoader = new IsolatedClassLoader(parentClassLoader, builder.buildOrThrow());
        Class<?> isolatedClass = isolatedClassLoader.defineClasses(implementationClass.getName());

        // verify the isolated class
        checkArgument(isolatedClass != null, "Could load class %s", implementationClass.getName());
        checkArgument(publicBaseClass.isAssignableFrom(isolatedClass),
                "Error isolating class %s, newly loaded class is not a sub type of %s",
                implementationClass.getName(),
                publicBaseClass.getName());
        checkState(isolatedClass != implementationClass, "Isolation failed");

        return isolatedClass.asSubclass(publicBaseClass);
    }

    /**
     * Isolates a single self-contained class as a hidden class: a fresh Klass with fresh
     * JIT profiles, like {@link #isolateClass}, but without a class loader per copy. The
     * copy unloads together with its instances instead of waiting for a loader to become
     * unreachable. Only fits classes with no isolated companions: name-coupled groups
     * need the shared class loader for their cross-references to resolve to the copies.
     */
    public static <T> Class<? extends T> isolateHiddenClass(Class<T> publicBaseClass, Class<? extends T> implementationClass)
    {
        checkArgument(publicBaseClass.isAssignableFrom(implementationClass),
                "Error isolating class %s, class is not a sub type of %s",
                implementationClass.getName(),
                publicBaseClass.getName());

        try {
            Class<?> isolatedClass = privateLookupIn(implementationClass, lookup())
                    .defineHiddenClass(BYTECODE.get(implementationClass), false)
                    .lookupClass();
            return isolatedClass.asSubclass(publicBaseClass);
        }
        catch (IllegalAccessException e) {
            throw new RuntimeException(format("Could not isolate class %s", implementationClass.getName()), e);
        }
    }

    private static final class IsolatedClassLoader
            extends ClassLoader
    {
        private volatile Map<String, byte[]> pendingClasses;

        public IsolatedClassLoader(ClassLoader parentClassLoader, Map<String, byte[]> classes)
        {
            super(parentClassLoader);
            this.pendingClasses = classes;
        }

        public Class<?> defineClasses(String implementationClassName)
        {
            Map<String, byte[]> classes = pendingClasses;
            try {
                Class<?> implementationClass = null;
                for (String name : classes.keySet()) {
                    try {
                        Class<?> defined = loadClass(name);
                        if (name.equals(implementationClassName)) {
                            implementationClass = defined;
                        }
                    }
                    catch (ClassNotFoundException e) {
                        throw new RuntimeException(e);
                    }
                }
                return implementationClass;
            }
            finally {
                pendingClasses = null;
            }
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve)
                throws ClassNotFoundException
        {
            synchronized (getClassLoadingLock(name)) {
                Class<?> loaded = findLoadedClass(name);
                if (loaded != null) {
                    if (resolve) {
                        resolveClass(loaded);
                    }
                    return loaded;
                }

                Map<String, byte[]> classes = pendingClasses;
                byte[] bytecode = classes != null ? classes.get(name) : null;
                if (bytecode != null) {
                    Class<?> defined = defineClass(name, bytecode, 0, bytecode.length);
                    if (resolve) {
                        resolveClass(defined);
                    }
                    return defined;
                }

                Class<?> parentClass = getParent().loadClass(name);
                if (resolve) {
                    resolveClass(parentClass);
                }
                return parentClass;
            }
        }
    }
}
