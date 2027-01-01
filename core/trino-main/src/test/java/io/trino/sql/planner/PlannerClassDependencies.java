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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableSetMultimap;
import com.google.common.collect.SetMultimap;
import com.google.common.reflect.ClassPath;
import com.google.common.reflect.ClassPath.ClassInfo;

import java.io.IOException;
import java.lang.classfile.ClassFile;
import java.lang.classfile.constantpool.Utf8Entry;
import java.util.function.Predicate;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;
import java.util.stream.StreamSupport;

public final class PlannerClassDependencies
{
    // The names of classes, also as part of a descriptor or signature
    private static final Pattern PLANNER_CLASS = Pattern.compile("io/trino/sql/planner/[\\w/]+");

    private PlannerClassDependencies() {}

    /**
     * Finds the classes of the planner that the production classes of a package and its subpackages use.
     */
    public static SetMultimap<String, String> plannerDependencies(Class<?> memberOfPackage, Predicate<String> dependencyFilter)
            throws IOException
    {
        // Tests may use any class
        String productionClasses = memberOfPackage.getProtectionDomain().getCodeSource().getLocation().getPath();
        ImmutableSetMultimap.Builder<String, String> dependencies = ImmutableSetMultimap.builder();
        for (ClassInfo classInfo : ClassPath.from(memberOfPackage.getClassLoader()).getAllClasses()) {
            if ((classInfo.getPackageName() + ".").startsWith(memberOfPackage.getPackageName() + ".") && classInfo.url().getPath().contains(productionClasses)) {
                StreamSupport.stream(ClassFile.of().parse(classInfo.asByteSource().read()).constantPool().spliterator(), false)
                        .filter(Utf8Entry.class::isInstance)
                        .flatMap(entry -> PLANNER_CLASS.matcher(((Utf8Entry) entry).stringValue()).results())
                        .map(MatchResult::group)
                        .map(name -> name.replace('/', '.'))
                        .filter(dependencyFilter)
                        .forEach(name -> dependencies.put(classInfo.getName(), name));
            }
        }
        return dependencies.build();
    }
}
