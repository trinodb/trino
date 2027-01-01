# Development

In this document you can find information about developing Trino.

* [Trino organization](#trino-organization)
* [Trino developer guide](#trino-developer-guide)
* [Code style](#code-style)
* [Configuration and session properties](#configuration-and-session-properties)
* [Building](#building)
* [Running benchmarks](#running-benchmarks)
* [Additional IDE configuration](#additional-ide-configuration)
* [Building docs](#building-docs)
* [Building the Web UI](#building-the-web-ui)
* [Releases](#releases)

## Trino organization

Learn about development for all Trino organization projects:

* [Vision](https://trino.io/development/vision)
* [Contribution process](https://trino.io/development/process#contribution-process)
* [Pull request and commit guidelines](https://trino.io/development/process#pull-request-and-commit-guidelines)
* [Release note guidelines](https://trino.io/development/process#release-note-guidelines)

Further information in the [development section of the
website](https://trino.io/development) includes different roles, like
contributors, reviewers, and maintainers, related processes, and other aspects.

## Trino developer guide

See [the Trino developer guide](https://trino.io/docs/current/develop.html) for
information about the SPI, implementing connectors and other plugins,
the client protocol, writing tests and other lower level details.

## Code Style

We recommend you use IntelliJ as your IDE. Code style is managed through [airstyle](https://github.com/airlift/airstyle) and the shared [Airlift codestyle](https://github.com/airlift/codestyle) conventions.

To run airstyle and other maven checks before opening a PR, see [Building](#building).

In addition to those you should also adhere to the following:

### Readability

The purpose of code style rules is to maintain code readability and developer
efficiency when working with the code. All the code style rules explained below
are good guidelines to follow but there may be exceptional situations where we
purposefully depart from them. When readability and code style rule are at odds,
the readability is more important.

### Consistency

Keep code consistent with surrounding code where possible.

### Alphabetize

Alphabetize sections in the documentation source files (both in the table of
contents files and other regular documentation files).

### Use streams

When appropriate, use the stream API. However, note that the stream
implementation does not perform well so avoid using it in inner loops or
otherwise performance sensitive sections.

### Categorize errors when throwing exceptions

Categorize errors when throwing exceptions. For example, `TrinoException` takes
an error code as an argument, `TrinoException(HIVE_TOO_MANY_OPEN_PARTITIONS)`.
This categorization lets you generate reports so you can monitor the frequency
of various failures.

### Add license header

Ensure that all files have the appropriate license header; you can generate the
license by running `mvnd license:format`.

### Prefer String formatting

Consider using String formatting with the `String.formatted` method:
`"Session property %s is invalid: %s".formatted(name, value)`.
Sometimes, if you only need to append something, consider using the `+` operator.
Please avoid `formatted()` or concatenation in performance critical sections of
code.

### Avoid ternary operator

Avoid using the ternary operator except for trivial expressions.

### Avoid `get` in method names, unless an object must be a Java bean

In most cases, replace `get` with a more specific verb that describes what is
happening in the method, like `find` or `fetch`. If there isn't a more specific
verb or the method is a getter, omit `get` because it isn't helpful to readers
and makes method names longer.

### Define class API for private inner classes too

It is suggested to declare members in private inner classes as public if they
are part of the class API.

### Avoid mocks

Do not use mocking libraries. These libraries encourage testing specific call
sequences, interactions, and other internal behavior, which we believe leads to
fragile tests.  They also make it possible to mock complex interfaces or
classes, which hides the fact that these classes are not (easily) testable. We
prefer to write mocks by hand, which forces code to be written in a certain
testable style.

### Use AssertJ

Prefer AssertJ for complex assertions.

### Use Airlift's `Assertions`

For thing not easily expressible with AssertJ, use Airlift's `Assertions` class
if there is one that covers your case.

### Use `var` judiciously

Use `var` only when it improves readability. Prefer it when the type
is obvious from the initializer, such as with `new` expressions, or
when the explicit type is long or heavily generic and adds noise
without improving clarity.

Avoid `var` when the inferred type is unclear, surprising, or
important to understanding the code.

### Prefer Guava immutable collections

Prefer using immutable collections from Guava over unmodifiable collections from
JDK. The main motivation behind this is deterministic iteration.

### Maintain production quality for test code

Maintain the same quality for production and test code.

### Avoid abbreviations

Please avoid abbreviations, slang or inside jokes as this makes harder for
non-native english speaker to understand the code. Very well known
abbreviations like `max` or `min` and ones already very commonly used across
the code base like `ttl` are allowed and encouraged.

### Avoid default clause in exhaustive enum-based switch statements

Avoid using the `default` clause when the switch statement is meant to cover all
the enum values. Handling the unknown option case after the switch statement
allows static code analysis tools (e.g. Error Prone's `MissingCasesInEnumSwitch`
check) report a problem when the enum definition is updated but the code using
it is not.

### Vector API
It's safe to assume that the JVM has the Vector API
([JEP 508](https://openjdk.org/jeps/508)) enabled and available at runtime, but
not safe to assume that the Vector API implementation will perform faster than
equivalent scalar code on whatever hardware the engine happens to be running on.

Different CPU hardware can exhibit dramatically different performance
characteristics, so it's important to use hardware feature detection to
determine under which scenarios a vectorized approach will be faster for
each implementation. Vectorized code should be tested on AMD, ARM, and Intel
CPUs to verify the benefits hold on each of those platforms before deciding
to enable a given code path on each of those platforms. Also note that ARM CPUs
can exhibit significant differences from between hardware generations as well
as between Apple Silicon and datacenter class CPUs.

When adding implementations that use the Vector API, prefer the following
approach unless the specifics of the situation dictate otherwise:
* Provide an equivalent scalar implementation in code, if one does not already
exist.
* Use configuration flags and hardware support detection to ensure that
vectorized implementation is only selected when running on hardware where it is
expected to perform better than its scalar equivalent.
* Add tests that ensure the behavior of the vectorized and scalar
implementations match.
* Include micro-benchmarks that demonstrate the performance benefits of the
vectorized implementation compared to the scalar equivalent logic. Ensure that
the benefits hold for all CPU architectures on which the vectorized
implementation is enabled.

## Configuration and session properties

### Naming

- Config property names use **dashes**, e.g. `hive.max-partitions-per-scan`.
- Session property names use **snake_case**, e.g. `max_partitions_per_scan`.

### Adding a property

- Every `@Config` setter gets an `@ConfigDescription("…")`.
- Every session property registration includes a description.
- Credentials and other secrets get `@ConfigSecuritySensitive` so values are redacted in logs
  and info endpoints.

### Renaming a config

- Add `@LegacyConfig("old.name")` to the setter that has `@Config("new.name")`. The old name
  keeps working as a backward-compatible alias.
- If the value type or meaning changes, add a separate `@Deprecated` setter with
  `@LegacyConfig(value = "old.name", replacedBy = "new.name")` that converts the old value.

### Removing a config

- Add the current name **and** any `@LegacyConfig` names to `@DefunctConfig` on the class so
  startup fails loudly if the config is still set.
- Remove the matching session property from `SystemSessionProperties.java` (or the connector's
  session-properties class) if one exists.

### Testing a new config

- Add a matching `TestMyConfig` using Airlift's `ConfigAssertions` — see existing `Test*Config`
  classes for the `testDefaults()` / `testExplicitPropertyMappings()` pattern.

### Other conventions

- Validation annotations (`@NotNull`, `@Min`, `@MinDuration`, etc.) go on getters, not fields.
- Don't store the config object as a field — read values in the constructor and keep those
  instead.

## Keep pom.xml clean and sorted

There are several plugins in place to keep pom.xml clean.
Your build may fail if:
 - dependencies or XML elements are not ordered correctly
 - overall pom.xml structure is not correct

Many such errors may be fixed automatically by running the following:
`mvnd sortpom:sort`

## Building

The commands use the [Maven Daemon](https://github.com/apache/maven-mvnd), which keeps Maven
running between builds. `./mvnw` works in its place.

The fastest way to build and install the whole project:

```bash
mvnd clean install -nsu -DskipTests -Dmaven.javadoc.skip=true -Dair.check.skip-all=true
```

This skips snapshot update checks, tests, Javadoc, and the airbase checks (checkstyle,
modernizer, dependency analysis).

After that, build and test a single module without rebuilding everything. Modules it depends
on come from their `target` directories, so repackage any you change first:

```bash
mvnd package -DskipTests -Dair.check.skip-all=true -pl <changed module>
mvnd test -Dair.check.skip-all=true -pl <module> -Dtest=<TestClass>
```

The root `pom.xml` sets `maven.compiler.useIncrementalCompilation=false` so incremental builds
recompile only modified `.java` files rather than every class in the module. Run `mvnd clean`
(or pass `-Dmaven.compiler.useIncrementalCompilation=true`) if you delete/rename a class or
change a public method signature or compile-time constant referenced by unchanged files. When
passing `-Dtest=...` across multiple `-pl` modules, add `-Dsurefire.failIfNoSpecifiedTests=false`
so modules that do not contain the test class do not fail the build.

Before opening a PR, run the static checks CI runs on the modules you changed. Both commands
skip tests. The first runs the airbase checks and Javadoc. The second runs Error Prone.

```bash
mvnd verify -DskipTests -P ci -pl <changed modules>
mvnd clean test-compile -Dair.check.skip-all=true -P errorprone-compiler -pl <changed modules>
```

For fast local iteration on changed files without wiping `target/` (which preserves compiled
classes, `checkstyle-cachefile`, and Javadoc staleness data):

```bash
# Format/check only modified files (quote the glob in zsh)
mvnd -o -f <module>/pom.xml airstyle:format '-Dairstyle.includes=**/FileName.java'
mvnd -o -f <module>/pom.xml checkstyle:check '-Dcheckstyle.includes=**/FileName.java'

# Run Error Prone incrementally on touched files without `clean`
touch <changed .java files>
mvnd -o test-compile -Dair.check.skip-all=true -P errorprone-compiler -pl <changed modules>
```

The `native` profile builds the CLI as a standalone native executable,
`client/trino-cli/target/trino`. It needs GraalVM 25 or later, a C compiler, and the zlib
headers. Maven itself still runs on the usual JDK:

```bash
GRAALVM_HOME=<GraalVM directory> ./mvnw package -DskipTests -P native -pl client/trino-cli -am
```

The JDK's Kerberos debug logging does not work in the executable, so use the executable JAR to
troubleshoot Kerberos.

## Running benchmarks

Benchmarks use JMH. Compile them with annotation processing turned on. Without it, JMH
generates no benchmark classes, or the run uses stale ones. If the benchmark source was already
compiled without annotation processing, `touch` it first so incremental compilation regenerates
the JMH classes. Then run the benchmark's `main` method:

```bash
mvnd test-compile exec:exec -Dair.check.skip-all=true -Dmaven.compiler.proc=full -pl <module> \
    -Dexec.classpathScope=test -Dexec.executable=java \
    -Dexec.args="-cp %classpath <benchmark class>"
```

## Additional IDE configuration

When using IntelliJ to develop Trino, we recommend starting with all of the
default inspections, with some modifications.

Enable the following inspections:

- ``Java | Class structure | Utility class is not 'final'``,
- ``Java | Class structure | Utility class with 'public' constructor``,
- ``Java | Class structure | Utility class without 'private' constructor``,
- ``Java | Control flow issues | Redundant 'else'`` (including
  ``Report when there are no more statements after the 'if' statement`` option), 
- ``Java | Internationalization | Implicit platform default charset``.

Disable the following inspections:

- ``Java | Abstraction issues | 'Optional' used as field or parameter type``,
- ``Java | Code style issues | Local variable or parameter can be 'final'``,
- ``Java | Data flow | Boolean method is always inverted``,
- ``Java | Performance | Call to 'Arrays.asList()' with too few arguments``.

Update the following inspections:

- Remove ``com.google.common.annotations.Beta`` from ``JVM languages | Unstable API usage``.

Enable errorprone ([Error Prone Installation#IDEA](https://errorprone.info/docs/installation#intellij-idea)):
- Install ``Error Prone Compiler`` plugin from marketplace,
- Check the `errorprone-compiler` profile in the Maven tab

This should be enough - IDEA should automatically copy the compiler options from
the POMs to each module. If that doesn't work, you can do it manually:

- In ``Java Compiler`` tab, select ``Javac with error-prone`` as the compiler,
- Update ``Additional command line parameters`` and copy the contents of
  ``compilerArgs`` in the top-level POM (except for ``-Xplugin:ErrorProne``)
  there
  - Remove the XML comments...
  - ...except the ones which denote checks which fail in IDEA, which you should
    "unwrap"
- Remove everything from the list under ``Override compiler parameters per-module``

Note that the version of errorprone used by the IDEA plugin might be older than
the one configured in the `pom.xml` and you might need to disable some checks
that are not yet supported by that older version. When in doubt, always check
with the full Maven build (``mvnd clean install -DskipTests -Perrorprone-compiler``).

### Language injection in IDE

In order to enable language injection inside Intellij IDEA, some code elements
can be annotated with the `@org.intellij.lang.annotations.Language` annotation.
To make it useful, we recommend:

- Set the project-wide SQL dialect in ``Languages & Frameworks | SQL Dialects``
  "Generic SQL" is a decent choice here,
- Disable inspection ``SQL | No data source configured``,
- Optionally disable inspection ``Language injection | Language mismatch``.

Even if the IDE does not support language injection this annotation is useful
for documenting the API's intent. Considering the above, we recommend annotating
with `@Language`:

- All API parameters which are expecting to take a `String` containing an SQL
  statement (or any other language, like regular expressions),
- Local variables which otherwise would not be properly recognized by IDE for
  language injection.

## Building docs

Information about writing and building the documentation can be found in
the [docs module](../docs).

## Building the Web UI

The Trino Web UI is a React and Vite project located in
`core/trino-web-ui/src/main/resources/webapp`. You must have
[Bun](https://bun.sh/docs/installation) installed to execute these
commands. (Maven builds download Bun automatically, so a local install is only
needed to run these commands by hand.) Install dependencies with:

    cd core/trino-web-ui/src/main/resources/webapp
    bun install

For fast local development, run the `WebUiQueryRunner` class. This starts a
minimal Trino development server configured with the Web UI. Then start the Vite
development server:

    bun run dev

Open `http://localhost:5173/ui` in your browser. The Vite development server
provides Hot Module Replacement for quick iteration. By default, requests to
`/ui/auth` and `/ui/api` are proxied to `http://127.0.0.1:8080`. To use a
different backend, update `VITE_PROXY_TARGET` in
`core/trino-web-ui/src/main/resources/webapp/.env.development`.

To build the Web UI locally, run:

    bun run build

To run frontend checks, run:

    bun run verify

Maven builds package the Web UI automatically, and Maven verification runs the
frontend checks.

## Releases

Trino aims for frequent releases, generally once per week. This is a goal but
not a guarantee, as critical bugs may lead to a release being pushed back or
require an extra emergency release to patch the issue.

At the start of each release cycle, a release notes pull request (PR) is started
and maintained throughout the week, tracking all merged PRs to ensure every
change is properly documented and noted.

The PR uses the [release note template](../docs/release-template.md) and follows
the [release notes
guidelines](https://trino.io/development/process#release-note) to use and
improve the proposed release note entries from the merged PRs. When necessary,
documentation and clarification for the release notes entries is requested from
the merging maintainer and the contributor.

See [the release notes for
455](https://github.com/trinodb/trino/pull/23096) as an example.

Once it is time to release, the release notes PR is merged and the process is
kicked off. A code freeze is announced on the Trino Slack in the #releases
channel, and then a maintainer utilizes the [release
scripts](https://github.com/trinodb/release-scripts) to update Trino to the next
version.
