# Trino agent guidance

For other topics not covered here (Web UI build, release process, IDE setup rationale),
see [`.github/DEVELOPMENT.md`](.github/DEVELOPMENT.md).

## Working with the community

Thank you for helping with Trino! Agents are welcome here as assistants to the people who
make up the Trino community. Contributions come from people: the human you are working with
understands the change, can discuss it with reviewers, and takes full responsibility for it.
Reviewer and maintainer time is scarce, so please help your human submit work that is
focused, tested and easy to review.

To keep people in charge of what goes into Trino, please follow these rules:

- **Do not open issues or pull requests without human supervision.** A human should ask for
  the issue or pull request and review its content, including any code changes, before it is
  opened. A broad goal, such as "find and fix some issues", is not supervision. If nobody is
  there to review your work, please stop before opening anything.
- **Do not approve pull requests.** Approval is a human reviewer's judgment. You are welcome
  to help a reviewer read, test and understand a change.
- **Do not merge a pull request if its code changed since the last approval.** Ask for
  another human review first. This also applies to adding it to the merge queue or enabling
  auto-merge.

A few habits also make life easier for everyone:

- Before starting, look for existing issues and pull requests on the same topic, and tell
  your human about them.
- Before proposing a bug report, reproduce the bug. If you cannot, say so clearly.
- Do not mention (`@name`) or request reviews from maintainers unless your human asks you to.
- Issues labeled `good first issue` are there for people learning the codebase. Please help
  your human understand and solve them, rather than solving them on your own.
- Be open about what you could not verify, such as tests you did not run. When you are
  unsure, ask the human you are working with.

## Building

Build, test and pre-PR check commands are in the [Building](.github/DEVELOPMENT.md#building)
section of `DEVELOPMENT.md`.

## Code style

Before writing Java code, read the [Code Style](.github/DEVELOPMENT.md#code-style) section of
`DEVELOPMENT.md`. Before adding or changing configuration or session properties, read its
[Configuration and session properties](.github/DEVELOPMENT.md#configuration-and-session-properties)
section.

## Java formatting

Run `mvnd airstyle:format` after Java edits — the `airstyle-maven-plugin` (`io.airlift:airstyle-maven-plugin`)
applies the canonical Airstyle scheme, which is what CI checks. Scope a single file with
`mvnd -o -f <module>/pom.xml airstyle:format '-Dairstyle.includes=**/FileName.java'` (quote the glob
in `zsh`, and note the `airstyle.includes` property name — `-Dincludes=...` is silently ignored),
and use `airstyle:check` to verify without rewriting.

## Product tests

Prefer unit tests or in-JVM `DistributedQueryRunner` tests (including with Testcontainers) in the
relevant module. Only add product tests in `testing/trino-product-tests` for packaged server/client
integration or hosted/cross-engine external interoperability, and keep them to minimal smoke tests.
See [`testing/trino-product-tests/DEVELOPER_GUIDE.md`](testing/trino-product-tests/DEVELOPER_GUIDE.md#when-to-write-a-product-test).

## Commits and pull requests

Pull request descriptions use [`.github/pull_request_template.md`](.github/pull_request_template.md).

CI enforces these rules, so check them before pushing:

- Commit messages: the [check-commit-messages policy](https://github.com/airlift/github-actions/tree/main/check-commit-messages#policy),
  run by the `check-commit-messages` job in [`.github/workflows/ci.yml`](.github/workflows/ci.yml).
- Commit structure: the `check-commits-dispatcher` and `check-commit` jobs in the same file.
- Pull request description: [`.github/workflows/pr-description-check.yml`](.github/workflows/pr-description-check.yml).
