#!/usr/bin/env python3

"""
Lists modules impacted by changes to the root pom.xml.

GIB treats any change to the root pom.xml as a change to every module. This script instead
compares each module between the merge base and the working tree, and reports the modules whose
effective POM, without <properties> and <dependencyManagement>, or collected dependencies changed.
"""

import argparse
import json
import logging
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET

POM_NS = "{http://maven.apache.org/POM/4.0.0}"
EFFECTIVE_POM = "target/gib-effective-pom.xml"
DEPENDENCIES = "target/gib-dependencies.txt"
ROOT_PLACEHOLDER = "@ROOT@"
# Default delimiters of maven-resources-plugin
PROPERTY_REFERENCE = re.compile(r"\$\{([^}]+)\}|@([\w.-]+)@")


def main():
    parser = argparse.ArgumentParser(description=__doc__.strip().splitlines()[0])
    parser.add_argument(
        "-b",
        "--base",
        default="origin/master",
        help="Branch to compare to, using its merge base with HEAD",
    )
    parser.add_argument(
        "-m",
        "--maven",
        default="./mvnw",
        help="Maven command",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=argparse.FileType("w"),
        default=sys.stdout,
        help="File to write the JSON array of impacted module paths to",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_const",
        dest="loglevel",
        const=logging.INFO,
        default=logging.WARNING,
        help="Print info level logs",
    )
    parser.add_argument(
        "-t",
        "--test",
        action="store_true",
        help="test this script instead of executing it",
    )

    args = parser.parse_args()
    logging.basicConfig(level=args.loglevel)
    if args.test:
        sys.argv = [sys.argv[0]]
        unittest.main()
        return

    root = os.getcwd()
    base_commit = git(root, "merge-base", args.base, "HEAD").strip()
    logging.info("Comparing to merge base %s", base_commit)
    base_root = tempfile.mkdtemp(prefix="trino-base-")
    git(root, "worktree", "add", "--detach", base_root, base_commit)
    try:
        base = describe_modules(base_root, args.maven)
        head = describe_modules(root, args.maven)
    finally:
        git(root, "worktree", "remove", "--force", base_root)
        shutil.rmtree(base_root, ignore_errors=True)

    json.dump(impacted_modules(base, head), args.output)
    args.output.write("\n")


def git(cwd, *args):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout


def describe_modules(root, maven):
    """Returns module path -> (effective POM, dependencies) for all reactor modules under root."""
    logging.info("Describing modules in %s", root)
    subprocess.run(
        [
            *shlex.split(maven),
            "-B",
            "--quiet",
            "--no-transfer-progress",
            "org.apache.maven.plugins:maven-help-plugin:3.5.2:effective-pom",
            f"-Doutput={EFFECTIVE_POM}",
            "dependency:collect",
            f"-DoutputFile={DEPENDENCIES}",
            # Some modules skip the dependency plugin
            "-Dair.check.skip-dependency=false",
        ],
        cwd=root,
        check=True,
        stdout=sys.stderr,
    )
    with open(os.path.join(root, EFFECTIVE_POM), "rb") as file:
        poms = parse_effective_poms(file, root)
    modules = {}
    for path, pom in poms.items():
        with open(os.path.join(root, path, DEPENDENCIES)) as file:
            modules[path] = (pom, parse_dependencies(file))
    return modules


def parse_effective_poms(file, root):
    """Returns module path -> normalized effective POM from the output of help:effective-pom."""
    roots = {root, os.path.realpath(root)}
    poms = {}
    for project in ET.parse(file).getroot().iter(f"{POM_NS}project"):
        directory = project.findtext(f"{POM_NS}build/{POM_NS}directory")
        path = os.path.relpath(os.path.dirname(os.path.realpath(directory)), os.path.realpath(root))
        properties = {
            element.tag.removeprefix(POM_NS): element.text or ""
            for element in project.findall(f"{POM_NS}properties/*")
        }
        filtered = {
            name: properties[name]
            for name in sorted(filtered_resource_references(project))
            if name in properties
        }
        # Dependency versions are compared using the collected dependencies
        for name in ("properties", "dependencyManagement"):
            element = project.find(POM_NS + name)
            if element is not None:
                project.remove(element)
        pom = ET.tostring(project, encoding="unicode") + json.dumps(filtered)
        for prefix in sorted(roots, key=len, reverse=True):
            pom = pom.replace(prefix, ROOT_PLACEHOLDER)
        poms[path] = pom
    return poms


def filtered_resource_references(project):
    """Returns the names of properties referenced in filtered resources."""
    names = set()
    for kind in ("resource", "testResource"):
        for resource in project.iterfind(f"{POM_NS}build/{POM_NS}{kind}s/{POM_NS}{kind}"):
            if resource.findtext(f"{POM_NS}filtering") != "true":
                continue
            for directory, _, files in os.walk(resource.findtext(f"{POM_NS}directory")):
                for name in files:
                    with open(os.path.join(directory, name), errors="ignore") as file:
                        names.update(match.group(1) or match.group(2) for match in PROPERTY_REFERENCE.finditer(file.read()))
    return names


def parse_dependencies(file):
    """Returns the set of dependencies from the output of dependency:collect."""
    return frozenset(
        line.strip()
        for line in file
        if line.startswith(" ") and line.strip()
    )


def impacted_modules(base, head):
    impacted = []
    for path, (pom, dependencies) in sorted(head.items()):
        if path not in base:
            logging.info("New module: %s", path)
        elif base[path][0] != pom:
            logging.info("Effective POM changed: %s", path)
        elif base[path][1] != dependencies:
            logging.info(
                "Dependencies changed: %s, removed: %s, added: %s",
                path,
                sorted(base[path][1] - dependencies),
                sorted(dependencies - base[path][1]),
            )
        else:
            continue
        impacted.append(path)
    return impacted


class TestRootPomImpactedModules(unittest.TestCase):
    def test_parse_effective_poms(self):
        root = os.path.realpath(tempfile.gettempdir())
        xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<projects>
  <project xmlns="http://maven.apache.org/POM/4.0.0">
    <artifactId>root</artifactId>
    <properties><dep.a.version>1</dep.a.version></properties>
    <dependencyManagement><dependencies/></dependencyManagement>
    <build><directory>{root}/target</directory></build>
  </project>
  <project xmlns="http://maven.apache.org/POM/4.0.0">
    <artifactId>a</artifactId>
    <build><directory>{root}/lib/a/target</directory></build>
  </project>
</projects>
"""
        with tempfile.TemporaryFile() as file:
            file.write(xml.encode())
            file.seek(0)
            poms = parse_effective_poms(file, root)
        self.assertEqual(list(poms), [".", "lib/a"])
        self.assertNotIn("properties", poms["."])
        self.assertNotIn("dependencyManagement", poms["."])
        self.assertNotIn(root, poms["lib/a"])
        self.assertIn(f"{ROOT_PLACEHOLDER}/lib/a/target", poms["lib/a"])

    def test_parse_effective_poms_filtered_resources(self):
        def parse(version):
            xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<projects>
  <project xmlns="http://maven.apache.org/POM/4.0.0">
    <artifactId>a</artifactId>
    <properties><dep.a.version>{version}</dep.a.version><dep.b.version>{version}</dep.b.version></properties>
    <build>
      <directory>{root}/target</directory>
      <resources>
        <resource><directory>{root}/filtered</directory><filtering>true</filtering></resource>
        <resource><directory>{root}/unfiltered</directory><filtering>false</filtering></resource>
      </resources>
    </build>
  </project>
</projects>
"""
            with tempfile.TemporaryFile() as file:
                file.write(xml.encode())
                file.seek(0)
                return parse_effective_poms(file, root)["."]

        with tempfile.TemporaryDirectory() as root:
            for directory, content in (("filtered", "a=${dep.a.version}\n"), ("unfiltered", "b=${dep.b.version}\n")):
                os.mkdir(os.path.join(root, directory))
                with open(os.path.join(root, directory, "test.properties"), "w") as file:
                    file.write(content)
            self.assertIn('"dep.a.version": "1"', parse("1"))
            self.assertNotIn("dep.b.version", parse("1"))
            self.assertNotEqual(parse("1"), parse("2"))

    def test_parse_dependencies(self):
        output = [
            "\n",
            "The following files have been resolved:\n",
            "   a:b:jar:1:compile\n",
            "   c:d:jar:2:test\n",
        ]
        self.assertEqual(parse_dependencies(output), {"a:b:jar:1:compile", "c:d:jar:2:test"})

    def test_impacted_modules(self):
        base = {
            ".": ("root", frozenset()),
            "a": ("a", frozenset({"x:1"})),
            "b": ("b", frozenset({"y:1"})),
            "c": ("c", frozenset()),
            "removed": ("removed", frozenset()),
        }
        head = {
            ".": ("root", frozenset()),
            "a": ("a", frozenset({"x:2"})),
            "b": ("b2", frozenset({"y:1"})),
            "c": ("c", frozenset()),
            "new": ("new", frozenset()),
        }
        self.assertEqual(impacted_modules(base, head), ["a", "b", "new"])


if __name__ == "__main__":
    main()
