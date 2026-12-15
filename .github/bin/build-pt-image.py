#!/usr/bin/env python3

import argparse
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
import xml.etree.ElementTree as ET

REPO_ROOT = Path(__file__).resolve().parents[2]
BASE_IMAGE = "trino-pt-base:latest"
CACHE_KEY_INPUTS = (
    "core/docker/Dockerfile",
    "core/docker/build.sh",
    ".github/bin/build-pt-image.py",
)
FROM_RE = re.compile(
    r"^FROM\s+(?:--platform=(\S+)\s+)?(\S+)(?:\s+[Aa][Ss]\s+(\S+))?",
)


def main():
    parser = argparse.ArgumentParser(
        description="Build the cached base image or assemble a product-test Trino Docker image from it."
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--base-cache-key",
        action="store_true",
        help="Print the weekly-rotated cache key for the product-test base image",
    )
    mode.add_argument(
        "--build-base",
        type=Path,
        metavar="OUTPUT_TAR",
        help="Build the base stage via core/docker/build.sh and save it to OUTPUT_TAR",
    )
    mode.add_argument(
        "--build-image",
        metavar="TAG",
        help="Assemble a product-test image on top of the cached (or locally built) base",
    )
    mode.add_argument(
        "-t",
        "--test",
        action="store_true",
        help="Test this script instead of executing it",
    )
    parser.add_argument(
        "--base-tar",
        type=Path,
        help="Cached base image tar to load (deleted after loading; requires --build-image)",
    )
    parser.add_argument(
        "--suites",
        help="Space-separated product-test suites; prunes undeclared plugins (requires --build-image)",
    )
    parser.add_argument(
        "--arch",
        choices=("amd64", "arm64"),
        help="Target architecture (defaults to host architecture)",
    )
    args = parser.parse_args()

    if args.test:
        if args.base_tar is not None or args.suites is not None or args.arch is not None:
            parser.error("--test cannot be combined with other options")
        sys.argv = [sys.argv[0]]
        unittest.main()
        return

    if args.build_image is None and (args.base_tar is not None or args.suites is not None):
        parser.error("--base-tar and --suites require --build-image")

    arch = args.arch or detect_arch()
    if args.base_cache_key:
        print(compute_base_cache_key(REPO_ROOT, arch))
        return

    if args.build_base is not None:
        build_base_image(REPO_ROOT, arch)
        args.build_base.parent.mkdir(parents=True, exist_ok=True)
        run(["docker", "save", BASE_IMAGE, "-o", str(args.build_base)])
        return

    load_or_build_base(REPO_ROOT, arch, args.base_tar)
    keep_args = []
    if args.suites:
        plugins = resolve_keep_plugins(REPO_ROOT, args.suites)
        if plugins is None:
            print("Smoke suite requested; keeping all server plugins")
        else:
            keep_args = ["--keep-plugins", plugins]

    run([
        str(REPO_ROOT / "core/docker/build.sh"),
        "-a", arch,
        "-x",
        "--base-image", BASE_IMAGE,
        "--exact-tag", args.build_image,
        *keep_args,
    ])


def run(cmd, **kwargs):
    return subprocess.run(cmd, check=True, **kwargs)


def detect_arch(machine=None):
    machine = machine or platform.machine()
    mapping = {
        "x86_64": "amd64",
        "amd64": "amd64",
        "aarch64": "arm64",
        "arm64": "arm64",
    }
    if machine not in mapping:
        raise ValueError(f"Unsupported architecture: {machine}")
    return mapping[machine]


def read_corretto_release(pom_path):
    root = ET.parse(pom_path).getroot()
    match = re.match(r"(\{[^}]+\})", root.tag)
    ns = match.group(1) if match else ""
    elem = root.find(f"{ns}properties/{ns}corretto.release")
    if elem is None or not (elem.text and elem.text.strip()):
        raise ValueError(f"Failed to read corretto.release from {pom_path}")
    return elem.text.strip()


def compute_base_cache_key(repo_root, arch, now=None):
    corretto_release = read_corretto_release(repo_root / "pom.xml")
    combined = hashlib.sha256()
    for rel_path in CACHE_KEY_INPUTS:
        file_digest = hashlib.sha256((repo_root / rel_path).read_bytes()).hexdigest()
        combined.update(f"{file_digest}  {rel_path}\n".encode())
    inputs_hash = combined.hexdigest()
    # Rotate weekly so floating :latest upstream images in core/docker/Dockerfile refresh periodically
    iso = (now or datetime.now(timezone.utc)).isocalendar()
    week = f"{iso.year}-W{iso.week:02d}"
    return f"pt-base-image-{arch}-{inputs_hash}-{corretto_release}-{week}"


def parse_dockerfile_base_images(dockerfile_text, target_arch, host_arch):
    stages = set()
    images = []
    for line in dockerfile_text.splitlines():
        match = FROM_RE.match(line.strip())
        if not match:
            continue
        plat_spec, image, stage = match.groups()
        if stage:
            stages.add(stage)
        if "$" in image or image in stages or ("/" not in image and ":" not in image):
            continue
        if plat_spec in ("$BUILDPLATFORM", "${BUILDPLATFORM}"):
            plat = f"linux/{host_arch}"
        elif plat_spec:
            plat = plat_spec
        else:
            plat = f"linux/{target_arch}"
        images.append((plat, image))
    return images


def build_base_image(repo_root, arch):
    dockerfile = (repo_root / "core/docker/Dockerfile").read_text()
    retry = str(repo_root / ".github/bin/retry")
    for plat, image in parse_dockerfile_base_images(dockerfile, arch, detect_arch()):
        run([retry, "docker", "pull", "--platform", plat, image])
    run([
        str(repo_root / "core/docker/build.sh"),
        "-a", arch,
        "-x",
        "--base-only",
        "--no-pull",
        "--exact-tag", BASE_IMAGE,
    ])


def load_or_build_base(repo_root, arch, base_tar):
    if base_tar is not None and base_tar.is_file() and base_tar.stat().st_size > 0:
        print(f"Loading cached base image from {base_tar}")
        loaded = (
            subprocess.run(["docker", "load", "-i", str(base_tar)]).returncode == 0
            and subprocess.run(
                ["docker", "image", "inspect", BASE_IMAGE],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            ).returncode == 0
        )
        base_tar.unlink(missing_ok=True)
        if not loaded:
            print("::warning::Cached base image failed to load; rebuilding locally", file=sys.stderr)
            build_base_image(repo_root, arch)
        return

    if base_tar is not None:
        base_tar.unlink(missing_ok=True)
    print("Base image cache miss; building base image locally")
    build_base_image(repo_root, arch)


def resolve_keep_plugins(repo_root, suites_arg):
    suites = suites_arg.split()
    if not suites:
        return None
    result = run(
        [sys.executable, str(repo_root / ".github/bin/build-pt-matrix.py"), "--plugins", *suites],
        cwd=repo_root,
        capture_output=True,
        text=True,
    )
    output = result.stdout.strip()
    return None if output == "ALL" else output


class TestBuildPtImage(unittest.TestCase):
    def test_detect_arch(self):
        self.assertEqual(detect_arch("x86_64"), "amd64")
        self.assertEqual(detect_arch("aarch64"), "arm64")
        self.assertEqual(detect_arch("arm64"), "arm64")
        with self.assertRaisesRegex(ValueError, "Unsupported architecture"):
            detect_arch("ppc64le")

    def test_read_corretto_release(self):
        self.assertRegex(read_corretto_release(REPO_ROOT / "pom.xml"), r"^\d+\.\d+\.\d+")
        with tempfile.TemporaryDirectory() as directory:
            pom = Path(directory) / "pom.xml"
            pom.write_text('<project xmlns="http://maven.apache.org/POM/4.0.0"><properties/></project>')
            with self.assertRaisesRegex(ValueError, "Failed to read corretto.release"):
                read_corretto_release(pom)

    def test_compute_base_cache_key(self):
        fixed_time = datetime(2026, 12, 14, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "pom.xml").write_text(
                '<project xmlns="http://maven.apache.org/POM/4.0.0">'
                "<properties><corretto.release>25.0.5.1.2</corretto.release></properties>"
                "</project>"
            )
            for rel in CACHE_KEY_INPUTS:
                path = root / rel
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(f"initial {rel}\n")

            key1 = compute_base_cache_key(root, "amd64", now=fixed_time)
            self.assertTrue(key1.startswith("pt-base-image-amd64-"))
            self.assertTrue(key1.endswith("-25.0.5.1.2-2026-W51"))
            self.assertEqual(key1, compute_base_cache_key(root, "amd64", now=fixed_time))
            self.assertNotEqual(key1, compute_base_cache_key(root, "arm64", now=fixed_time))

            for rel in CACHE_KEY_INPUTS:
                (root / rel).write_text(f"modified {rel}\n")
                self.assertNotEqual(key1, compute_base_cache_key(root, "amd64", now=fixed_time))
                (root / rel).write_text(f"initial {rel}\n")

    def test_parse_dockerfile_base_images(self):
        dockerfile = (REPO_ROOT / "core/docker/Dockerfile").read_text()
        self.assertEqual(
            parse_dockerfile_base_images(dockerfile, target_arch="amd64", host_arch="arm64"),
            [
                ("linux/amd64", "ghcr.io/airlift/jvmkill:latest"),
                ("linux/arm64", "redhat/ubi10-minimal:latest"),
                ("linux/amd64", "registry.access.redhat.com/hi/curl:latest"),
                ("linux/amd64", "redhat/ubi10:latest"),
                ("linux/amd64", "registry.access.redhat.com/hi/core-runtime:latest"),
            ],
        )
        synthetic = "FROM alpine:3.20 AS builder\nFROM builder\nFROM ${RUNTIME_BASE}\n"
        self.assertEqual(
            parse_dockerfile_base_images(synthetic, target_arch="amd64", host_arch="amd64"),
            [("linux/amd64", "alpine:3.20")],
        )

    def test_load_or_build_base(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tar = root / "base.tar"

            # Cache hit: deletes tar, does not rebuild
            tar.write_bytes(b"tar-bytes")
            with mock.patch("subprocess.run", return_value=mock.Mock(returncode=0)) as run_mock, \
                    mock.patch.object(sys.modules[__name__], "build_base_image") as build_mock:
                load_or_build_base(root, "amd64", tar)
                self.assertFalse(tar.exists())
                self.assertEqual(run_mock.call_count, 2)
                build_mock.assert_not_called()

            # Corrupt tar: deletes tar, rebuilds
            tar.write_bytes(b"corrupt")
            with mock.patch("subprocess.run", return_value=mock.Mock(returncode=1)), \
                    mock.patch.object(sys.modules[__name__], "build_base_image") as build_mock:
                load_or_build_base(root, "amd64", tar)
                self.assertFalse(tar.exists())
                build_mock.assert_called_once_with(root, "amd64")

            # Cache miss: missing tar rebuilds
            with mock.patch.object(sys.modules[__name__], "build_base_image") as build_mock:
                load_or_build_base(root, "amd64", tar)
                build_mock.assert_called_once_with(root, "amd64")


if __name__ == "__main__":
    main()
