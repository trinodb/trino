#!/usr/bin/env python3

import argparse
import http.client
import io
import json
import logging
import os
import re
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
from pathlib import Path

DATABRICKS_SUITE_URLS = {
    "SuiteDeltaLakeDatabricks154": "DATABRICKS_154_JDBC_URL",
    "SuiteDeltaLakeDatabricks18": "DATABRICKS_18_JDBC_URL",
}

HTTP_TIMEOUT_SECONDS = 15


def parse_databricks_jdbc_url(jdbc_url):
    """Parse (host, kind, target_id) from a Databricks cluster or SQL warehouse JDBC URL."""
    host_match = re.match(r"^jdbc:(?:databricks|spark)://([^:/;]+)", jdbc_url.strip(), re.IGNORECASE)
    if not host_match:
        return None
    host = host_match.group(1)

    path_match = re.search(r"(?:^|;)httpPath=([^;]+)", jdbc_url, re.IGNORECASE)
    if not path_match:
        return None
    http_path = path_match.group(1).strip().strip("/")

    cluster_match = re.fullmatch(r"sql/protocolv1/o/[^/]+/([^/]+)", http_path)
    if cluster_match:
        return (host, "cluster", cluster_match.group(1))

    warehouse_match = re.fullmatch(r"sql/1\.0/(?:warehouses|endpoints)/([^/]+)", http_path)
    if warehouse_match:
        return (host, "warehouse", warehouse_match.group(1))

    return None


def build_start_request(host, kind, target_id, token):
    if kind == "cluster":
        url = f"https://{host}/api/2.0/clusters/start"
        payload = json.dumps({"cluster_id": target_id}).encode("utf-8")
    elif kind == "warehouse":
        url = f"https://{host}/api/2.0/sql/warehouses/{target_id}/start"
        payload = b"{}"
    else:
        raise ValueError(f"Unsupported Databricks target kind: {kind}")

    return urllib.request.Request(
        url,
        data=payload,
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
    )


def load_matrix_suites(matrix_path):
    """Return the set of suite names selected in a build-pt-matrix.py JSON file."""
    if matrix_path is None or not matrix_path.is_file():
        logging.info("Matrix file %s does not exist; skipping Databricks warm-up", matrix_path)
        return set()
    matrix = json.loads(matrix_path.read_text())
    return {entry["suite"] for entry in matrix.get("include", []) if isinstance(entry, dict) and "suite" in entry}


def select_databricks_targets(matrix_path, environment):
    selected_suites = load_matrix_suites(matrix_path)
    if not selected_suites:
        logging.info("Product-test matrix is empty; skipping Databricks warm-up")
        return []

    targets = []
    seen = set()
    for suite, url_var in DATABRICKS_SUITE_URLS.items():
        if suite not in selected_suites:
            continue
        jdbc_url = environment.get(url_var, "").strip()
        if not jdbc_url:
            logging.warning("%s is not set for %s; skipping warm-up", url_var, suite)
            continue
        parsed = parse_databricks_jdbc_url(jdbc_url)
        if parsed is None:
            logging.warning("Unable to parse Databricks cluster/warehouse from %s; skipping warm-up", url_var)
            continue
        if parsed not in seen:
            seen.add(parsed)
            targets.append((suite, *parsed))
    return targets


def trigger_warmup(targets, token, opener=urllib.request.urlopen):
    for suite, host, kind, target_id in targets:
        request = build_start_request(host, kind, target_id, token)
        try:
            with opener(request, timeout=HTTP_TIMEOUT_SECONDS) as response:
                logging.info("Triggered Databricks %s %s warm-up for %s (HTTP %s)", kind, target_id, suite, response.status)
        except urllib.error.HTTPError as error:
            body = ""
            try:
                body = error.read().decode("utf-8", errors="replace").strip()[:200]
            except Exception:
                pass
            finally:
                error.close()
            logging.info(
                "Databricks %s %s warm-up for %s returned HTTP %s (continuing): %s",
                kind,
                target_id,
                suite,
                error.code,
                body,
            )
        except Exception as error:
            logging.warning("Databricks %s %s warm-up for %s failed (continuing): %s", kind, target_id, suite, error)


def main():
    parser = argparse.ArgumentParser(
        description="Trigger non-blocking Databricks cluster warm-up for Databricks suites present in matrix.json."
    )
    parser.add_argument(
        "-m",
        "--matrix",
        type=Path,
        help="Product-test matrix JSON file produced by build-pt-matrix.py",
    )
    parser.add_argument(
        "-t",
        "--test",
        action="store_true",
        help="Test this script instead of executing it",
    )
    args = parser.parse_args()
    if not args.test and args.matrix is None:
        parser.error("--matrix is required unless --test is set")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")

    if args.test:
        sys.argv = [sys.argv[0]]
        unittest.main()
        return

    token = os.environ.get("DATABRICKS_TOKEN", "").strip()
    if not token:
        logging.info("DATABRICKS_TOKEN is not set; skipping Databricks warm-up")
        return

    targets = select_databricks_targets(args.matrix, os.environ)
    if not targets:
        logging.info("No Databricks clusters to warm up")
        return
    trigger_warmup(targets, token)


class TestWarmupDatabricks(unittest.TestCase):
    CLUSTER_154_URL = (
        "jdbc:databricks://dbc-abc12345-def6.cloud.databricks.com:443/default;"
        "transportMode=http;ssl=1;AuthMech=3;httpPath=/sql/protocolv1/o/123456789/0101-000000-cluster154;"
    )
    CLUSTER_18_URL = (
        "jdbc:spark://dbc-abc12345-def6.cloud.databricks.com:443/default;"
        "transportMode=http;ssl=1;HttpPath=sql/protocolv1/o/123456789/0202-000000-cluster18"
    )
    WAREHOUSE_URL = (
        "jdbc:databricks://adb-123456.7.azuredatabricks.net:443/default;"
        "transportMode=http;ssl=1;httpPath=/sql/1.0/warehouses/wh1234567890abcdef"
    )

    def test_parse_databricks_jdbc_url(self):
        self.assertEqual(
            parse_databricks_jdbc_url(self.CLUSTER_154_URL),
            ("dbc-abc12345-def6.cloud.databricks.com", "cluster", "0101-000000-cluster154"),
        )
        self.assertEqual(
            parse_databricks_jdbc_url(self.CLUSTER_18_URL),
            ("dbc-abc12345-def6.cloud.databricks.com", "cluster", "0202-000000-cluster18"),
        )
        self.assertEqual(
            parse_databricks_jdbc_url(self.WAREHOUSE_URL),
            ("adb-123456.7.azuredatabricks.net", "warehouse", "wh1234567890abcdef"),
        )
        self.assertEqual(
            parse_databricks_jdbc_url("jdbc:databricks://host.example.com:443;httpPath=/sql/1.0/endpoints/ep999"),
            ("host.example.com", "warehouse", "ep999"),
        )
        self.assertIsNone(parse_databricks_jdbc_url("jdbc:postgresql://localhost:5432/db"))
        self.assertIsNone(parse_databricks_jdbc_url("jdbc:databricks://host.example.com:443/default"))
        self.assertIsNone(parse_databricks_jdbc_url("jdbc:databricks://host.example.com:443;httpPath=/unknown/path"))

    def test_build_start_request(self):
        cluster_req = build_start_request("dbc.example.com", "cluster", "cid-1", "secret-token")
        self.assertEqual(cluster_req.full_url, "https://dbc.example.com/api/2.0/clusters/start")
        self.assertEqual(cluster_req.get_method(), "POST")
        self.assertEqual(cluster_req.get_header("Authorization"), "Bearer secret-token")
        self.assertEqual(json.loads(cluster_req.data.decode("utf-8")), {"cluster_id": "cid-1"})

        warehouse_req = build_start_request("dbc.example.com", "warehouse", "wid-2", "secret-token")
        self.assertEqual(warehouse_req.full_url, "https://dbc.example.com/api/2.0/sql/warehouses/wid-2/start")
        self.assertEqual(warehouse_req.get_method(), "POST")
        self.assertEqual(warehouse_req.data, b"{}")

    def test_select_databricks_targets_from_matrix(self):
        env = {
            "DATABRICKS_154_JDBC_URL": self.CLUSTER_154_URL,
            "DATABRICKS_18_JDBC_URL": self.CLUSTER_18_URL,
        }

        # Missing matrix file -> no warmup
        self.assertEqual(select_databricks_targets(Path("nonexistent-matrix.json"), env), [])

        with tempfile.TemporaryDirectory() as tmpdir:
            matrix = Path(tmpdir) / "matrix.json"

            # Skipped build / empty matrix -> no warmup
            matrix.write_text("{}")
            self.assertEqual(select_databricks_targets(matrix, env), [])

            # Non-Databricks suites only -> no warmup
            matrix.write_text(json.dumps({"include": [{"suite": "SuiteAllConnectorsSmoke"}, {"suite": "SuiteIceberg"}]}))
            self.assertEqual(select_databricks_targets(matrix, env), [])

            # Single Databricks suite (154 only) -> warms only 154
            matrix.write_text(json.dumps({"include": [{"suite": "SuiteAllConnectorsSmoke"}, {"suite": "SuiteDeltaLakeDatabricks154"}]}))
            self.assertEqual(
                select_databricks_targets(matrix, env),
                [("SuiteDeltaLakeDatabricks154", "dbc-abc12345-def6.cloud.databricks.com", "cluster", "0101-000000-cluster154")],
            )

            # Single Databricks suite (18 only) -> warms only 18
            matrix.write_text(json.dumps({"include": [{"suite": "SuiteDeltaLakeDatabricks18"}]}))
            self.assertEqual(
                select_databricks_targets(matrix, env),
                [("SuiteDeltaLakeDatabricks18", "dbc-abc12345-def6.cloud.databricks.com", "cluster", "0202-000000-cluster18")],
            )

            # Full build / both Databricks suites selected -> warms both clusters
            matrix.write_text(
                json.dumps(
                    {
                        "include": [
                            {"suite": "SuiteAllConnectorsSmoke"},
                            {"suite": "SuiteDeltaLakeDatabricks154"},
                            {"suite": "SuiteDeltaLakeDatabricks18"},
                        ]
                    }
                )
            )
            self.assertEqual(
                select_databricks_targets(matrix, env),
                [
                    ("SuiteDeltaLakeDatabricks154", "dbc-abc12345-def6.cloud.databricks.com", "cluster", "0101-000000-cluster154"),
                    ("SuiteDeltaLakeDatabricks18", "dbc-abc12345-def6.cloud.databricks.com", "cluster", "0202-000000-cluster18"),
                ],
            )

            # Deduplicates identical target clusters
            same_env = {**env, "DATABRICKS_18_JDBC_URL": self.CLUSTER_154_URL}
            self.assertEqual(len(select_databricks_targets(matrix, same_env)), 1)

    def test_trigger_warmup_ignores_http_and_transport_errors(self):
        seen_urls = []

        class FakeResponse:
            status = 200

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        def fake_opener(request, timeout):
            seen_urls.append(request.full_url)
            if "cluster154" in request.data.decode("utf-8"):
                raise urllib.error.HTTPError(
                    request.full_url,
                    400,
                    "Bad Request",
                    {},
                    io.BytesIO(b'{"error_code":"INVALID_STATE","message":"Cluster is already Running"}'),
                )
            if "cluster18" in request.data.decode("utf-8"):
                raise http.client.IncompleteRead(b"partial")
            return FakeResponse()

        targets = [
            ("SuiteDeltaLakeDatabricks154", "dbc.example.com", "cluster", "0101-000000-cluster154"),
            ("SuiteDeltaLakeDatabricks18", "dbc.example.com", "cluster", "0202-000000-cluster18"),
            ("SuiteExtra", "dbc.example.com", "warehouse", "wh-1"),
        ]
        trigger_warmup(targets, "super-secret-token", opener=fake_opener)
        self.assertEqual(
            seen_urls,
            [
                "https://dbc.example.com/api/2.0/clusters/start",
                "https://dbc.example.com/api/2.0/clusters/start",
                "https://dbc.example.com/api/2.0/sql/warehouses/wh-1/start",
            ],
        )


if __name__ == "__main__":
    main()
