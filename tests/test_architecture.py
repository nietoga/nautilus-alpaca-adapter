"""Enforce dependency direction without importing optional applications."""

import ast
import re
import subprocess
import sys
import tomllib
from graphlib import TopologicalSorter
from pathlib import Path
from unittest import TestCase

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src" / "alpaca_adapter"


def imports(path):
    tree = ast.parse(path.read_text())
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.If)
            and isinstance(node.test, ast.Name)
            and node.test.id == "TYPE_CHECKING"
        ):
            node.body = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            yield from (name.name for name in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level:
                if node.module:
                    yield "alpaca_adapter." + node.module
                else:
                    yield from ("alpaca_adapter." + item.name for item in node.names)
            elif node.module:
                yield node.module


class Architecture(TestCase):
    def test_runtime_boundaries(self):
        graph = {}
        for path in SRC.glob("*.py"):
            modules = set(imports(path))
            roots = {m.split(".")[0] for m in modules}
            self.assertFalse(
                roots
                & {
                    "equities",
                    "tests",
                    "probes",
                    "strategies",
                    "scripts",
                    "hypothesis",
                    "duckdb",
                    "numpy",
                },
                path,
            )
            deps = {m.split(".")[1] for m in modules if m.startswith("alpaca_adapter.")}
            graph[path.stem] = deps
            if path.stem in {
                "commands",
                "updates",
                "reconciliation",
                "recovery",
                "order_payload",
                "linked",
                "reports",
            }:
                self.assertNotIn("AlpacaExecution", path.read_text())
                self.assertNotIn("self.client", path.read_text())
                self.assertFalse(
                    deps
                    & {"execution", "data", "journal", "transport", "bootstrap", "cli"},
                    path,
                )
            if path.stem in {"state", "ownership", "guards", "ports"}:
                self.assertFalse(
                    roots - set(sys.stdlib_module_names) - {"alpaca_adapter"}, path
                )
                self.assertFalse(
                    deps
                    - (
                        {"ownership", "state", "checkpoints"}
                        if path.stem == "ports"
                        else {"ownership"}
                    ),
                    path,
                )
        tuple(TopologicalSorter(graph).static_order())

    def test_tests_do_not_import_application_or_other_suites(self):
        for path in Path(__file__).parent.glob("*.py"):
            for module in imports(path):
                self.assertNotIn(
                    module.split(".")[0], {"equities", "strategies", "probes"}, path
                )
                self.assertFalse(module.startswith("tests.test_"), path)

    def test_direct_runtime_dependencies_match_package(self):
        project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
        declared = {
            re.split(r"[<>=!~; ]", dep)[0].replace("-", "_")
            for dep in project["dependencies"]
        }
        used = {
            module.split(".")[0]
            for path in SRC.glob("*.py")
            for module in imports(path)
        }
        self.assertEqual(used - sys.stdlib_module_names - {"alpaca_adapter"}, declared)

    def test_settings_and_ledger_without_site_packages(self):
        subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-c",
                """
import sys
sys.path.insert(0,sys.argv[1])
from alpaca_adapter import Settings, journal, ports, guards, state
assert Settings(mode='paper',symbols=('AAPL',)).mode == 'paper'
assert 'alpaca_adapter.transport' not in sys.modules
""",
                str(SRC.parent),
            ],
            check=True,
        )

    def test_backtest_does_not_import_live_clients(self):
        subprocess.run(
            [
                sys.executable,
                "-I",
                "-c",
                """
import sys
from alpaca_adapter import Settings
engine = Settings(mode="backtest").build()
assert not {"alpaca_adapter.execution","alpaca_adapter.data","alpaca_adapter.transport","alpaca_adapter.bootstrap"} & sys.modules.keys()
""",
            ],
            check=True,
        )

    def test_risk_import_has_no_native_or_network_dependencies(self):
        subprocess.run(
            [
                sys.executable,
                "-I",
                "-c",
                "import sys,alpaca_adapter.guards; assert not {'nautilus_trader','websockets','alpaca_adapter.execution','alpaca_adapter.transport','pandas'} & sys.modules.keys()",
            ],
            check=True,
        )
