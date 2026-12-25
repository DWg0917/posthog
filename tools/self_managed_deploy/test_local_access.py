import ast
from itertools import chain
from pathlib import Path

import unittest

ROOT = Path(__file__).resolve().parents[2]


class LocalAccessDependenciesTest(unittest.TestCase):
    def test_local_migration_covers_historical_app_dependencies(self):
        migration = ROOT / "posthog/local_access/migrations/0001_local_access.py"
        tree = ast.parse(migration.read_text())
        aliases = next(
            ast.literal_eval(node.value)
            for node in ast.walk(tree)
            if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "replaces" for target in node.targets)
        )
        self.assertEqual(len(aliases), len(set(aliases)))
        self.assertEqual({label for label, _ in aliases}, {"ee"})
        references = set()
        for path in chain(
            (ROOT / "posthog/migrations").glob("[0-9]*.py"),
            (ROOT / "products").glob("*/backend/migrations/[0-9]*.py"),
        ):
            source = path.read_text()
            if '"ee"' not in source and "'ee'" not in source:
                continue
            for node in ast.walk(ast.parse(source)):
                if isinstance(node, ast.Tuple) and len(node.elts) == 2:
                    label, name = node.elts
                    if isinstance(label, ast.Constant) and label.value == "ee" and isinstance(name, ast.Constant):
                        references.add(("ee", name.value))
        self.assertTrue(references)
        self.assertEqual(references.difference(aliases), set())
