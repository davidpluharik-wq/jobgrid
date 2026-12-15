"""Guard the Python 3.9 floor claimed by ``requires-python``.

This machine runs one interpreter, so the matrix in CI is the only place older versions
are exercised. A syntax check against the 3.9 grammar catches mistakes that would
otherwise surface there, and a short deny-list catches standard-library calls and
features that did not exist yet.
"""

from __future__ import annotations

import ast
import unittest
from pathlib import Path

PACKAGE = Path(__file__).resolve().parent.parent / "jobgrid"

# Added after 3.9; using one would break the floor at runtime without breaking the syntax.
POST_39_CALLS = {
    "removeprefix",
    "removesuffix",
    "pairwise",
    "batched",
    "getargs",
    "getargvalues",
    "bit_count",
    "UTC",
}


def modules():
    return sorted(path for path in PACKAGE.glob("*.py"))


class SyntaxTests(unittest.TestCase):
    def test_package_parses_as_python_39(self):
        for path in modules():
            with self.subTest(module=path.name):
                source = path.read_text(encoding="utf-8")
                ast.parse(source, filename=str(path), feature_version=(3, 9))

    def test_no_standard_library_additions_after_39(self):
        for path in modules():
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Attribute) and node.attr in POST_39_CALLS:
                    self.fail(
                        "{} uses {!r} at line {}, which does not exist in Python 3.9".format(
                            path.name, node.attr, node.lineno
                        )
                    )

    def test_no_structural_pattern_matching(self):
        match_node = getattr(ast, "Match", ())
        if not isinstance(match_node, type):
            self.skipTest("this interpreter cannot represent match statements")
        for path in modules():
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                self.assertNotIsInstance(
                    node,
                    match_node,
                    "{} uses match statements, which need Python 3.10".format(path.name),
                )

    def test_annotations_are_deferred(self):
        # Without ``from __future__ import annotations`` a PEP 604 union in an annotation
        # would fail at import time on Python 3.9.
        for path in modules():
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    for arg in node.args.args + node.args.kwonlyargs:
                        annotation = arg.annotation
                        if isinstance(annotation, ast.BinOp) and isinstance(
                            annotation.op, ast.BitOr
                        ):
                            self.fail(
                                "{} uses a PEP 604 union annotation at line {}".format(
                                    path.name, annotation.lineno
                                )
                            )


if __name__ == "__main__":
    unittest.main()
