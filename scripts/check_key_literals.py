"""Fail when a string literal outside tandem.keys carries the `tandem:` key segment.

Every Redis key and channel tandem names is built in `tandem.keys` from that segment; Lua bodies
reach keys only through KEYS[].
"""

# ruff: noqa: T201 - this program's one output owner prints what it judged and the offences it finds

import ast
import sys
from pathlib import Path

KEY_SEGMENT = "tandem:"
SOURCE_DIRECTORY = Path(__file__).resolve().parent.parent / "src" / "tandem"
KEYS_MODULE = "keys.py"


def key_literal_lines(source_path: Path) -> list[int]:
    tree = ast.parse(source_path.read_text(encoding="utf-8"), filename=str(source_path))
    return [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and KEY_SEGMENT in node.value
    ]


def judged_modules(source_directory: Path) -> list[Path]:
    return [
        source_path
        for source_path in sorted(source_directory.rglob("*.py"))
        if source_path != source_directory / KEYS_MODULE
    ]


def main(source_directory: Path = SOURCE_DIRECTORY) -> int:
    modules = judged_modules(source_directory)
    if not modules:
        print(f"{source_directory}: judged no module", file=sys.stderr)
        return 1
    offences = [
        f"{source_path}:{line}: key literal outside tandem.keys"
        for source_path in modules
        for line in key_literal_lines(source_path)
    ]
    if offences:
        print("\n".join(offences), file=sys.stderr)
        return 1
    print(f"judged {len(modules)} modules: no key literal stands outside tandem.keys")
    return 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]) if len(sys.argv) > 1 else SOURCE_DIRECTORY))
