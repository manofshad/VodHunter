import ast
import io
import re
import subprocess
import sys
import tokenize
from collections.abc import Callable, Iterator
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXEMPT_PREFIXES = ("alembic/versions/",)
EXEMPT_SUFFIXES = (".example",)
HASH_COMMENT_SUFFIXES = (".yml", ".yaml", ".toml", ".ini", ".cfg", ".sh", ".conf", ".template", ".mako", ".txt")
HASH_COMMENT_NAMES = (".gitignore", ".dockerignore")
HASH_COMMENT = re.compile(r"^\s*#(?!!)")
SLASH_COMMENT = re.compile(r"^\s*//")
BLOCK_COMMENT = re.compile(r"/\*|<!--")

Checker = Callable[[str], Iterator[int]]


def python_violations(source: str) -> Iterator[int]:
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type == tokenize.COMMENT:
            yield token.start[0]
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
            yield node.lineno


def line_checker(pattern: re.Pattern[str]) -> Checker:
    def check(source: str) -> Iterator[int]:
        for number, line in enumerate(source.splitlines(), start=1):
            if pattern.search(line):
                yield number

    return check


def checker_for(path: str) -> Checker | None:
    name = Path(path).name
    if path.startswith(EXEMPT_PREFIXES) or path.endswith(EXEMPT_SUFFIXES):
        return None
    if path.endswith(".py"):
        return python_violations
    if path.endswith(HASH_COMMENT_SUFFIXES) or name in HASH_COMMENT_NAMES or name.startswith("Dockerfile"):
        return line_checker(HASH_COMMENT)
    if path.endswith((".alloy", ".cherri")):
        return line_checker(SLASH_COMMENT)
    if path.endswith((".css", ".html")):
        return line_checker(BLOCK_COMMENT)
    return None


def tracked_files() -> list[str]:
    output = subprocess.run(["git", "ls-files"], cwd=ROOT, check=True, capture_output=True, text=True).stdout
    return [path for path in output.splitlines() if (ROOT / path).is_file()]


def main() -> int:
    found = 0
    for path in tracked_files():
        check = checker_for(path)
        if check is None:
            continue
        for line in check((ROOT / path).read_text(encoding="utf-8")):
            print(f"{path}:{line}: comments and docstrings are not allowed; put intent in names, types or tests")
            found += 1
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
