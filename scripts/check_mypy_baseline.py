import re
import subprocess
import sys
import tomllib
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ERROR = re.compile(r"^(?P<path>[\w/]+)\.py:\d+: error: .*\[(?P<code>[a-z-]+)\]$")


def baseline() -> Counter[tuple[str, str]]:
    config = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    table = config["tool"]["vodhunter"]["mypy-baseline"]
    return Counter({(module, code): count for module, codes in table.items() for code, count in codes.items()})


def main() -> int:
    result = subprocess.run([sys.executable, "-m", "mypy"], cwd=ROOT, capture_output=True, text=True)
    errors: dict[tuple[str, str], list[str]] = {}
    for line in result.stdout.splitlines():
        match = ERROR.match(line)
        if match:
            key = (match["path"].replace("/", "."), match["code"])
            errors.setdefault(key, []).append(line)
    if result.returncode not in (0, 1) or (result.returncode == 1 and not errors):
        print(result.stdout + result.stderr)
        return 1

    expected = baseline()
    failed = False
    for key in sorted(set(errors) | set(expected)):
        found = len(errors.get(key, []))
        allowed = expected.get(key, 0)
        module, code = key
        if found > allowed:
            failed = True
            print(f"{module} [{code}]: {found} errors, baseline allows {allowed}")
            print("\n".join(errors[key]))
        elif found < allowed:
            failed = True
            print(f"{module} [{code}]: baseline is {allowed} but only {found} remain; lower it in pyproject.toml")
    if not failed:
        print(f"mypy matches the baseline ({sum(expected.values())} known errors)")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
