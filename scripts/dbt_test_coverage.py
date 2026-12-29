"""Покрытие тестами по манифесту dbt."""
from __future__ import annotations

import json
import sys
from collections import defaultdict
from pathlib import Path


def _root(start: Path) -> Path:
    for c in [start, *start.parents]:
        if (c / "pyproject.toml").exists():
            return c
    raise RuntimeError("Корень проекта не найден")


ROOT = _root(Path(__file__).resolve())
DEFAULT = ROOT / "dbt" / "Core" / "target" / "manifest.json"
SKIP = {".venv", "dbt_packages", "node_modules", ".git"}


def find_manifest() -> Path:
    if len(sys.argv) > 1:
        p = Path(sys.argv[1])
        p = p if p.is_absolute() else ROOT / p
        if not p.exists():
            sys.exit(f"Нет файла: {p}")
        return p
    if DEFAULT.exists():
        return DEFAULT
    cands = [p for p in ROOT.rglob("manifest.json")
             if p.parent.name == "target" and not (SKIP & set(p.parts))]
    if not cands:
        sys.exit("manifest.json не найден. Выполните dbt parse или dbt build.")
    return max(cands, key=lambda p: p.stat().st_mtime)


m_path = find_manifest()
print(f"Манифест: {m_path}\n")
m = json.loads(m_path.read_text(encoding="utf-8"))

tests = defaultdict(list)
for n in m["nodes"].values():
    if n["resource_type"] == "test":
        for dep in n.get("depends_on", {}).get("nodes", []):
            tests[dep].append(n["name"])

models = sorted((n for n in m["nodes"].values() if n["resource_type"] == "model"),
                key=lambda x: x["name"])

print(f"{'модель':34} {'тестов':>7}  статус")
gaps = []
for n in models:
    cnt = len(tests.get(n["unique_id"], []))
    flag = "OK" if cnt else "БЕЗ ТЕСТОВ"
    if not n.get("config", {}).get("enabled", True):
        flag += " / DISABLED"
    print(f"{n['name']:34} {cnt:>7}  {flag}")
    if not cnt:
        gaps.append(n["name"])

print(f"\nмоделей: {len(models)}, без тестов: {len(gaps)}")
for g in gaps:
    print(f"  — {g}")