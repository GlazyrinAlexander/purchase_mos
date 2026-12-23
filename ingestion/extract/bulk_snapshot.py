"""Bulk-выгрузка наборов Москвы: каталог релизов, скачивание, инспекция и валидация CSV."""
from __future__ import annotations

import argparse
import csv
import io
import re
import sys
import zipfile
from collections import defaultdict
from pathlib import Path


def _find_root(start: Path) -> Path:
    for c in [start, *start.parents]:
        if (c / "pyproject.toml").exists() or (c / "config" / "settings.py").exists():
            return c
    raise RuntimeError("Корень проекта не найден (нет pyproject.toml / config/settings.py)")


ROOT = _find_root(Path(__file__).resolve())
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import requests
from config.settings import settings

EXPORT_URL = "https://data-v2.mos.ru/api/v2/odata/export/catalog"
BULK_DIR = settings.raw_path / "bulk"


def raise_csv_limit() -> int:
    """csv по умолчанию режет поля >128 КБ. На Windows maxsize не влезает в C long."""
    limit = sys.maxsize
    while True:
        try:
            csv.field_size_limit(limit)
            return limit
        except OverflowError:
            limit //= 10


def probe_size(id_file: int) -> int | None:
    try:
        r = requests.get(EXPORT_URL, params={"idFile": id_file},
                         stream=True, timeout=(10, 60))
    except Exception as e:
        print(f"   idFile={id_file} FAIL {type(e).__name__}")
        return None
    try:
        if r.status_code != 200:
            return None
        cl = r.headers.get("Content-Length")
        return int(cl) if cl and cl.isdigit() else None
    finally:
        r.close()


def cmd_catalog(args) -> None:
    path = Path(args.passport)
    if not path.is_absolute():
        path = ROOT / path
    if not path.exists():
        sys.exit(f"Паспорт не найден: {path}")

    by_date: dict[str, list[int]] = defaultdict(list)
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        for row in csv.reader(f, delimiter=";"):
            if len(row) < 2:
                continue
            m = re.match(r"^data-\d{8}-release-(\d{8})$", row[0].strip())
            idm = re.search(r"idFile=(\d+)", row[1])
            if m and idm:
                by_date[m.group(1)].append(int(idm.group(1)))

    print(f"Релизов в паспорте: {len(by_date)}")
    for date in sorted(by_date, reverse=True)[: args.dates]:
        print(f"\nrelease {date}:")
        best = None
        for fid in by_date[date]:
            size = probe_size(fid)
            mb = f"{size / 1048576:.1f} MB" if size else "?"
            print(f"   idFile={fid:<10} {mb}")
            if size and (best is None or size > best[1]):
                best = (fid, size)
        if best:
            print(f"   → крупнейший: {best[0]} ({best[1] / 1048576:.1f} MB)")


def _decode_head(head: bytes) -> tuple[str, str]:
    cut = head.rfind(b"\n")
    if cut > 0:
        head = head[: cut + 1]
    for enc in ("utf-8-sig", "utf-8", "cp1251"):
        try:
            return head.decode(enc), enc
        except UnicodeDecodeError:
            continue
    return head.decode("utf-8", errors="replace"), "utf-8"


def _sniff_delim(text: str) -> str:
    first = text.split("\n", 1)[0]
    return max((";", ",", "\t"), key=first.count)


def inspect_zip(path: Path, count_rows: bool, header_rows: int, expected: int | None) -> None:
    raise_csv_limit()

    with zipfile.ZipFile(path) as z:
        print("\nСодержимое ZIP:")
        for i in z.infolist():
            print(f"   {i.filename}  uncompressed={i.file_size / 1048576:.1f} MB")
        name = z.namelist()[0]

        with z.open(name) as raw:
            head = raw.read(1_048_576)
        text, enc = _decode_head(head)
        delim = _sniff_delim(text)
        rows = list(csv.reader(io.StringIO(text), delimiter=delim))

        header = rows[0] if rows else []
        print(f"\n   encoding={enc}  delimiter={delim!r}  колонок={len(header)}")
        print(f"   header: {header}")
        for i in range(1, min(header_rows, len(rows))):
            print(f"   строка {i + 1} (подписи?): {[c[:40] for c in rows[i]]}")
        if len(rows) > header_rows:
            print(f"   первая данные: {[c[:130] for c in rows[header_rows]]}")

        gid_idx = header.index("global_id") if "global_id" in header else None
        print(f"   индекс global_id: {gid_idx}")

        if not count_rows:
            return

        print("\n   считаю и валидирую…")
        total = bad_gid = link_rows = 0
        max_field = 0
        bad_samples: list[list[str]] = []

        with z.open(name) as raw:
            wrapper = io.TextIOWrapper(raw, encoding=enc, errors="replace", newline="")
            reader = csv.reader(wrapper, delimiter=delim)
            for n, row in enumerate(reader):
                if n < header_rows:
                    continue
                total += 1
                for c in row:
                    if len(c) > max_field:
                        max_field = len(c)
                if any("LinkValue@" in c for c in row):
                    link_rows += 1
                if gid_idx is not None:
                    val = row[gid_idx].strip() if gid_idx < len(row) else ""
                    if not val.isdigit():
                        bad_gid += 1
                        if len(bad_samples) < 3:
                            bad_samples.append([c[:60] for c in row])

        print(f"\n   строк данных: {total}")
        print(f"   максимальная длина поля: {max_field}")
        print(f"   строк с LinkValue@ (битые ссылки): {link_rows}")
        print(f"   строк с нечисловым global_id: {bad_gid}")
        if expected is not None:
            print(f"   ожидалось ItemsCount={expected}, расхождение={total - expected:+d}")
        for s in bad_samples:
            print(f"   пример обрывка: {s}")


def cmd_fetch(args) -> None:
    dest_dir = BULK_DIR / str(args.dataset)
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / f"{args.id_file}.zip"

    if dest.exists():
        print(f"Уже скачан: {dest} ({dest.stat().st_size / 1048576:.1f} MB)")
    else:
        print(f"Качаю idFile={args.id_file} → {dest}")
        with requests.get(EXPORT_URL, params={"idFile": args.id_file},
                          stream=True, timeout=(10, 1800)) as r:
            r.raise_for_status()
            total = int(r.headers.get("Content-Length") or 0)
            got = 0
            with dest.open("wb") as f:
                for chunk in r.iter_content(1024 * 1024):
                    f.write(chunk)
                    got += len(chunk)
                    if total:
                        print(f"\r   {got / 1048576:.1f} / {total / 1048576:.1f} MB "
                              f"({got * 100 / total:.1f}%)", end="", flush=True)
        print()

    inspect_zip(dest, args.count_rows, args.header_rows, args.expected)


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)

    c = sub.add_parser("catalog")
    c.add_argument("--passport", required=True)
    c.add_argument("--dates", type=int, default=2)
    c.set_defaults(func=cmd_catalog)

    f = sub.add_parser("fetch")
    f.add_argument("--dataset", type=int, required=True)
    f.add_argument("--id-file", type=int, required=True)
    f.add_argument("--count-rows", action="store_true")
    f.add_argument("--header-rows", type=int, default=2)
    f.add_argument("--expected", type=int, default=None)
    f.set_defaults(func=cmd_fetch)

    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()