"""Confined multi-format file staging and safe readers (CSV, TSV, JSON, NDJSON, XLSX)."""

from __future__ import annotations

import csv
import hashlib
import json
import re
import shutil
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from typing import Any
from uuid import uuid4

from mahoosuc_data import paths

SUPPORTED_FORMATS: frozenset[str] = frozenset({"csv", "tsv", "json", "ndjson", "xlsx"})
DEFAULT_MAX_FILE_BYTES = 25 * 1024 * 1024  # 25 MiB
DEFAULT_MAX_ROWS = 100_000
MAX_XLSX_UNCOMPRESSED_BYTES = 50 * 1024 * 1024  # 50 MiB zip-bomb cap

_CELL_REF_RE = re.compile(r"^([A-Z]+)(\d+)$")


def _detect_format(path: Path, explicit_format: str | None = None) -> str:
    fmt = (explicit_format or path.suffix.lstrip(".")).strip().lower()
    if fmt not in SUPPORTED_FORMATS:
        raise ValueError(
            f"Unsupported source format {fmt!r}; expected one of {sorted(SUPPORTED_FORMATS)}"
        )
    return fmt


def stage_file(
    source_path: str | Path,
    *,
    home: Path | None = None,
    source_format: str | None = None,
    max_bytes: int = DEFAULT_MAX_FILE_BYTES,
) -> dict[str, Any]:
    """Copy a validated source file into ``$HERMES_HOME/customer_data/staging/<stage_id>/``."""
    raw = str(source_path or "").strip()
    if not raw or "\x00" in raw:
        raise ValueError("Invalid source_path")
    if raw.startswith("~"):
        raise PermissionError("source_path cannot use '~' expansion")
    candidate = Path(raw)
    if ".." in candidate.parts:
        raise PermissionError("source_path traversal ('..') is blocked")

    resolved_src = candidate.expanduser().resolve()
    paths.assert_within_boundary(resolved_src, label="source_path")
    if not resolved_src.is_file():
        raise FileNotFoundError(f"Source file not found: {resolved_src}")

    fmt = _detect_format(resolved_src, source_format)
    size_bytes = resolved_src.stat().st_size
    if size_bytes > max_bytes:
        raise ValueError(f"Source file exceeds max_bytes ({size_bytes} > {max_bytes})")

    raw_bytes = resolved_src.read_bytes()
    sha256 = hashlib.sha256(raw_bytes).hexdigest()

    stage_id = f"stg_{uuid4().hex[:12]}"
    safe_name = re.sub(r"[^A-Za-z0-9_.-]", "_", resolved_src.name) or f"upload.{fmt}"
    if not safe_name.lower().endswith(f".{fmt}"):
        safe_name = f"{safe_name}.{fmt}"

    dest_dir = paths.staging_dir(home) / stage_id
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_path = dest_dir / safe_name
    shutil.copyfile(resolved_src, dest_path)

    return {
        "stage_id": stage_id,
        "staged_path": str(dest_path),
        "format": fmt,
        "sha256": sha256,
        "size_bytes": size_bytes,
    }


def _col_letters_to_index(letters: str) -> int:
    idx = 0
    for ch in letters:
        idx = idx * 26 + (ord(ch) - ord("A") + 1)
    return idx - 1


def _read_xlsx_rows(path: Path, max_rows: int) -> tuple[list[str], list[dict[str, Any]]]:
    with zipfile.ZipFile(path, "r") as zf:
        total_uncompressed = 0
        names: set[str] = set()
        for info in zf.infolist():
            member = info.filename
            if member.startswith("/") or member.startswith("\\") or ":" in member:
                raise PermissionError(f"Unsafe zip entry path in xlsx: {member!r}")
            if ".." in Path(member.replace("\\", "/")).parts:
                raise PermissionError(f"Zip-slip traversal detected in xlsx: {member!r}")
            total_uncompressed += int(info.file_size or 0)
            if total_uncompressed > MAX_XLSX_UNCOMPRESSED_BYTES:
                raise ValueError(
                    f"XLSX uncompressed size exceeds limit ({total_uncompressed} > {MAX_XLSX_UNCOMPRESSED_BYTES})"
                )
            names.add(member)

        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in names:
            ss_root = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            for si in ss_root.iter():
                if si.tag.endswith("}si") or si.tag == "si":
                    parts = [
                        (t.text or "")
                        for t in si.iter()
                        if t.tag.endswith("}t") or t.tag == "t"
                    ]
                    shared_strings.append("".join(parts))

        sheet_candidates = sorted(
            n for n in names if n.startswith("xl/worksheets/sheet") and n.endswith(".xml")
        )
        if not sheet_candidates:
            raise ValueError("XLSX archive contains no worksheet XML")

        ws_root = ET.fromstring(zf.read(sheet_candidates[0]))
        parsed_rows: list[list[str]] = []
        for row_el in ws_root.iter():
            if not (row_el.tag.endswith("}row") or row_el.tag == "row"):
                continue
            row_map: dict[int, str] = {}
            max_col = -1
            for cell_el in row_el:
                if not (cell_el.tag.endswith("}c") or cell_el.tag == "c"):
                    continue
                ref = cell_el.attrib.get("r", "")
                match = _CELL_REF_RE.match(ref)
                col_idx = _col_letters_to_index(match.group(1)) if match else (max_col + 1)
                max_col = max(max_col, col_idx)

                ctype = cell_el.attrib.get("t", "")
                val_text = ""
                if ctype == "inlineStr":
                    val_text = "".join(
                        (t.text or "")
                        for t in cell_el.iter()
                        if t.tag.endswith("}t") or t.tag == "t"
                    )
                else:
                    v_el = next(
                        (ch for ch in cell_el if ch.tag.endswith("}v") or ch.tag == "v"),
                        None,
                    )
                    if v_el is not None and v_el.text is not None:
                        raw_v = v_el.text
                        if ctype == "s":
                            s_idx = int(raw_v)
                            val_text = shared_strings[s_idx] if 0 <= s_idx < len(shared_strings) else ""
                        else:
                            val_text = raw_v
                row_map[col_idx] = val_text
            if max_col >= 0:
                parsed_rows.append([row_map.get(i, "") for i in range(max_col + 1)])

    if not parsed_rows:
        return [], []
    headers = [str(h or "").strip() for h in parsed_rows[0]]
    data_rows = parsed_rows[1:]
    if len(data_rows) > max_rows:
        raise ValueError(f"Row count exceeds max_rows ({len(data_rows)} > {max_rows})")
    records: list[dict[str, Any]] = []
    for vals in data_rows:
        rec = {headers[i]: (vals[i] if i < len(vals) else "") for i in range(len(headers)) if headers[i]}
        records.append(rec)
    return [h for h in headers if h], records


def read_confined_source_rows(
    source_path: str | Path,
    *,
    allowed_root: Path,
    label: str = "source_path",
    source_format: str | None = None,
    max_rows: int = DEFAULT_MAX_ROWS,
    max_bytes: int = DEFAULT_MAX_FILE_BYTES,
) -> tuple[list[str], list[dict[str, Any]], str]:
    """Read rows from a file strictly confined under *allowed_root*."""
    resolved = paths.resolve_confined_path(
        source_path,
        allowed_root=allowed_root,
        label=label,
    )
    if not resolved.is_file():
        raise FileNotFoundError(f"Source file not found: {resolved}")

    size_bytes = resolved.stat().st_size
    if size_bytes > max_bytes:
        raise ValueError(f"Source file exceeds max_bytes ({size_bytes} > {max_bytes})")

    file_sha256 = hashlib.sha256(resolved.read_bytes()).hexdigest()
    fmt = _detect_format(resolved, source_format)

    if fmt in ("csv", "tsv"):
        delimiter = "\t" if fmt == "tsv" else ","
        with resolved.open("r", encoding="utf-8-sig", newline="") as fh:
            reader = csv.DictReader(fh, delimiter=delimiter)
            headers = [str(h).strip() for h in (reader.fieldnames or []) if str(h).strip()]
            rows: list[dict[str, Any]] = []
            for row in reader:
                if len(rows) >= max_rows:
                    raise ValueError(f"Row count exceeds max_rows ({max_rows})")
                clean_row = {
                    str(k).strip(): v
                    for k, v in row.items()
                    if k is not None and str(k).strip()
                }
                rows.append(clean_row)
        return headers, rows, file_sha256

    if fmt == "json":
        loaded = json.loads(resolved.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            for key in ("records", "data", "rows"):
                if isinstance(loaded.get(key), list):
                    loaded = loaded[key]
                    break
        if not isinstance(loaded, list):
            raise ValueError("JSON source must be an array of objects or {records: [...]}")
        if len(loaded) > max_rows:
            raise ValueError(f"Row count exceeds max_rows ({len(loaded)} > {max_rows})")
        rows = [dict(item) for item in loaded if isinstance(item, dict)]
        if len(rows) != len(loaded):
            raise ValueError("Every element in JSON source must be an object")
        headers = list(dict.fromkeys(k for r in rows for k in r.keys()))
        return headers, rows, file_sha256

    if fmt == "ndjson":
        rows = []
        with resolved.open("r", encoding="utf-8") as fh:
            for line in fh:
                stripped = line.strip()
                if not stripped:
                    continue
                if len(rows) >= max_rows:
                    raise ValueError(f"Row count exceeds max_rows ({max_rows})")
                item = json.loads(stripped)
                if not isinstance(item, dict):
                    raise ValueError("Each NDJSON line must be a JSON object")
                rows.append(item)
        headers = list(dict.fromkeys(k for r in rows for k in r.keys()))
        return headers, rows, file_sha256

    headers, rows = _read_xlsx_rows(resolved, max_rows)
    return headers, rows, file_sha256


def read_staged_rows(
    staged_path: str | Path,
    *,
    home: Path | None = None,
    source_format: str | None = None,
    max_rows: int = DEFAULT_MAX_ROWS,
    max_bytes: int = DEFAULT_MAX_FILE_BYTES,
) -> tuple[list[str], list[dict[str, Any]], str]:
    """Read rows from a file strictly confined under ``$HERMES_HOME/customer_data/staging``."""
    return read_confined_source_rows(
        staged_path,
        allowed_root=paths.staging_dir(home),
        label="staged_path",
        source_format=source_format,
        max_rows=max_rows,
        max_bytes=max_bytes,
    )
