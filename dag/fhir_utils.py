"""Funcoes pequenas para leitura e navegacao de recursos FHIR."""

from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path
from typing import Any

from dag.config import PSEUDONYMIZE, PSEUDO_SALT


def pseudonymize(value: str | None) -> str | None:
    """Retorna CNS/CPF bruto ou SHA-256(value+salt), conforme ambiente."""
    if not value:
        return value
    if not PSEUDONYMIZE:
        return value
    return hashlib.sha256(f"{value}{PSEUDO_SALT}".encode("utf-8")).hexdigest()


def open_json(path: str) -> Any:
    """Abre arquivo .json ou .json.gz como objeto Python."""
    p = Path(path)
    if p.suffix == ".gz":
        with gzip.open(p, "rt", encoding="utf-8") as f:
            return json.load(f)
    with open(p, "r", encoding="utf-8") as f:
        return json.load(f)


def safe(obj: Any, *keys: Any, default: Any = None) -> Any:
    """Navega em dict/list aninhado sem levantar KeyError/IndexError."""
    cur = obj
    for key in keys:
        if cur is None:
            return default
        if isinstance(cur, dict):
            cur = cur.get(key)
        elif isinstance(cur, list) and isinstance(key, int):
            cur = cur[key] if key < len(cur) else None
        else:
            return default
    return cur if cur is not None else default


def coding(obj: dict, path_list: list, idx: int = 0) -> tuple[str | None, str | None, str | None]:
    """Extrai (system, code, display) de um CodeableConcept.coding[idx]."""
    coding_list = safe(obj, *path_list) or []
    if isinstance(coding_list, list) and len(coding_list) > idx:
        item = coding_list[idx]
        return item.get("system"), item.get("code"), item.get("display")
    return None, None, None


def unwrap_bundle(data: Any) -> list[dict]:
    """Retorna recursos de Bundle/lista ou o recurso unico em uma lista."""
    if isinstance(data, list):
        return data
    if isinstance(data, dict) and data.get("resourceType") == "Bundle":
        return [entry["resource"] for entry in data.get("entry", []) if "resource" in entry]
    return [data] if isinstance(data, dict) else []


def strip_runtime_fields(obj: dict) -> dict:
    """Remove metadados anexados em runtime antes de persistir raw_json."""
    if not isinstance(obj, dict):
        return obj
    copy = dict(obj)
    copy.pop("_bundle_resources", None)
    return copy


def reference_id(reference: str | None) -> str | None:
    """Extrai o id final de uma referencia FHIR como Patient/123."""
    if not reference:
        return None
    return reference.split("/")[-1]

