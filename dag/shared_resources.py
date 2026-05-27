"""Upserts dos recursos FHIR compartilhados por varios eventos."""

from __future__ import annotations

import json

from dag.db import pg_execute, pg_fetchone
from dag.fhir_utils import coding, pseudonymize, safe, strip_runtime_fields


def upsert_paciente(_pg, res: dict, manifest_id: int) -> int | None:
    """Patient/BRIndividuo -> bronze.br_paciente."""
    fhir_id = res.get("id")
    if not fhir_id:
        return None

    cns_raw = None
    for ident in res.get("identifier", []):
        system = ident.get("system", "").lower()
        if "cns" in system or "cartao-nacional-saude" in system:
            cns_raw = ident.get("value")
            break
    if not cns_raw:
        cns_raw = next((ident.get("value") for ident in res.get("identifier", []) if ident.get("value")), None)
    cns_value = pseudonymize(cns_raw or f"NO_CNS_{fhir_id}")

    address = safe(res, "address", 0) or {}
    cd_municipio = None
    for ext in address.get("extension", []):
        if "municipio" in ext.get("url", "").lower():
            cd_municipio = safe(ext, "valueCodeableConcept", "coding", 0, "code") or safe(ext, "valueCoding", "code")
            break

    raca_ext = next((e for e in res.get("extension", []) if "racaEtnia" in e.get("url", "")), None)
    gender = res.get("gender")
    sexo_biologico = gender[0].upper() if isinstance(gender, str) and gender else None

    row = pg_fetchone("SELECT id FROM bronze.br_paciente WHERE fhir_id = %s", (fhir_id,))
    raw_json = json.dumps(strip_runtime_fields(res))
    if row:
        pg_execute(
            """
            UPDATE bronze.br_paciente SET
                obito = %s,
                data_obito = %s,
                cd_municipio_residencia = COALESCE(%s, cd_municipio_residencia),
                nm_municipio_residencia = COALESCE(%s, nm_municipio_residencia),
                uf_residencia = COALESCE(%s, uf_residencia),
                raw_json = %s::jsonb,
                updated_at = now()
            WHERE fhir_id = %s
            """,
            (
                res.get("deceasedBoolean", False),
                res.get("deceasedDateTime"),
                cd_municipio,
                address.get("city"),
                address.get("state"),
                raw_json,
                fhir_id,
            ),
        )
        return row[0]

    pg_execute(
        """
        INSERT INTO bronze.br_paciente
            (fhir_id, cns, data_nascimento, sexo_biologico,
             raca_cor, raca_cor_display, cd_municipio_residencia,
             nm_municipio_residencia, uf_residencia, obito, data_obito,
             raw_json, source_manifest_id)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        (
            fhir_id,
            cns_value,
            res.get("birthDate"),
            sexo_biologico,
            safe(raca_ext, "valueCodeableConcept", "coding", 0, "code"),
            safe(raca_ext, "valueCodeableConcept", "coding", 0, "display"),
            cd_municipio,
            address.get("city"),
            address.get("state"),
            res.get("deceasedBoolean", False),
            res.get("deceasedDateTime"),
            raw_json,
            manifest_id,
        ),
    )
    row = pg_fetchone("SELECT id FROM bronze.br_paciente WHERE fhir_id = %s", (fhir_id,))
    return row[0] if row else None


def upsert_estabelecimento(_pg, res: dict, manifest_id: int) -> int | None:
    """Organization -> bronze.br_estabelecimento."""
    fhir_id = res.get("id")
    if not fhir_id:
        return None

    cd_cnes = next(
        (ident.get("value") for ident in res.get("identifier", []) if "cnes" in ident.get("system", "").lower()),
        None,
    )
    if not cd_cnes:
        return None
    cnpj = next(
        (ident.get("value") for ident in res.get("identifier", []) if "cnpj" in ident.get("system", "").lower()),
        None,
    )
    address = safe(res, "address", 0) or {}
    _, tp_code, tp_display = coding(res, ["type", 0, "coding"])

    pg_execute(
        """
        INSERT INTO bronze.br_estabelecimento
            (fhir_id, cd_cnes, cnpj, nm_estabelecimento,
             tp_estabelecimento, tp_estabelecimento_display,
             nm_municipio, uf, logradouro, cep, raw_json, source_manifest_id)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
        ON CONFLICT (fhir_id) DO UPDATE SET
            nm_estabelecimento = EXCLUDED.nm_estabelecimento,
            nm_municipio = COALESCE(EXCLUDED.nm_municipio, bronze.br_estabelecimento.nm_municipio),
            updated_at = now()
        """,
        (
            fhir_id,
            cd_cnes,
            cnpj,
            res.get("name"),
            tp_code,
            tp_display,
            address.get("city"),
            address.get("state"),
            (address.get("line") or [None])[0],
            (address.get("postalCode", "").replace("-", "")[:8] or None),
            json.dumps(strip_runtime_fields(res)),
            manifest_id,
        ),
    )
    row = pg_fetchone("SELECT id FROM bronze.br_estabelecimento WHERE fhir_id = %s", (fhir_id,))
    return row[0] if row else None


def upsert_profissional(_pg, res: dict, manifest_id: int) -> int | None:
    """Practitioner -> bronze.br_profissional."""
    fhir_id = res.get("id")
    if not fhir_id:
        return None

    cns_raw = None
    tp_conselho = nr_registro = uf_registro = None
    for ident in res.get("identifier", []):
        system = ident.get("system", "").lower()
        if "cns" in system:
            cns_raw = ident.get("value")
        for conselho in ["crm", "cro", "coren", "crf", "crfa"]:
            if conselho in system:
                tp_conselho = conselho.upper()
                nr_registro = ident.get("value")
                uf_registro = safe(ident, "extension", 0, "valueCode")

    qual = safe(res, "qualification", 0) or {}
    pg_execute(
        """
        INSERT INTO bronze.br_profissional
            (fhir_id, cns, tp_conselho, nr_registro,
             uf_registro, cd_cbo, ds_cbo, raw_json, source_manifest_id)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        (
            fhir_id,
            pseudonymize(cns_raw or f"NO_CNS_{fhir_id}"),
            tp_conselho,
            nr_registro,
            uf_registro,
            safe(qual, "code", "coding", 0, "code"),
            safe(qual, "code", "coding", 0, "display"),
            json.dumps(strip_runtime_fields(res)),
            manifest_id,
        ),
    )
    row = pg_fetchone("SELECT id FROM bronze.br_profissional WHERE fhir_id = %s", (fhir_id,))
    return row[0] if row else None
