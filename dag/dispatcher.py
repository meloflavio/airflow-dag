"""Dispatcher do parsing FHIR -> Bronze."""

from __future__ import annotations

import logging

from dag.db import pg_execute
from dag.event_parsers import (
    parse_composition,
    parse_diagnostic_report,
    parse_immunization,
    parse_medication_dispense,
    parse_medication_request,
)
from dag.fhir_utils import open_json, unwrap_bundle
from dag.shared_resources import upsert_estabelecimento, upsert_paciente, upsert_profissional

log = logging.getLogger(__name__)

PARSERS = {
    "MedicationDispense": parse_medication_dispense,
    "MedicationRequest": parse_medication_request,
    "Immunization": parse_immunization,
    "Composition": parse_composition,
    "DiagnosticReport": parse_diagnostic_report,
    "Patient": lambda pg, res, mid, data_arquivo: upsert_paciente(pg, res, mid),
    "Organization": lambda pg, res, mid, data_arquivo: upsert_estabelecimento(pg, res, mid),
    "Practitioner": lambda pg, res, mid, data_arquivo: upsert_profissional(pg, res, mid),
}

PRIORITY_ORDER = ["Patient", "Organization", "Practitioner"]


def _priority(resource: dict) -> int:
    resource_type = resource.get("resourceType", "")
    try:
        return PRIORITY_ORDER.index(resource_type)
    except ValueError:
        return len(PRIORITY_ORDER)


def processar_arquivo(row: tuple, run_id: str) -> tuple[int, int, int]:
    """
    Processa um arquivo do manifest.

    Retorna (manifest_id, rows_inserted, rows_skipped).
    """
    manifest_id, local_path, fallback_resource_type, data_arquivo = row
    inserted = skipped = 0

    try:
        data = open_json(local_path)
        bundle_id = data.get("id") if isinstance(data, dict) and data.get("resourceType") == "Bundle" else None
        resources = unwrap_bundle(data)
        resources.sort(key=_priority)

        for resource in resources:
            try:
                resource["_bundle_resources"] = [dict(candidate) for candidate in resources]
                resource["_parent_bundle_id"] = bundle_id
            except Exception:
                pass

            resource_type = resource.get("resourceType", fallback_resource_type)
            parser = PARSERS.get(resource_type)
            if not parser:
                log.debug("ResourceType sem parser: %s", resource_type)
                skipped += 1
                continue
            try:
                parser(None, resource, manifest_id, data_arquivo)
                inserted += 1
            except Exception as exc:
                log.warning("Erro ao parsear %s/%s: %s", resource_type, resource.get("id"), exc)
                skipped += 1

        pg_execute(
            """
            UPDATE bronze.rnds_s3_manifest SET
                parse_status     = 'DONE',
                parsed_at        = now(),
                rows_inserted    = %s,
                rows_skipped     = %s,
                parse_dag_run_id = %s
            WHERE id = %s
            """,
            (inserted, skipped, run_id, manifest_id),
        )
    except Exception as exc:
        err = str(exc)[:500]
        pg_execute(
            """
            UPDATE bronze.rnds_s3_manifest SET
                parse_status = 'ERROR',
                parse_attempts = parse_attempts + 1,
                parse_error = %s
            WHERE id = %s
            """,
            (err, manifest_id),
        )
        pg_execute(
            """
            INSERT INTO bronze.rnds_processing_log
                (manifest_id, operation, status, dag_run_id, message)
            VALUES (%s,'PARSE','ERROR',%s,%s)
            """,
            (manifest_id, run_id, err),
        )
        inserted = 0

    return manifest_id, inserted, skipped
