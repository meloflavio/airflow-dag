"""Parsers dos eventos FHIR para as tabelas Bronze."""

from __future__ import annotations

import json
import logging

from dag.db import pg_execute, pg_fetchone
from dag.fhir_utils import coding, reference_id, safe, strip_runtime_fields
from dag.shared_resources import upsert_paciente

log = logging.getLogger(__name__)


def _paciente_por_ref(ref: str | None) -> tuple[int | None, str | None]:
    fhir_id = reference_id(ref)
    if not fhir_id:
        return None, None
    row = pg_fetchone("SELECT id, cns FROM bronze.br_paciente WHERE fhir_id = %s", (fhir_id,))
    return row if row else (None, None)


def _paciente_por_subject(subject: dict | None, manifest_id: int) -> tuple[int | None, str | None]:
    if not subject:
        return None, None
    paciente_id, cns_paciente = _paciente_por_ref(subject.get("reference"))
    if paciente_id:
        return paciente_id, cns_paciente

    identifier_value = safe(subject, "identifier", "value")
    if not identifier_value:
        return None, None
    minimal_id = f"PATIENT_IDENTIFIER:{identifier_value}"
    paciente_id = upsert_paciente(None, {"id": minimal_id, "identifier": [{"value": identifier_value}]}, manifest_id)
    row = pg_fetchone("SELECT id, cns FROM bronze.br_paciente WHERE fhir_id = %s", (minimal_id,))
    return row if row else (paciente_id, None)


def _estabelecimento_por_ref(ref: str | None) -> tuple[int | None, str | None]:
    fhir_id = reference_id(ref)
    if not fhir_id:
        return None, None
    row = pg_fetchone("SELECT id, cd_cnes FROM bronze.br_estabelecimento WHERE fhir_id = %s", (fhir_id,))
    return row if row else (None, None)


def _estabelecimento_por_actor(actor: dict | None) -> tuple[int | None, str | None]:
    if not actor:
        return None, None
    estabelecimento_id, cd_cnes = _estabelecimento_por_ref(actor.get("reference"))
    if estabelecimento_id:
        return estabelecimento_id, cd_cnes
    cd_cnes = safe(actor, "identifier", "value")
    if not cd_cnes:
        return None, None
    row = pg_fetchone("SELECT id, cd_cnes FROM bronze.br_estabelecimento WHERE cd_cnes = %s", (cd_cnes,))
    return row if row else (None, cd_cnes)


def _profissional_por_ref(ref: str | None) -> int | None:
    fhir_id = reference_id(ref)
    if not fhir_id:
        return None
    row = pg_fetchone("SELECT id FROM bronze.br_profissional WHERE fhir_id = %s", (fhir_id,))
    return row[0] if row else None


def parse_medication_dispense(_pg, res: dict, manifest_id: int, data_arquivo: str) -> None:
    """REDFM: MedicationDispense -> redfm_item_medicamento."""
    fhir_id = res.get("id")
    if not fhir_id:
        return

    paciente_id, cns_paciente = _paciente_por_subject(res.get("subject"), manifest_id)
    estabelecimento_id, cd_cnes = _estabelecimento_por_actor(safe(res, "performer", 0, "actor"))
    med_system, med_code, med_display = coding(res, ["medicationCodeableConcept", "coding"])
    qty = res.get("quantity") or {}
    composition_id = None

    comp_ref = safe(res, "context", "reference")
    if comp_ref:
        row = pg_fetchone("SELECT id FROM bronze.redfm_dispensacao WHERE fhir_id = %s", (reference_id(comp_ref),))
        composition_id = row[0] if row else None

    if composition_id is None:
        synthetic_id = f"synthetic_{fhir_id}"
        pg_execute(
            """
            INSERT INTO bronze.redfm_dispensacao
                (fhir_id, manifest_id, status, cns_paciente,
                 paciente_id, estabelecimento_id, cd_cnes_dispensador, data_arquivo)
            VALUES (%s,%s,'final',%s,%s,%s,%s,%s)
            ON CONFLICT (fhir_id) DO NOTHING
            """,
            (synthetic_id, manifest_id, cns_paciente, paciente_id, estabelecimento_id, cd_cnes, data_arquivo),
        )
        row = pg_fetchone("SELECT id FROM bronze.redfm_dispensacao WHERE fhir_id = %s", (synthetic_id,))
        composition_id = row[0] if row else None

    pg_execute(
        """
        INSERT INTO bronze.redfm_item_medicamento
            (fhir_id, dispensacao_id, medication_system, medication_code,
             medication_display, quantidade_dispensada, unidade_dispensada,
             status, data_dispensacao, based_on_ref, raw_json)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        (
            fhir_id,
            composition_id,
            med_system,
            med_code,
            med_display,
            qty.get("value"),
            qty.get("unit") or qty.get("code"),
            res.get("status"),
            res.get("whenHandedOver"),
            safe(res, "authorizingPrescription", 0, "reference"),
            json.dumps(strip_runtime_fields(res)),
        ),
    )


def parse_medication_request(_pg, res: dict, manifest_id: int, data_arquivo: str) -> None:
    """REPM: MedicationRequest -> repm_prescricao."""
    fhir_id = res.get("id")
    if not fhir_id:
        return

    paciente_id, cns_paciente = _paciente_por_subject(res.get("subject"), manifest_id)
    profissional_id = _profissional_por_ref(safe(res, "requester", "reference"))
    cd_cnes = None
    for ext in safe(res, "requester", "extension") or []:
        if "cnes" in ext.get("url", "").lower():
            cd_cnes = ext.get("valueString") or ext.get("valueCode")
    estabelecimento_id = None
    if cd_cnes:
        row = pg_fetchone("SELECT id FROM bronze.br_estabelecimento WHERE cd_cnes = %s", (cd_cnes,))
        estabelecimento_id = row[0] if row else None

    med_system, med_code, med_display = coding(res, ["medicationCodeableConcept", "coding"])
    cid_system, cid_code, cid_display = coding(res, ["reasonCode", 0, "coding"])
    dispense = res.get("dispenseRequest") or {}
    qty = dispense.get("quantity") or {}
    dosage = safe(res, "dosageInstruction", 0) or {}
    dose_qty = safe(dosage, "doseAndRate", 0, "doseQuantity") or {}

    pg_execute(
        """
        INSERT INTO bronze.repm_prescricao
            (fhir_id, manifest_id, status, intent,
             medication_system, medication_code, medication_display,
             paciente_id, cns_paciente, profissional_id,
             estabelecimento_id, cd_cnes, encounter_ref,
             cid_system, cid_code, cid_display,
             dose_quantidade, dose_unidade, via_administracao,
             qtd_prescrita, unidade_prescrita,
             data_prescricao, raw_json, data_arquivo)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
                %s,%s,%s,%s,%s,%s,%s::jsonb,%s)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        (
            fhir_id,
            manifest_id,
            res.get("status"),
            res.get("intent"),
            med_system,
            med_code,
            med_display,
            paciente_id,
            cns_paciente,
            profissional_id,
            estabelecimento_id,
            cd_cnes,
            safe(res, "encounter", "reference"),
            cid_system,
            cid_code,
            cid_display,
            dose_qty.get("value"),
            dose_qty.get("unit"),
            safe(dosage, "route", "coding", 0, "display"),
            qty.get("value"),
            qty.get("unit"),
            res.get("authoredOn"),
            json.dumps(strip_runtime_fields(res)),
            data_arquivo,
        ),
    )


def parse_immunization(_pg, res: dict, manifest_id: int, data_arquivo: str) -> None:
    """RIA: Immunization -> ria_imunizacao."""
    fhir_id = res.get("id")
    if not fhir_id:
        return

    paciente_id, cns_paciente = _paciente_por_subject(res.get("patient"), manifest_id)

    estabelecimento_id, cd_cnes = _estabelecimento_por_actor(res.get("location"))
    profissional_id = _profissional_por_ref(safe(res, "performer", 0, "actor", "reference"))
    site_system, site_code, site_display = coding(res, ["site", "coding"])
    route_system, route_code, route_display = coding(res, ["route", "coding"])
    vac_system, vac_code, vac_display = coding(res, ["vaccineCode", "coding"])

    dose_ext = next((e for e in res.get("extension", []) if "dose" in e.get("url", "").lower()), None)
    nr_dose = safe(dose_ext, "valueString") or safe(dose_ext, "valueCoding", "code")
    for protocol in res.get("protocolApplied", []):
        nr_dose = nr_dose or protocol.get("doseNumberString") or protocol.get("doseNumberPositiveInt")

    grupo_atendimento = estrategia_vacinacao = None
    for ext in res.get("extension", []):
        url = ext.get("url", "").lower()
        if "grupodeatendimento" in url or "grupoatendimento" in url:
            grupo_atendimento = safe(ext, "valueCodeableConcept", "coding", 0, "code")
        if "estrategiavacinacao" in url:
            estrategia_vacinacao = safe(ext, "valueCodeableConcept", "coding", 0, "code")

    profile_url = safe(res, "meta", "profile", 0) or ""
    fhir_profile = safe(res, "_parent_fhir_profile") or profile_url
    tipo_ria = "RIA-C" if "campanha" in fhir_profile.lower() or "campaign" in fhir_profile.lower() else "RIA-R"
    fabricante = safe(res, "manufacturer", "identifier", "value") or safe(res, "manufacturer", "display")

    pg_execute(
        """
        INSERT INTO bronze.ria_imunizacao
            (fhir_id, manifest_id, tipo_ria, status,
             vacina_system, vacina_code, vacina_display, nr_dose,
             dose_display, grupo_atendimento, estrategia_vacinacao,
             paciente_id, cns_paciente, estabelecimento_id, cd_cnes,
             profissional_id, data_aplicacao, data_vencimento_vacina,
             nr_lote, fabricante, sistema_origem, nr_campanha, nm_campanha,
             motivo_nao_aplicacao, composition_id, bundle_id, fhir_profile,
             raw_json, data_arquivo)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
                %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        (
            fhir_id,
            manifest_id,
            tipo_ria,
            res.get("status"),
            vac_system,
            vac_code,
            vac_display,
            nr_dose,
            nr_dose,
            grupo_atendimento,
            estrategia_vacinacao,
            paciente_id,
            cns_paciente,
            estabelecimento_id,
            cd_cnes,
            profissional_id,
            res.get("occurrenceDateTime"),
            None,
            res.get("lotNumber"),
            fabricante,
            fhir_profile or "Immunization",
            None,
            None,
            None,
            safe(res, "_parent_composition_id"),
            safe(res, "_parent_bundle_id"),
            fhir_profile,
            json.dumps(strip_runtime_fields(res)),
            data_arquivo,
        ),
    )


def parse_composition(_pg, res: dict, manifest_id: int, data_arquivo: str) -> None:
    """Composition -> RAC, REDFM ou RIRA, conforme profile RNDS."""
    profile_url = safe(res, "meta", "profile", 0) or ""
    fhir_id = res.get("id") or safe(res, "_parent_bundle_id")
    if not fhir_id:
        return
    paciente_id, cns_paciente = _paciente_por_subject(res.get("subject"), manifest_id)
    estabelecimento_id, cd_cnes = _estabelecimento_por_actor(safe(res, "author", 0))
    status = res.get("status", "final")
    data_doc = res.get("date")
    raw_json = json.dumps(strip_runtime_fields(res))

    if "RegistroAtendimentoClinico" in profile_url or "RAC" in profile_url:
        pg_execute(
            """
            INSERT INTO bronze.rac_atendimento
                (fhir_id, manifest_id, status, data_documento,
                 paciente_id, cns_paciente, estabelecimento_id, cd_cnes,
                 fhir_profile, raw_json, data_arquivo)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
            ON CONFLICT (fhir_id) DO NOTHING
            """,
            (fhir_id, manifest_id, status, data_doc, paciente_id, cns_paciente, estabelecimento_id, cd_cnes, profile_url, raw_json, data_arquivo),
        )
    elif "RegistroEletronicoDispensacao" in profile_url or "REDFM" in profile_url:
        _, tipo_code, tipo_display = coding(res, ["type", "coding"])
        pg_execute(
            """
            INSERT INTO bronze.redfm_dispensacao
                (fhir_id, manifest_id, status, tipo_documento_code,
                 tipo_documento_display, data_documento,
                 paciente_id, cns_paciente, estabelecimento_id, cd_cnes_dispensador,
                 fhir_profile, raw_json, data_arquivo)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
            ON CONFLICT (fhir_id) DO NOTHING
            """,
            (fhir_id, manifest_id, status, tipo_code, tipo_display, data_doc, paciente_id, cns_paciente, estabelecimento_id, cd_cnes, profile_url, raw_json, data_arquivo),
        )
    elif "RegulacaoAssistencial" in profile_url or "RIRA" in profile_url:
        pg_execute(
            """
            INSERT INTO bronze.rira_internacao
                (fhir_id, manifest_id, status, data_solicitacao,
                 paciente_id, cns_paciente, estabelecimento_id, cd_cnes_internador,
                 fhir_profile, raw_json, data_arquivo)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
            ON CONFLICT (fhir_id) DO NOTHING
            """,
            (fhir_id, manifest_id, status, data_doc, paciente_id, cns_paciente, estabelecimento_id, cd_cnes, profile_url, raw_json, data_arquivo),
        )
    else:
        _dispatch_embedded_resources(res, manifest_id, data_arquivo, profile_url)


def _dispatch_embedded_resources(res: dict, manifest_id: int, data_arquivo: str, profile_url: str) -> None:
    from dag.dispatcher import PARSERS

    dispatched = 0
    for section in res.get("section", []):
        for entry in section.get("entry", []):
            inner = entry.get("resource") or entry.get("item")
            if not inner and entry.get("reference") and "_bundle_resources" in res:
                ref_id = reference_id(entry.get("reference"))
                inner = next((candidate for candidate in res["_bundle_resources"] if candidate.get("id") == ref_id), None)
            if not isinstance(inner, dict):
                continue
            parser = PARSERS.get(inner.get("resourceType"))
            if parser:
                inner["_parent_composition_id"] = res.get("id")
                inner["_parent_bundle_id"] = res.get("_parent_bundle_id")
                inner["_parent_fhir_profile"] = profile_url
                parser(None, inner, manifest_id, data_arquivo)
                dispatched += 1
    if not dispatched:
        log.warning("Composition com profile desconhecido: %s (id=%s)", profile_url, res.get("id"))


def parse_diagnostic_report(_pg, res: dict, manifest_id: int, data_arquivo: str) -> None:
    """REL: DiagnosticReport -> rel_exame."""
    fhir_id = res.get("id")
    if not fhir_id:
        return
    paciente_id, cns_paciente = _paciente_por_subject(res.get("subject"), manifest_id)
    estabelecimento_id, cd_cnes = _estabelecimento_por_actor(safe(res, "performer", 0))
    exame_system, exame_code, exame_display = coding(res, ["code", "coding"])

    pg_execute(
        """
        INSERT INTO bronze.rel_exame
            (fhir_id, manifest_id, status,
             exame_system, exame_code, exame_display,
             paciente_id, cns_paciente, estabelecimento_id, cd_cnes,
             data_coleta, data_resultado, conclusao,
             raw_json, data_arquivo)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        (
            fhir_id,
            manifest_id,
            res.get("status"),
            exame_system,
            exame_code,
            exame_display,
            paciente_id,
            cns_paciente,
            estabelecimento_id,
            cd_cnes,
            res.get("effectiveDateTime"),
            res.get("issued"),
            res.get("conclusion"),
            json.dumps(strip_runtime_fields(res)),
            data_arquivo,
        ),
    )
