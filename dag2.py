"""
DAG: rnds_dag_02_parsing_bronze  —  v2.1
Responsabilidade: ler os arquivos JSON já baixados (manifest.parse_status=PENDING),
                  extrair campos FHIR conforme o resource_type e inserir nas
                  tabelas Bronze do PostgreSQL com upsert idempotente.
             paciente_id, cns_token,
NOVO em v2.1 — Pseudonimização controlável por ambiente:
  A pseudonimização do CNS (paciente e profissional) é controlada pela
  variável de ambiente RNDS_PSEUDONYMIZE:

    RNDS_PSEUDONYMIZE=1  → ativa SHA-256 com sal (homologação / testes)
    RNDS_PSEUDONYMIZE=0  → CNS gravado como recebido da RNDS (produção)

  O sal é lido de RNDS_PSEUDO_SALT (obrigatório quando RNDS_PSEUDONYMIZE=1).
  Use um sal longo e aleatório: openssl rand -hex 32

  ATENÇÃO: se ativar a pseudonimização e depois desativar sem re-processar,
  os tokens gerados anteriormente ficam incompatíveis com os novos CNS brutos.
  Em ambiente de homologação isso é esperado. Em produção, jamais misturar.

Estratégia:
  - Um parser por resource_type, chamado dinamicamente
  - Suporte a arquivos .json e .json.gz
  - Suporte a NDJSON (uma linha = um recurso) e Bundle FHIR (entries)
  - Upsert por fhir_id (INSERT ... ON CONFLICT DO NOTHING) — idempotente
  - Recursos compartilhados (Patient, Organization, Practitioner) inseridos
    apenas uma vez, referenciados por FK nas tabelas de eventos
  - Atualização de parse_status no manifest após cada arquivo processado
  - Log de tentativas em rnds_processing_log
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import os
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
import psycopg2

log = logging.getLogger(__name__)

# ─── Configurações ─────────────────────────────────────────────────────────────
PG_HOST      = os.getenv("RNDS_PG_HOST", "host.docker.internal")
PG_PORT      = int(os.getenv("RNDS_PG_PORT", "5432"))
PG_DATABASE  = os.getenv("RNDS_PG_DATABASE", "bronze")
PG_USER      = os.getenv("RNDS_PG_USER", "postgres")
PG_PASSWORD  = os.getenv("RNDS_PG_PASSWORD", "")
BATCH_SIZE   = int(os.getenv("RNDS_PARSE_BATCH", "100"))    # arquivos por ciclo
MAX_RETRIES  = int(os.getenv("RNDS_MAX_RETRIES", "3"))

# ─── Pseudonimização controlável por ambiente ────────────────────────────────
# Configure no Airflow UI:  Admin → Variables
#
#   RNDS_PSEUDONYMIZE = 1       → ativa SHA-256 com sal (homologação / testes)
#   RNDS_PSEUDONYMIZE = 0       → desativa (padrão produção — CNS bruto)
#   RNDS_PSEUDO_SALT  = <hash>  → obrigatório quando PSEUDONYMIZE=1
#                                  gerar com: openssl rand -hex 32
#
# ATENÇÃO: nunca misturar tokens pseudonimizados com CNS brutos na mesma tabela.
# Se mudar o modo, reprocessar todos os arquivos do manifest (parse_status='PENDING').
_PSEUDONYMIZE: bool = os.getenv("RNDS_PSEUDONYMIZE", "0") == "1"
_PSEUDO_SALT: str   = os.getenv("RNDS_PSEUDO_SALT", "")
_EMAIL_ON_FAILURE: bool = os.getenv("RNDS_EMAIL_ON_FAILURE", "0") == "1"

if _PSEUDONYMIZE and not _PSEUDO_SALT:
    raise RuntimeError(
        "RNDS_PSEUDONYMIZE=1 requer RNDS_PSEUDO_SALT definido. "
        "Gere um sal com: openssl rand -hex 32 "
        "e configure em Admin → Variables → RNDS_PSEUDO_SALT"
    )

if _PSEUDONYMIZE:
    log.info(
        "⚠️  Pseudonimização ATIVA (RNDS_PSEUDONYMIZE=1). "
        "CNS será gravado como SHA-256(CNS+sal). Ambiente: %s",
        os.getenv("AIRFLOW_ENV", "não definido"),
    )
else:
    log.info(
        "Pseudonimização INATIVA (RNDS_PSEUDONYMIZE=0). "
        "CNS gravado como recebido da RNDS — modo produção."
    )


def _pseudonymize(valor: str | None) -> str | None:
    """
    Pseudonimiza um identificador (CNS, CPF) por SHA-256 com sal.

    Comportamento controlado por RNDS_PSEUDONYMIZE:
      - RNDS_PSEUDONYMIZE=0 (produção):    retorna o valor original sem alteração
      - RNDS_PSEUDONYMIZE=1 (homologação): retorna SHA-256(valor + sal) como hex

    Propriedades:
      - Determinístico: mesmo valor + mesmo sal → mesmo token (JOIN funciona)
      - Irreversível sem o sal (conformidade LGPD art. 13 §4º)
      - Idempotente: chamadas repetidas com o mesmo valor retornam o mesmo hash

    Exemplo:
        _pseudonymize("123456789012345")
        # produção:    "123456789012345"
        # homologação: "a3f8c2d1e4b7..." (64 chars hex)
    """
    if not valor:
        return valor
    if not _PSEUDONYMIZE:
        return valor  # produção — retorna o identificador bruto
    entrada = f"{valor}{_PSEUDO_SALT}".encode("utf-8")
    return hashlib.sha256(entrada).hexdigest()


# ─── Utilitários de extração JSON ─────────────────────────────────────────────

def _open_json(path: str):
    """Abre um arquivo .json ou .json.gz e retorna o conteúdo como objeto Python."""
    p = Path(path)
    if p.suffix == ".gz":
        with gzip.open(p, "rt", encoding="utf-8") as f:
            return json.load(f)
    else:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)

def _strip_bundle_for_dump(obj: dict) -> dict:
    """Return a shallow copy of obj with internal _bundle_resources removed for safe json.dumps."""
    if not isinstance(obj, dict):
        return obj
    try:
        copy = dict(obj)
        copy.pop("_bundle_resources", None)
        return copy
    except Exception:
        return obj


def _safe(obj, *keys, default=None):
    """Navega em dict/list aninhado com segurança."""
    cur = obj
    for k in keys:
        if cur is None:
            return default
        if isinstance(cur, dict):
            cur = cur.get(k)
        elif isinstance(cur, list) and isinstance(k, int):
            cur = cur[k] if k < len(cur) else None
        else:
            return default
    return cur if cur is not None else default


def _coding(obj, path_list, idx=0) -> tuple[str | None, str | None, str | None]:
    """Extrai (system, code, display) de um CodeableConcept.coding[idx]."""
    coding_list = _safe(obj, *path_list) or []
    if isinstance(coding_list, list) and len(coding_list) > idx:
        c = coding_list[idx]
        return c.get("system"), c.get("code"), c.get("display")
    return None, None, None


def _unwrap_bundle(data: dict) -> list[dict]:
    """
    Se o JSON for um Bundle FHIR, retorna a lista de resources das entries.
    Se for um recurso diretamente, retorna uma lista com ele.
    Se for NDJSON (lista), retorna a lista.
    """
    if isinstance(data, list):
        return data
    if data.get("resourceType") == "Bundle":
        return [
            e["resource"]
            for e in data.get("entry", [])
            if "resource" in e
        ]
    return [data]


@contextmanager
def _pg_connection():
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DATABASE,
        user=PG_USER,
        password=PG_PASSWORD,
    )
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _pg_fetchall(query: str, parameters: tuple | None = None):
    with _pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, parameters)
            return cur.fetchall()


def _pg_fetchone(query: str, parameters: tuple | None = None):
    with _pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, parameters)
            return cur.fetchone()


def _pg_execute(query: str, parameters: tuple | None = None):
    with _pg_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, parameters)


# ─── Parsers por resource_type ─────────────────────────────────────────────────

def _upsert_paciente(pg, res: dict, manifest_id: int) -> int | None:
    """
    Insere ou atualiza um BRIndividuo/Patient.
    Retorna o ID interno da linha em br_paciente.
    """
    fhir_id = res.get("id")
    if not fhir_id:
        return None

    # CNS: extrai o valor bruto e aplica pseudonimização se ativada
    cns_bruto = None
    for ident in res.get("identifier", []):
        sys = ident.get("system", "")
        if "cns" in sys.lower() or "cartao-nacional-saude" in sys.lower():
            cns_bruto = ident.get("value")
            break
    if not cns_bruto:
        for ident in res.get("identifier", []):
            valor = ident.get("value")
            if valor:
                cns_bruto = valor
                break
    if not cns_bruto:
        cns_bruto = f"NO_CNS_{fhir_id}"  # fallback para recursos sem CNS
    cns_token = _pseudonymize(cns_bruto)  # hash se PSEUDONYMIZE=1, bruto se =0

    # Endereço — apenas município (reduz re-identificação)
    address = _safe(res, "address", 0) or {}
    extensions = address.get("extension", [])
    cd_municipio = None
    for ext in extensions:
        if "municipio" in ext.get("url", "").lower():
            cd_municipio = _safe(ext, "valueCodeableConcept", "coding", 0, "code") \
                        or _safe(ext, "valueCoding", "code")
            break
    nm_municipio = address.get("city")
    uf = address.get("state")

    # Óbito
    obito = res.get("deceasedBoolean", False)
    data_obito = res.get("deceasedDateTime")

    # Raça/cor
    raca_ext = next(
        (e for e in res.get("extension", []) if "racaEtnia" in e.get("url", "")),
        None
    )
    raca_code = _safe(raca_ext, "valueCodeableConcept", "coding", 0, "code")
    raca_display = _safe(raca_ext, "valueCodeableConcept", "coding", 0, "display")

    # sexo_biologico: tornar robusto caso o campo esteja ausente
    gender = res.get("gender")
    sexo_biologico = gender[0].upper() if isinstance(gender, str) and gender else None

    row = _pg_fetchone(
        "SELECT id FROM bronze.br_paciente WHERE fhir_id = %s",
        parameters=(fhir_id,),
    )

    if row:
        _pg_execute(
            """
            UPDATE bronze.br_paciente SET
                obito = %s, data_obito = %s,
                cd_municipio_residencia = COALESCE(%s, cd_municipio_residencia),
                nm_municipio_residencia = COALESCE(%s, nm_municipio_residencia),
                uf_residencia = COALESCE(%s, uf_residencia),
                raw_json = %s::jsonb, updated_at = now()
            WHERE fhir_id = %s
            """,
            parameters=(
                obito, data_obito, cd_municipio, nm_municipio, uf,
                json.dumps(_strip_bundle_for_dump(res)), fhir_id,
            ),
        )
        return row[0]
    else:
        _pg_execute(
            """
            INSERT INTO bronze.br_paciente
                (fhir_id, cns, data_nascimento, sexo_biologico,
                 raca_cor, raca_cor_display, cd_municipio_residencia,
                 nm_municipio_residencia, uf_residencia,
                 obito, data_obito, raw_json, source_manifest_id)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
            ON CONFLICT (fhir_id) DO NOTHING
            """,
            parameters=(
                fhir_id, cns_token,
                res.get("birthDate"), sexo_biologico,
                raca_code, raca_display,
                cd_municipio, nm_municipio, uf,
                obito, data_obito,
                json.dumps(_strip_bundle_for_dump(res)), manifest_id,
            ),
        )
        row2 = _pg_fetchone(
            "SELECT id FROM bronze.br_paciente WHERE fhir_id = %s",
            parameters=(fhir_id,),
        )
        return row2[0] if row2 else None


def _upsert_estabelecimento(pg, res: dict, manifest_id: int) -> int | None:
    fhir_id = res.get("id")
    if not fhir_id:
        return None

    cd_cnes = None
    for ident in res.get("identifier", []):
        if "cnes" in ident.get("system", "").lower():
            cd_cnes = ident.get("value")
            break
    if not cd_cnes:
        return None

    cnpj = None
    for ident in res.get("identifier", []):
        if "cnpj" in ident.get("system", "").lower():
            cnpj = ident.get("value")

    address = _safe(res, "address", 0) or {}
    nm_municipio = address.get("city")
    uf = address.get("state")
    logradouro = address.get("line", [None])[0]
    cep = address.get("postalCode", "").replace("-", "")[:8]

    tp_sys, tp_code, tp_display = _coding(res, ["type", 0, "coding"])

    _pg_execute(
        """
        INSERT INTO bronze.br_estabelecimento
            (fhir_id, cd_cnes, cnpj, nm_estabelecimento,
             tp_estabelecimento, tp_estabelecimento_display,
             nm_municipio, uf, logradouro, cep,
             raw_json, source_manifest_id)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
        ON CONFLICT (fhir_id) DO UPDATE SET
            nm_estabelecimento = EXCLUDED.nm_estabelecimento,
            nm_municipio = COALESCE(EXCLUDED.nm_municipio, bronze.br_estabelecimento.nm_municipio),
            updated_at = now()
        """,
        parameters=(
            fhir_id, cd_cnes, cnpj, res.get("name"),
            tp_code, tp_display,
            nm_municipio, uf, logradouro, cep if cep else None,
            json.dumps(_strip_bundle_for_dump(res)), manifest_id,
        ),
    )
    row = _pg_fetchone(
        "SELECT id FROM bronze.br_estabelecimento WHERE fhir_id = %s",
        parameters=(fhir_id,),
    )
    return row[0] if row else None


def _upsert_profissional(pg, res: dict, manifest_id: int) -> int | None:
    fhir_id = res.get("id")
    if not fhir_id:
        return None

    cns_bruto_prof = None
    tp_conselho = nr_registro = uf_reg = None
    for ident in res.get("identifier", []):
        sys = ident.get("system", "")
        if "cns" in sys.lower():
            cns_bruto_prof = ident.get("value")
        for conselho in ["crm", "cro", "coren", "crf", "crfa"]:
            if conselho in sys.lower():
                tp_conselho = conselho.upper()
                nr_registro = ident.get("value")
                # UF pode vir na extension ou no próprio identifier
                uf_reg = _safe(ident, "extension", 0, "valueCode")

    if not cns_bruto_prof:
        cns_bruto_prof = f"NO_CNS_{fhir_id}"
    cns_token = _pseudonymize(cns_bruto_prof)  # hash se PSEUDONYMIZE=1, bruto se =0

    qual = _safe(res, "qualification", 0) or {}
    cd_cbo = _safe(qual, "code", "coding", 0, "code")
    ds_cbo = _safe(qual, "code", "coding", 0, "display")

    _pg_execute(
        """
        INSERT INTO bronze.br_profissional
            (fhir_id, cns, tp_conselho, nr_registro,
             uf_registro, cd_cbo, ds_cbo, raw_json, source_manifest_id)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        parameters=(
            fhir_id, cns_token, tp_conselho, nr_registro,
            uf_reg, cd_cbo, ds_cbo,
            json.dumps(_strip_bundle_for_dump(res)), manifest_id,
        ),
    )
    row = _pg_fetchone(
        "SELECT id FROM bronze.br_profissional WHERE fhir_id = %s",
        parameters=(fhir_id,),
    )
    return row[0] if row else None


def _parse_medication_dispense(pg, res: dict, manifest_id: int,
                                competencia: str) -> None:
    """REDFM — MedicationDispense → redfm_item_medicamento."""
    fhir_id = res.get("id")
    if not fhir_id:
        return

    # Paciente
    subj_ref = _safe(res, "subject", "reference") or ""
    paciente_id = None
    cns_token = None
    if subj_ref:
        p_row = _pg_fetchone(
                "SELECT id, cns FROM bronze.br_paciente WHERE fhir_id = %s",
                parameters=(subj_ref.split("/")[-1],),
            )
        if p_row:
            paciente_id, cns_token = p_row

    # Dispenser
    perf_ref = _safe(res, "performer", 0, "actor", "reference") or ""
    estab_id = cd_cnes = None
    if perf_ref:
        e_row = _pg_fetchone(
            "SELECT id, cd_cnes FROM bronze.br_estabelecimento WHERE fhir_id = %s",
            parameters=(perf_ref.split("/")[-1],),
        )
        if e_row:
            estab_id, cd_cnes = e_row

    # Mediamento
    med_sys, med_code, med_display = _coding(res, ["medicationCodeableConcept", "coding"])

    # Quantidade
    qty = res.get("quantity") or {}
    qtd_val  = qty.get("value")
    qtd_unit = qty.get("unit") or qty.get("code")

    # Lote
    lote = _safe(res, "detectedIssue", 0, "detail") or None
    validade = None
    for ext in res.get("extension", []):
        if "validade" in ext.get("url", "").lower():
            validade = ext.get("valueDate") or ext.get("valueDateTime")

    # Prescrição de origem
    based_on = _safe(res, "authorizingPrescription", 0, "reference")

    # Composição pai — tenta encontrar o redfm_dispensacao correspondente
    comp_ref = _safe(res, "context", "reference") or ""
    comp_id_val = None
    if comp_ref:
        c = _pg_fetchone(
            "SELECT id FROM bronze.redfm_dispensacao WHERE fhir_id = %s",
            parameters=(comp_ref.split("/")[-1],),
        )
        if c:
            comp_id_val = c[0]

    if comp_id_val is None:
        # Cria uma Composition sintética para abrigar o item órfão
        _pg_execute(
            """
            INSERT INTO bronze.redfm_dispensacao
                (fhir_id, manifest_id, status, cns_paciente,
                 paciente_id, estabelecimento_id, cd_cnes_dispensador, competencia)
            VALUES (%s, %s, 'final', %s, %s, %s, %s, %s)
            ON CONFLICT (fhir_id) DO NOTHING
            """,
            parameters=(
                f"synthetic_{fhir_id}", manifest_id,
                cns_token, paciente_id, estab_id, cd_cnes, competencia,
            ),
        )
        c2 = _pg_fetchone(
            "SELECT id FROM bronze.redfm_dispensacao WHERE fhir_id = %s",
            parameters=(f"synthetic_{fhir_id}",),
        )
        comp_id_val = c2[0] if c2 else None

    _pg_execute(
        """
        INSERT INTO bronze.redfm_item_medicamento
            (fhir_id, dispensacao_id, medication_system, medication_code,
             medication_display, quantidade_dispensada, unidade_dispensada,
             status, data_dispensacao, based_on_ref, raw_json)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        parameters=(
            fhir_id, comp_id_val, med_sys, med_code, med_display,
            qtd_val, qtd_unit,
            res.get("status"),
            res.get("whenHandedOver"),
            based_on,
            json.dumps(_strip_bundle_for_dump(res)),
        ),
    )


def _parse_medication_request(pg, res: dict, manifest_id: int,
                               competencia: str) -> None:
    """REPM — MedicationRequest → repm_prescricao."""
    fhir_id = res.get("id")
    if not fhir_id:
        return

    # Paciente
    subj_ref = _safe(res, "subject", "reference") or ""
    paciente_id = cns_token = None
    if subj_ref:
        p = _pg_fetchone(
            "SELECT id, cns FROM bronze.br_paciente WHERE fhir_id = %s",
            parameters=(subj_ref.split("/")[-1],),
        )
        if p:
            paciente_id, cns_token = p

    # Prescritor
    req_ref = _safe(res, "requester", "reference") or ""
    prof_id = None
    if req_ref:
        pr = _pg_fetchone(
            "SELECT id FROM bronze.br_profissional WHERE fhir_id = %s",
            parameters=(req_ref.split("/")[-1],),
        )
        if pr:
            prof_id = pr[0]

    # Estabelecimento (dispenser ou performer)
    enc_ref = _safe(res, "encounter", "reference") or ""
    estab_id = cd_cnes = None
    # Tenta extrair CNES da extension do requester
    for ext in _safe(res, "requester", "extension") or []:
        if "cnes" in ext.get("url", "").lower():
            cd_cnes = ext.get("valueString") or ext.get("valueCode")
    if cd_cnes:
        e = _pg_fetchone(
            "SELECT id FROM bronze.br_estabelecimento WHERE cd_cnes = %s",
            parameters=(cd_cnes,),
        )
        if e:
            estab_id = e[0]

    # Medicamento
    med_sys, med_code, med_display = _coding(res, ["medicationCodeableConcept", "coding"])

    # CID
    cid_sys, cid_code, cid_display = _coding(res, ["reasonCode", 0, "coding"])

    # Quantidade prescrita
    disp = res.get("dispenseRequest") or {}
    qty = disp.get("quantity") or {}
    qtd_val  = qty.get("value")
    qtd_unit = qty.get("unit")

    # Dosagem
    dosage = _safe(res, "dosageInstruction", 0) or {}
    dose_qty = _safe(dosage, "doseAndRate", 0, "doseQuantity") or {}
    dose_val  = dose_qty.get("value")
    dose_unit = dose_qty.get("unit")
    via = _safe(dosage, "route", "coding", 0, "display")

    _pg_execute(
        """
        INSERT INTO bronze.repm_prescricao
            (fhir_id, manifest_id, status, intent,
             medication_system, medication_code, medication_display,
             paciente_id, cns_paciente, profissional_id,
             estabelecimento_id, cd_cnes,
             encounter_ref, cid_system, cid_code, cid_display,
             dose_quantidade, dose_unidade, via_administracao,
             qtd_prescrita, unidade_prescrita,
             data_prescricao, raw_json, competencia)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
                %s,%s,%s,%s,%s,%s,%s::jsonb,%s)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        parameters=(
            fhir_id, manifest_id,
            res.get("status"), res.get("intent"),
            med_sys, med_code, med_display,
            paciente_id, cns_token, prof_id,
            estab_id, cd_cnes,
            enc_ref, cid_sys, cid_code, cid_display,
            dose_val, dose_unit, via,
            qtd_val, qtd_unit,
            res.get("authoredOn"),
            json.dumps(_strip_bundle_for_dump(res)), competencia,
        ),
    )


def _parse_immunization(pg, res: dict, manifest_id: int,
                         competencia: str) -> None:
    """RIA — Immunization → ria_imunizacao."""
    fhir_id = res.get("id")
    if not fhir_id:
        return

    # Paciente
    p_ref = _safe(res, "patient", "reference") or ""
    patient_ident = _safe(res, "patient", "identifier", "value")
    paciente_id = cns_token = None
    lookup_ids = []
    if p_ref:
        lookup_ids.append(p_ref.split("/")[-1])
    if patient_ident:
        lookup_ids.append(f"PATIENT_IDENTIFIER:{patient_ident}")

    for lookup_id in lookup_ids:
        p = _pg_fetchone(
            "SELECT id, cns FROM bronze.br_paciente WHERE fhir_id = %s",
            parameters=(lookup_id,),
        )
        if p:
            paciente_id, cns_token = p
            break

    if not paciente_id:
        minimal_id = lookup_ids[0] if lookup_ids else f"PATIENT_IDENTIFIER:{fhir_id}"
        minimal = {
            "id": minimal_id,
            "identifier": [{
                "system": "http://www.saude.gov.br/fhir/r4/StructureDefinition/BRIndividuo-1.0",
                "value": patient_ident or minimal_id,
            }],
        }
        try:
            paciente_id = _upsert_paciente(pg, minimal, manifest_id)
        except Exception as exc:
            log.warning("Erro ao criar paciente minimo para %s: %s", minimal_id, exc)
        if not paciente_id:
            p = _pg_fetchone(
                "SELECT id, cns FROM bronze.br_paciente WHERE fhir_id = %s",
                parameters=(minimal_id,),
            )
            if p:
                paciente_id, cns_token = p

    # Estabelecimento / profissional
    loc_ref = _safe(res, "location", "reference") or ""
    estab_id = cd_cnes = None
    if loc_ref:
        e = _pg_fetchone(
            "SELECT id, cd_cnes FROM bronze.br_estabelecimento WHERE fhir_id = %s",
            parameters=(loc_ref.split("/")[-1],),
        )
        if e:
            estab_id, cd_cnes = e

    perf_ref = _safe(res, "performer", 0, "actor", "reference") or ""
    prof_id = None
    if perf_ref:
        pr = _pg_fetchone(
            "SELECT id FROM bronze.br_profissional WHERE fhir_id = %s",
            parameters=(perf_ref.split("/")[-1],),
        )
        if pr:
            prof_id = pr[0]

    # Site / Route (presentes no payload RIA-R)
    site_sys, site_code, site_display = _coding(res, ["site", "coding"])
    route_sys, route_code, route_display = _coding(res, ["route", "coding"])

    # Vacina
    vac_sys, vac_code, vac_display = _coding(res, ["vaccineCode", "coding"])

    # Dose
    dose_ext = next(
        (e for e in res.get("extension", []) if "dose" in e.get("url", "").lower()),
        None
    )
    nr_dose = _safe(dose_ext, "valueString") or _safe(dose_ext, "valueCoding", "code")
    for prot in res.get("protocolApplied", []):
        if not nr_dose:
            nr_dose = prot.get("doseNumberString") or prot.get("doseNumberPositiveInt")

    dose_display = nr_dose

    grupo_atendimento = None
    estrategia_vacinacao = None
    for ext in res.get("extension", []):
        url = ext.get("url", "").lower()
        if "grupodeatendimento" in url or "grupoatendimento" in url:
            grupo_atendimento = _safe(ext, "valueCodeableConcept", "coding", 0, "code")
        if "estrategiavacinacao" in url:
            estrategia_vacinacao = _safe(ext, "valueCodeableConcept", "coding", 0, "code")

    profile_url = _safe(res, "meta", "profile", 0) or ""
    fabricante = _safe(res, "manufacturer", "identifier", "value") or _safe(res, "manufacturer", "display")

    composition_id = _safe(res, "_parent_composition_id")
    bundle_id = _safe(res, "_parent_bundle_id")
    fhir_profile = _safe(res, "_parent_fhir_profile") or profile_url

    # Tipo RIA (Rotina ou Campanha)
    tipo_ria = "RIA-C" if "campanha" in profile_url.lower() or "campaign" in profile_url.lower() else "RIA-R"
    sistema_origem = profile_url or "Immunization"

    # Ensure column exists to avoid errors when DB schema is not yet migrated
    _pg_execute(
        """
        ALTER TABLE IF EXISTS bronze.ria_imunizacao
        ADD COLUMN IF NOT EXISTS cns_paciente text,
        ADD COLUMN IF NOT EXISTS site_system text,
        ADD COLUMN IF NOT EXISTS site_code text,
        ADD COLUMN IF NOT EXISTS site_display text,
        ADD COLUMN IF NOT EXISTS route_system text,
        ADD COLUMN IF NOT EXISTS route_code text,
        ADD COLUMN IF NOT EXISTS route_display text
        """,
    )

    placeholders = ",".join(["%s"] * 33) + ",%s::jsonb,%s"
    _pg_execute(
        f"""
        INSERT INTO bronze.ria_imunizacao
            (fhir_id, manifest_id, tipo_ria, status,
             vacina_system, vacina_code, vacina_display, nr_dose,
             dose_display, grupo_atendimento, estrategia_vacinacao,
             paciente_id, cns_paciente,
             estabelecimento_id, cd_cnes,
             profissional_id,
             data_aplicacao, data_vencimento_vacina, nr_lote, fabricante,
             sistema_origem, nr_campanha, nm_campanha, motivo_nao_aplicacao,
             composition_id, bundle_id, fhir_profile,
             site_system, site_code, site_display,
             route_system, route_code, route_display,
             raw_json, data_arquivo)
        VALUES ({placeholders})
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        parameters=(
            fhir_id, manifest_id, tipo_ria, res.get("status"),
            vac_sys, vac_code, vac_display, nr_dose,
            dose_display, grupo_atendimento, estrategia_vacinacao,
            paciente_id, cns_token,
            estab_id, cd_cnes,
            prof_id,
            res.get("occurrenceDateTime"),
            None,  # data_vencimento_vacina
            res.get("lotNumber"),
            fabricante,
            sistema_origem, None, None, None,
            composition_id, bundle_id, fhir_profile,
            site_sys, site_code, site_display,
            route_sys, route_code, route_display,
            json.dumps(_strip_bundle_for_dump(res)), competencia,
        ),
    )


def _parse_composition(pg, res: dict, manifest_id: int,
                        competencia: str) -> None:
    """
    Composition pode ser RAC, REDFM ou RIRA dependendo do profile.
    Roteia para o parser correto.
    """
    profile_url = _safe(res, "meta", "profile", 0) or ""
    fhir_id = res.get("id")
    if not fhir_id:
        return

    # Paciente (subject)
    subj_ref = _safe(res, "subject", "reference") or ""
    paciente_id = cns_token = None
    if subj_ref:
        p = _pg_fetchone(
            "SELECT id, cns FROM bronze.br_paciente WHERE fhir_id = %s",
            parameters=(subj_ref.split("/")[-1],),
        )
        if p:
            paciente_id, cns_token = p

    # Estabelecimento (author)
    auth_ref = _safe(res, "author", 0, "reference") or ""
    estab_id = cd_cnes = None
    if auth_ref:
        e = _pg_fetchone(
            "SELECT id, cd_cnes FROM bronze.br_estabelecimento WHERE fhir_id = %s",
            parameters=(auth_ref.split("/")[-1],),
        )
        if e:
            estab_id, cd_cnes = e

    status = res.get("status", "final")
    data_doc = res.get("date")

    # ── RAC ────────────────────────────────────────────────────────────────
    if "RegistroAtendimentoClinico" in profile_url or "RAC" in profile_url:
        _pg_execute(
            """
            INSERT INTO bronze.rac_atendimento
                (fhir_id, manifest_id, status, data_documento,
                 paciente_id, cns_paciente, estabelecimento_id, cd_cnes,
                 fhir_profile, raw_json, competencia)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
            ON CONFLICT (fhir_id) DO NOTHING
            """,
            parameters=(
                fhir_id, manifest_id, status, data_doc,
                paciente_id, cns_token, estab_id, cd_cnes,
                profile_url, json.dumps(_strip_bundle_for_dump(res)), competencia,
            ),
        )
        # Seção de diagnósticos
        atend_id = (_pg_fetchone(
            "SELECT id FROM bronze.rac_atendimento WHERE fhir_id = %s",
            parameters=(fhir_id,)) or [None])[0]
        for section in res.get("section", []):
            for entry in section.get("entry", []):
                diag_ref = entry.get("reference", "")
                # Diagnósticos são carregados quando o Condition chegar
                # (o parser de Condition consultará o rac_atendimento)

    # ── REDFM ──────────────────────────────────────────────────────────────
    elif "RegistroEletronicoDispensacao" in profile_url or "REDFM" in profile_url:
        tipo_sys, tipo_code, tipo_display = _coding(res, ["type", "coding"])
        _pg_execute(
            """
            INSERT INTO bronze.redfm_dispensacao
                (fhir_id, manifest_id, status, tipo_documento_code,
                 tipo_documento_display, data_documento,
                 paciente_id, cns_paciente, estabelecimento_id, cd_cnes_dispensador,
                 fhir_profile, raw_json, competencia)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
            ON CONFLICT (fhir_id) DO NOTHING
            """,
            parameters=(
                fhir_id, manifest_id, status, tipo_code, tipo_display, data_doc,
                paciente_id, cns_token, estab_id, cd_cnes,
                profile_url, json.dumps(_strip_bundle_for_dump(res)), competencia,
            ),
        )

    # ── RIRA ───────────────────────────────────────────────────────────────
    elif "RegulacaoAssistencial" in profile_url or "RIRA" in profile_url:
        _pg_execute(
            """
            INSERT INTO bronze.rira_internacao
                (fhir_id, manifest_id, status, data_solicitacao,
                 paciente_id, cns_paciente, estabelecimento_id, cd_cnes_internador,
                 fhir_profile, raw_json, competencia)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
            ON CONFLICT (fhir_id) DO NOTHING
            """,
            parameters=(
                fhir_id, manifest_id, status, data_doc,
                paciente_id, cns_token, estab_id, cd_cnes,
                profile_url, json.dumps(_strip_bundle_for_dump(res)), competencia,
            ),
        )

    else:
        # Composition desconhecida — tentar despachar recursos embutidos em
        # section.entry.resource (se presentes) para parsers conhecidos.
        dispatched = 0
        for section in res.get("section", []):
            for entry in section.get("entry", []):
                # Entrada pode conter o recurso embutido em 'resource'
                inner = entry.get("resource") or entry.get("item")
                if inner and isinstance(inner, dict):
                    rt = inner.get("resourceType")
                    parser = PARSERS.get(rt)
                    if parser:
                        try:
                            inner["_parent_composition_id"] = fhir_id
                            inner["_parent_bundle_id"] = _safe(res, "id")
                            inner["_parent_fhir_profile"] = profile_url
                            parser(pg, inner, manifest_id, competencia)
                            dispatched += 1
                        except Exception as exc:
                            log.warning(
                                "Erro ao despachar recurso interno %s (id=%s) da Composition %s: %s",
                                rt, inner.get("id"), fhir_id, exc,
                            )
                    continue

                # Se houver uma referência, tentar resolver no Bundle (se presente)
                ref = entry.get("reference") or entry.get("itemReference")
                if ref and isinstance(ref, str) and "_bundle_resources" in res:
                    ref_id = ref.split("/")[-1]
                    for candidate in res.get("_bundle_resources", []):
                        if candidate.get("id") == ref_id:
                            rt = candidate.get("resourceType")
                            parser = PARSERS.get(rt)
                            if parser:
                                try:
                                    candidate["_parent_composition_id"] = fhir_id
                                    candidate["_parent_bundle_id"] = _safe(res, "id")
                                    candidate["_parent_fhir_profile"] = profile_url
                                    parser(pg, candidate, manifest_id, competencia)
                                    dispatched += 1
                                except Exception as exc:
                                    log.warning(
                                        "Erro ao despachar recurso referenciado %s (id=%s) da Composition %s: %s",
                                        rt, ref_id, fhir_id, exc,
                                    )
                            break

        if dispatched:
            log.info(
                "Composition com profile desconhecido: despachados %d recursos internos (id=%s)",
                dispatched, fhir_id,
            )
        else:
            # Mantém o warning original caso nada tenha sido despachado
            log.warning("Composition com profile desconhecido: %s (id=%s)", profile_url, fhir_id)


def _parse_diagnostic_report(pg, res: dict, manifest_id: int,
                               competencia: str) -> None:
    """REL — DiagnosticReport → rel_exame."""
    fhir_id = res.get("id")
    if not fhir_id:
        return

    subj_ref = _safe(res, "subject", "reference") or ""
    paciente_id = cns_token = None
    if subj_ref:
        p = _pg_fetchone(
            "SELECT id, cns FROM bronze.br_paciente WHERE fhir_id = %s",
            parameters=(subj_ref.split("/")[-1],),
        )
        if p:
            paciente_id, cns_token = p

    perf_ref = _safe(res, "performer", 0, "reference") or ""
    estab_id = cd_cnes = None
    if perf_ref:
        e = _pg_fetchone(
            "SELECT id, cd_cnes FROM bronze.br_estabelecimento WHERE fhir_id = %s",
            parameters=(perf_ref.split("/")[-1],),
        )
        if e:
            estab_id, cd_cnes = e

    ex_sys, ex_code, ex_display = _coding(res, ["code", "coding"])

    _pg_execute(
        """
        INSERT INTO bronze.rel_exame
            (fhir_id, manifest_id, status,
             exame_system, exame_code, exame_display,
             paciente_id, cns_paciente, estabelecimento_id, cd_cnes,
             data_coleta, data_resultado, conclusao,
             raw_json, competencia)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        parameters=(
            fhir_id, manifest_id, res.get("status"),
            ex_sys, ex_code, ex_display,
            paciente_id, cns_token, estab_id, cd_cnes,
            res.get("effectiveDateTime"),
            res.get("issued"),
            res.get("conclusion"),
            json.dumps(_strip_bundle_for_dump(res)), competencia,
        ),
    )

    # Resultados individuais (Observation referenciadas)
    exame_id_row = _pg_fetchone(
        "SELECT id FROM bronze.rel_exame WHERE fhir_id = %s",
        parameters=(fhir_id,),
    )
    if not exame_id_row:
        return
    exame_id = exame_id_row[0]

    for obs_entry in res.get("result", []):
        # Os recursos Observation chegarão como resources separados
        # quando o Bundle for desempacotado; aqui apenas anotamos a referência
        pass


# ─── Dispatcher principal ─────────────────────────────────────────────────────

PARSERS = {
    "MedicationDispense": _parse_medication_dispense,
    "MedicationRequest":  _parse_medication_request,
    "Immunization":       _parse_immunization,
    "Composition":        _parse_composition,
    "DiagnosticReport":   _parse_diagnostic_report,
    "Patient":            lambda pg, res, mid, comp: _upsert_paciente(pg, res, mid),
    "Organization":       lambda pg, res, mid, comp: _upsert_estabelecimento(pg, res, mid),
    "Practitioner":       lambda pg, res, mid, comp: _upsert_profissional(pg, res, mid),
}

# Recursos que devem ser processados ANTES dos demais (dependências)
PRIORITY_ORDER = ["Patient", "Organization", "Practitioner"]


def _processar_arquivo(pg, row: tuple, run_id: str) -> tuple[int, int, int]:
    """
    Abre um arquivo JSON, desempacota Bundle ou NDJSON,
    e chama o parser correto para cada resource.
    Retorna (manifest_id, rows_inserted, rows_skipped).
    """
    manifest_id, local_path, resource_type, competencia = row
    inserted = skipped = 0

    try:
        data = _open_json(local_path)
        resources = _unwrap_bundle(data) if isinstance(data, dict) else [data]

        # Ordena para que Patient/Organization/Practitioner venham primeiro
        def _priority(res):
            rt = res.get("resourceType", "")
            try:
                return PRIORITY_ORDER.index(rt)
            except ValueError:
                return len(PRIORITY_ORDER)

        resources.sort(key=_priority)

        for res in resources:
            # Anexa a lista completa para permitir que parsers (ex: Composition)
            # resolvam referências internas (reference -> outros resources no mesmo Bundle)
            try:
                 # attach shallow copies to avoid creating object identity cycles
                 res["_bundle_resources"] = [dict(r) for r in resources]
            except Exception:
                pass
            rt = res.get("resourceType", resource_type)
            parser = PARSERS.get(rt)
            if not parser:
                log.debug("ResourceType sem parser: %s", rt)
                skipped += 1
                continue
            try:
                parser(pg, res, manifest_id, competencia)
                inserted += 1
            except Exception as exc:
                log.warning("Erro ao parsear %s/%s: %s", rt, res.get("id"), exc)
                skipped += 1

        _pg_execute(
            """
            UPDATE bronze.rnds_s3_manifest SET
                parse_status     = 'DONE',
                parsed_at        = now(),
                rows_inserted    = %s,
                rows_skipped     = %s,
                parse_dag_run_id = %s
            WHERE id = %s
            """,
            parameters=(inserted, skipped, run_id, manifest_id),
        )

    except Exception as exc:
        err = str(exc)[:500]
        _pg_execute(
            """
            UPDATE bronze.rnds_s3_manifest SET
                parse_status   = 'ERROR',
                parse_attempts = parse_attempts + 1,
                parse_error    = %s
            WHERE id = %s
            """,
            parameters=(err, manifest_id),
        )
        _pg_execute(
            """
            INSERT INTO bronze.rnds_processing_log
                (manifest_id, operation, status, dag_run_id, message)
            VALUES (%s,'PARSE','ERROR',%s,%s)
            """,
            parameters=(manifest_id, run_id, err),
        )
        inserted = 0

    return manifest_id, inserted, skipped


# ─── DAG ───────────────────────────────────────────────────────────────────────

@dag(
    dag_id="rnds_dag_02_parsing_bronze",
    description=(
        "RNDS — Parseia arquivos JSON baixados e insere nas tabelas Bronze. "
        f"Pseudonimização: {'ATIVA (SHA-256+sal)' if _PSEUDONYMIZE else 'INATIVA (CNS bruto)'}."
    ),
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Araguaina"),
    schedule="30 3 * * *",         # 30 min após a DAG 01
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=15),
        "owner": "stic-ses-to",
        "email_on_failure": _EMAIL_ON_FAILURE,
        "email": ["dados-saude@saude.to.gov.br"] if _EMAIL_ON_FAILURE else [],
    },
    tags=["rnds", "fhir", "bronze", "parsing", "lgpd"],
    doc_md="""
## DAG 02 — Parsing FHIR → Bronze (v2.1)

### Pseudonimização de CNS

| Variável | Valor | Comportamento |
|---|---|---|
| `RNDS_PSEUDONYMIZE` | `0` (padrão) | CNS gravado como recebido da RNDS — **produção** |
| `RNDS_PSEUDONYMIZE` | `1` | CNS → SHA-256(CNS+sal) — **homologação / testes** |
| `RNDS_PSEUDO_SALT` | string longa | Sal obrigatório quando PSEUDONYMIZE=1 |

**Configurar no Airflow UI:**
Admin → Variables → `RNDS_PSEUDONYMIZE` = `1` e `RNDS_PSEUDO_SALT` = `<hash gerado>`

Ou via CLI: `airflow variables set RNDS_PSEUDONYMIZE 1`

Responsável por:
1. Buscar arquivos com `parse_status = PENDING` no manifest
2. Abrir cada arquivo JSON (suporte a .json e .json.gz, Bundle e NDJSON)
3. Chamar o parser correto por `resourceType`
4. Inserir nas tabelas Bronze com upsert idempotente (`ON CONFLICT DO NOTHING`)
5. Atualizar `parse_status` no manifest

**Recursos compartilhados** (Patient, Organization, Practitioner) são inseridos
primeiro por ordem de prioridade, garantindo FK válidas para os eventos.

**Idempotente**: re-execuções não duplicam registros.
    """,
)
def rnds_dag_02_parsing_bronze():

    @task(task_id="parsear_arquivos_pendentes")
    def parsear_arquivos_pendentes(**context) -> dict:
        run_id = context["run_id"]

        pendentes = _pg_fetchall(
            """
            SELECT id, local_path, resource_type, data_arquivo AS competencia
            FROM bronze.rnds_s3_manifest
            WHERE download_status = 'DONE'
              AND parse_status IN ('PENDING', 'ERROR')
              AND parse_attempts < %s
              AND local_path IS NOT NULL
            ORDER BY
                -- Recursos compartilhados primeiro (FK antes dos eventos)
                CASE resource_type
                    WHEN 'Patient'       THEN 1
                    WHEN 'Organization'  THEN 2
                    WHEN 'Practitioner'  THEN 3
                    ELSE 4
                END,
                id ASC
            LIMIT %s
            FOR UPDATE SKIP LOCKED
            """,
            parameters=(MAX_RETRIES, BATCH_SIZE),
        )

        if not pendentes:
            log.info("Nenhum arquivo pendente para parsing.")
            return {"total": 0, "inseridos": 0, "ignorados": 0, "erros": 0}

        log.info("Arquivos a parsear neste ciclo: %d", len(pendentes))

        # Marcar como RUNNING
        ids = [r[0] for r in pendentes]
        _pg_execute(
            f"""
            UPDATE bronze.rnds_s3_manifest
            SET parse_status   = 'RUNNING',
                parse_attempts = parse_attempts + 1,
                parse_dag_run_id = %s
            WHERE id = ANY(%s::bigint[])
            """,
            parameters=(run_id, ids),
        )

        total_ins = total_skip = total_err = 0

        for row in pendentes:
            _, ins, skip = _processar_arquivo(None, row, run_id)
            if ins > 0:
                total_ins += ins
            else:
                total_err += 1
            total_skip += skip

        result = {
            "total":     len(pendentes),
            "inseridos": total_ins,
            "ignorados": total_skip,
            "erros":     total_err,
        }
        log.info("Resultado do parsing: %s", result)
        return result

    @task(task_id="relatorio_bronze")
    def relatorio_bronze(**context) -> None:
        tabelas = [
            "br_paciente", "br_estabelecimento", "br_profissional",
            "redfm_dispensacao", "redfm_item_medicamento",
            "repm_prescricao", "ria_imunizacao",
            "rac_atendimento", "rac_diagnostico",
            "rira_internacao", "rel_exame", "rel_resultado",
        ]
        log.info("=== Bronze — Contagem de registros ===")
        for t in tabelas:
            try:
                row = _pg_fetchone(f"SELECT COUNT(*) FROM bronze.{t}")
                log.info("  %-35s : %d", t, row[0])
            except Exception as exc:
                log.warning("  %-35s : ERRO (%s)", t, exc)

        # Status do manifest
        stats = _pg_fetchall(
            """
            SELECT parse_status, resource_type, COUNT(*)
            FROM bronze.rnds_s3_manifest
            GROUP BY parse_status, resource_type
            ORDER BY parse_status, resource_type
            """
        )
        log.info("=== Manifest — Parse status ===")
        for r in stats:
            log.info("  %-12s | %-25s | %d", r[0], r[1] or "-", r[2])

    parsear = parsear_arquivos_pendentes()
    parsear >> relatorio_bronze()


rnds_dag_02_parsing_bronze()
