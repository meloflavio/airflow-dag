"""
04_dag_03_qualidade_reprocessamento.py
DAG: rnds_dag_03_qualidade_bronze

Responsabilidade:
  1. Parsers dos recursos FHIR secundários que chegam avulsos nos Bundles:
     - Observation   → rel_resultado (REL)
     - Condition     → rac_diagnostico (RAC)
     - AllergyIntolerance → rac_alergia (RAC)
     - Procedure     → rac_procedimento / rira_procedimento

  2. Validação de integridade pós-ingestão:
     - FKs órfãs (eventos sem paciente ou estabelecimento)
     - Registros com medication_code nulo em REDFM/REPM
     - CNS tokens ausentes
     - Duplicatas por fhir_id (detecta falha de idempotência)

  3. Reprocessamento de arquivos em erro:
     - Reseta parse_status = 'PENDING' para arquivos com parse_status = 'ERROR'
       e parse_attempts < MAX_RETRIES após janela de espera configurável

Agendamento: diário às 05h (após DAG 01 às 03h e DAG 02 às 03h30)
"""

from __future__ import annotations

import gzip
import json
import logging
import os
from datetime import datetime, timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

PG_CONN_ID  = os.getenv("RNDS_PG_CONN_ID", "rnds_postgres_conn")
BATCH_SIZE  = int(os.getenv("RNDS_PARSE_BATCH", "200"))
MAX_RETRIES = int(os.getenv("RNDS_MAX_RETRIES", "3"))
RETRY_WAIT_HOURS = int(os.getenv("RNDS_RETRY_WAIT_HOURS", "6"))


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _safe(obj, *keys, default=None):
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


def _coding(obj, path_list, idx=0):
    coding_list = _safe(obj, *path_list) or []
    if isinstance(coding_list, list) and len(coding_list) > idx:
        c = coding_list[idx]
        return c.get("system"), c.get("code"), c.get("display")
    return None, None, None


def _open_json(path: str):
    import pathlib
    p = pathlib.Path(path)
    if p.suffix == ".gz":
        with gzip.open(p, "rt", encoding="utf-8") as f:
            return json.load(f)
    with open(p, "r", encoding="utf-8") as f:
        return json.load(f)


def _unwrap_bundle(data) -> list[dict]:
    if isinstance(data, list):
        return data
    if isinstance(data, dict) and data.get("resourceType") == "Bundle":
        return [e["resource"] for e in data.get("entry", []) if "resource" in e]
    return [data] if isinstance(data, dict) else []


# ─── Parsers de recursos secundários ─────────────────────────────────────────

def _parse_observation(pg: PostgresHook, res: dict) -> bool:
    """
    Observation → rel_resultado.
    Vincula ao rel_exame via partOf ou derivedFrom (referência ao DiagnosticReport).
    """
    fhir_id = res.get("id")
    if not fhir_id:
        return False

    # Localizar o exame pai (DiagnosticReport)
    exame_id = None
    for ref_field in ["partOf", "derivedFrom", "basedOn"]:
        ref_list = res.get(ref_field, [])
        if isinstance(ref_list, dict):
            ref_list = [ref_list]
        for ref in ref_list:
            ref_val = ref.get("reference", "")
            if "DiagnosticReport" in ref_val:
                dr_fhir_id = ref_val.split("/")[-1]
                row = pg.get_first(
                    "SELECT id FROM bronze.rel_exame WHERE fhir_id = %s",
                    parameters=(dr_fhir_id,),
                )
                if row:
                    exame_id = row[0]
                break
        if exame_id:
            break

    if not exame_id:
        # Tenta pelo context/encounter ou focus
        log.debug("Observation %s sem DiagnosticReport pai — ignorada", fhir_id)
        return False

    # Analito
    an_sys, an_code, an_display = _coding(res, ["code", "coding"])

    # Valor (pode ser quantity, string, CodeableConcept, etc.)
    val_qty   = _safe(res, "valueQuantity", "value")
    val_unit  = _safe(res, "valueQuantity", "unit")
    val_text  = res.get("valueString")
    val_code  = _safe(res, "valueCodeableConcept", "coding", 0, "code")
    val_cdsp  = _safe(res, "valueCodeableConcept", "coding", 0, "display")

    # Referência
    ref_range = (_safe(res, "referenceRange", 0) or {})
    ref_low   = _safe(ref_range, "low", "value")
    ref_high  = _safe(ref_range, "high", "value")
    ref_unit  = _safe(ref_range, "low", "unit") or _safe(ref_range, "high", "unit")

    # Interpretação
    interp_sys, interp_code, _ = _coding(res, ["interpretation", 0, "coding"])

    pg.run(
        """
        INSERT INTO bronze.rel_resultado
            (fhir_id, exame_id,
             analito_system, analito_code, analito_display,
             valor_quantidade, valor_unidade,
             valor_texto, valor_codigo, valor_codigo_display,
             ref_baixo, ref_alto, ref_unidade,
             interpretacao, status, raw_json)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        parameters=(
            fhir_id, exame_id,
            an_sys, an_code, an_display,
            val_qty, val_unit,
            val_text, val_code, val_cdsp,
            ref_low, ref_high, ref_unit,
            interp_code, res.get("status"),
            json.dumps(res),
        ),
    )
    return True


def _parse_condition(pg: PostgresHook, res: dict) -> bool:
    """
    Condition → rac_diagnostico.
    Vincula ao rac_atendimento via encounter.reference.
    """
    fhir_id = res.get("id")
    if not fhir_id:
        return False

    # Atendimento pai
    enc_ref = _safe(res, "encounter", "reference") or ""
    atend_id = None
    if enc_ref:
        enc_fhir_id = enc_ref.split("/")[-1]
        row = pg.get_first(
            "SELECT id FROM bronze.rac_atendimento WHERE fhir_id = %s",
            parameters=(enc_fhir_id,),
        )
        if row:
            atend_id = row[0]

    if not atend_id:
        log.debug("Condition %s sem rac_atendimento pai — ignorada", fhir_id)
        return False

    cid_sys, cid_code, cid_display = _coding(res, ["code", "coding"])
    confirmacao = _safe(res, "verificationStatus", "coding", 0, "code")

    # Tipo (principal, secundário)
    cat_sys, cat_code, _ = _coding(res, ["category", 0, "coding"])

    pg.run(
        """
        INSERT INTO bronze.rac_diagnostico
            (fhir_id, atendimento_id,
             cid_system, cid_code, cid_display,
             tipo_diagnostico, confirmacao, raw_json)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        parameters=(
            fhir_id, atend_id,
            cid_sys, cid_code, cid_display,
            cat_code, confirmacao,
            json.dumps(res),
        ),
    )
    return True


def _parse_allergy_intolerance(pg: PostgresHook, res: dict) -> bool:
    """
    AllergyIntolerance → rac_alergia.
    Vincula ao rac_atendimento via encounter.reference.
    """
    fhir_id = res.get("id")
    if not fhir_id:
        return False

    enc_ref = _safe(res, "encounter", "reference") or ""
    atend_id = None
    if enc_ref:
        row = pg.get_first(
            "SELECT id FROM bronze.rac_atendimento WHERE fhir_id = %s",
            parameters=(enc_ref.split("/")[-1],),
        )
        if row:
            atend_id = row[0]

    if not atend_id:
        return False

    sub_sys, sub_code, sub_display = _coding(res, ["code", "coding"])

    pg.run(
        """
        INSERT INTO bronze.rac_alergia
            (fhir_id, atendimento_id,
             substancia_system, substancia_code, substancia_display,
             tipo, categoria, criticidade, status_clinical, raw_json)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
        ON CONFLICT (fhir_id) DO NOTHING
        """,
        parameters=(
            fhir_id, atend_id,
            sub_sys, sub_code, sub_display,
            res.get("type"), res.get("category", [None])[0],
            res.get("criticality"),
            _safe(res, "clinicalStatus", "coding", 0, "code"),
            json.dumps(res),
        ),
    )
    return True


def _parse_procedure(pg: PostgresHook, res: dict) -> bool:
    """
    Procedure → rac_procedimento ou rira_procedimento.
    Roteia pelo encounter.reference.
    """
    fhir_id = res.get("id")
    if not fhir_id:
        return False

    enc_ref = _safe(res, "encounter", "reference") or ""
    enc_fhir_id = enc_ref.split("/")[-1] if enc_ref else None

    proc_sys, proc_code, proc_display = _coding(res, ["code", "coding"])
    data_proc = res.get("performedDateTime") or _safe(res, "performedPeriod", "start")

    # Tenta RAC primeiro
    if enc_fhir_id:
        rac_row = pg.get_first(
            "SELECT id FROM bronze.rac_atendimento WHERE fhir_id = %s",
            parameters=(enc_fhir_id,),
        )
        if rac_row:
            pg.run(
                """
                INSERT INTO bronze.rac_procedimento
                    (fhir_id, atendimento_id,
                     procedimento_system, procedimento_code, procedimento_display,
                     status, data_procedimento, raw_json)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                ON CONFLICT (fhir_id) DO NOTHING
                """,
                parameters=(
                    fhir_id, rac_row[0],
                    proc_sys, proc_code, proc_display,
                    res.get("status"), data_proc,
                    json.dumps(res),
                ),
            )
            return True

        # Tenta RIRA
        rira_row = pg.get_first(
            "SELECT id FROM bronze.rira_internacao WHERE fhir_id = %s",
            parameters=(enc_fhir_id,),
        )
        if rira_row:
            pg.run(
                """
                INSERT INTO bronze.rira_procedimento
                    (fhir_id, internacao_id,
                     procedimento_system, procedimento_code, procedimento_display,
                     status, data_procedimento, raw_json)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                ON CONFLICT (fhir_id) DO NOTHING
                """,
                parameters=(
                    fhir_id, rira_row[0],
                    proc_sys, proc_code, proc_display,
                    res.get("status"), data_proc,
                    json.dumps(res),
                ),
            )
            return True

    log.debug("Procedure %s sem atendimento/internação pai — ignorada", fhir_id)
    return False


SECONDARY_PARSERS = {
    "Observation":         _parse_observation,
    "Condition":           _parse_condition,
    "AllergyIntolerance":  _parse_allergy_intolerance,
    "Procedure":           _parse_procedure,
}


# ─── DAG ──────────────────────────────────────────────────────────────────────

@dag(
    dag_id="rnds_dag_03_qualidade_bronze",
    description=(
        "RNDS — Parseia recursos secundários (Observation, Condition, etc.), "
        "valida integridade e reencaminha erros para reprocessamento."
    ),
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Araguaina"),
    schedule="0 5 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=10),
        "owner": "stic-ses-to",
        "email_on_failure": True,
        "email": ["dados-saude@saude.to.gov.br"],
    },
    tags=["rnds", "qualidade", "bronze", "reprocessamento"],
)
def rnds_dag_03_qualidade_bronze():

    @task(task_id="parsear_recursos_secundarios")
    def parsear_recursos_secundarios(**context) -> dict:
        """
        Varre arquivos DONE no manifest e extrai recursos secundários
        (Observation, Condition, AllergyIntolerance, Procedure) que
        podem ter ficado sem parser na DAG 02.
        """
        pg     = PostgresHook(postgres_conn_id=PG_CONN_ID)
        run_id = context["run_id"]

        # Arquivos processados que podem conter recursos secundários
        arquivos = pg.get_records(
            """
            SELECT id, local_path, resource_type, competencia
            FROM bronze.rnds_s3_manifest
            WHERE download_status = 'DONE'
              AND parse_status    = 'DONE'
              AND resource_type IN ('Composition','DiagnosticReport')
            ORDER BY parsed_at DESC
            LIMIT %s
            """,
            parameters=(BATCH_SIZE,),
        )

        total_ins = total_skip = 0

        for manifest_id, local_path, _, competencia in arquivos:
            if not local_path:
                continue
            try:
                data = _open_json(local_path)
                resources = _unwrap_bundle(data)
                for res in resources:
                    rt = res.get("resourceType", "")
                    parser = SECONDARY_PARSERS.get(rt)
                    if parser:
                        ok = parser(pg, res)
                        if ok:
                            total_ins += 1
                        else:
                            total_skip += 1
            except Exception as exc:
                log.warning("Erro em recursos secundários de %s: %s", local_path, exc)

        log.info("Recursos secundários — inseridos: %d  ignorados: %d",
                 total_ins, total_skip)
        return {"inseridos": total_ins, "ignorados": total_skip}

    @task(task_id="validar_integridade_bronze")
    def validar_integridade_bronze(**context) -> dict:
        """
        Executa verificações de qualidade nas tabelas Bronze e registra
        os resultados no log do Airflow. Não falha a DAG — apenas alerta.
        """
        pg = PostgresHook(postgres_conn_id=PG_CONN_ID)

        checks = {
            # FKs órfãs
            "redfm_sem_paciente": """
                SELECT COUNT(*) FROM bronze.redfm_dispensacao
                WHERE paciente_id IS NULL AND cns_token IS NULL
            """,
            "redfm_item_sem_medicamento": """
                SELECT COUNT(*) FROM bronze.redfm_item_medicamento
                WHERE medication_code IS NULL OR medication_code = ''
            """,
            "repm_sem_cid": """
                SELECT COUNT(*) FROM bronze.repm_prescricao
                WHERE cid_code IS NULL OR cid_code = ''
            """,
            "ria_sem_vacina_code": """
                SELECT COUNT(*) FROM bronze.ria_imunizacao
                WHERE vacina_code IS NULL OR vacina_code = ''
            """,
            "rac_diagnostico_orfao": """
                SELECT COUNT(*) FROM bronze.rac_diagnostico d
                WHERE NOT EXISTS (
                    SELECT 1 FROM bronze.rac_atendimento a WHERE a.id = d.atendimento_id
                )
            """,
            "rel_resultado_orfao": """
                SELECT COUNT(*) FROM bronze.rel_resultado r
                WHERE NOT EXISTS (
                    SELECT 1 FROM bronze.rel_exame e WHERE e.id = r.exame_id
                )
            """,
            # Duplicatas (falha de idempotência)
            "redfm_fhir_id_duplicado": """
                SELECT COUNT(*) FROM (
                    SELECT fhir_id FROM bronze.redfm_item_medicamento
                    GROUP BY fhir_id HAVING COUNT(*) > 1
                ) t
            """,
            "repm_fhir_id_duplicado": """
                SELECT COUNT(*) FROM (
                    SELECT fhir_id FROM bronze.repm_prescricao
                    GROUP BY fhir_id HAVING COUNT(*) > 1
                ) t
            """,
            # Pacientes com CNS token sintético (fallback)
            "pacientes_sem_cns_real": """
                SELECT COUNT(*) FROM bronze.br_paciente
                WHERE cns_token LIKE 'NO_CNS_%'
            """,
        }

        resultados = {}
        log.info("=== Relatório de Qualidade Bronze ===")
        for nome, sql in checks.items():
            try:
                row = pg.get_first(sql)
                val = row[0] if row else 0
                resultados[nome] = val
                nivel = "⚠️ ATENÇÃO" if val > 0 else "✅ OK"
                log.info("  %-40s : %d  %s", nome, val, nivel)
            except Exception as exc:
                log.warning("  %-40s : ERRO — %s", nome, exc)
                resultados[nome] = -1

        return resultados

    @task(task_id="reprocessar_erros")
    def reprocessar_erros(**context) -> dict:
        """
        Reencaminha para reprocessamento arquivos com parse_status=ERROR
        que ainda têm tentativas disponíveis e já aguardaram a janela de espera.
        Apenas reseta o status para PENDING — a DAG 02 fará o novo parse.
        """
        pg = PostgresHook(postgres_conn_id=PG_CONN_ID)

        resultado = pg.run(
            """
            UPDATE bronze.rnds_s3_manifest
            SET parse_status = 'PENDING',
                parse_error  = parse_error || ' [requeue: ' || now()::text || ']'
            WHERE parse_status = 'ERROR'
              AND parse_attempts < %s
              AND updated_at < now() - (%s || ' hours')::interval
            """,
            parameters=(MAX_RETRIES, RETRY_WAIT_HOURS),
        )

        # Conta quantos foram reenfileirados
        reenc = pg.get_first(
            """
            SELECT COUNT(*) FROM bronze.rnds_s3_manifest
            WHERE parse_status = 'PENDING'
              AND parse_error LIKE '%requeue%'
            """
        )
        n = reenc[0] if reenc else 0
        log.info("Arquivos reenfileirados para reprocessamento: %d", n)

        # Arquivos com tentativas esgotadas — apenas alerta
        esgotados = pg.get_first(
            """
            SELECT COUNT(*) FROM bronze.rnds_s3_manifest
            WHERE parse_status = 'ERROR'
              AND parse_attempts >= %s
            """,
            parameters=(MAX_RETRIES,),
        )
        n_esg = esgotados[0] if esgotados else 0
        if n_esg > 0:
            log.warning(
                "⚠️  %d arquivos com tentativas esgotadas (parse_attempts >= %d). "
                "Requer intervenção manual. "
                "Consulte: SELECT * FROM bronze.rnds_s3_manifest "
                "WHERE parse_status='ERROR' AND parse_attempts >= %d;",
                n_esg, MAX_RETRIES, MAX_RETRIES,
            )

        return {"reenfileirados": n, "esgotados": n_esg}

    @task(task_id="relatorio_final_bronze")
    def relatorio_final_bronze(**context) -> None:
        """Sumário executivo da camada Bronze para o log do Airflow."""
        pg = PostgresHook(postgres_conn_id=PG_CONN_ID)

        log.info("=== Sumário Executivo — Camada Bronze RNDS ===")

        # Contagem por tabela
        tabelas = [
            ("br_paciente",              "Pacientes únicos"),
            ("br_estabelecimento",       "Estabelecimentos (CNES)"),
            ("br_profissional",          "Profissionais"),
            ("redfm_dispensacao",        "Composições REDFM"),
            ("redfm_item_medicamento",   "Itens dispensados"),
            ("repm_prescricao",          "Prescrições (REPM)"),
            ("ria_imunizacao",           "Imunizações (RIA)"),
            ("rac_atendimento",          "Atendimentos (RAC)"),
            ("rac_diagnostico",          "Diagnósticos RAC"),
            ("rac_procedimento",         "Procedimentos RAC"),
            ("rac_alergia",              "Alergias RAC"),
            ("rira_internacao",          "Internações (RIRA)"),
            ("rira_procedimento",        "Procedimentos RIRA"),
            ("rel_exame",                "Exames (REL)"),
            ("rel_resultado",            "Resultados laboratoriais"),
        ]
        for tabela, descricao in tabelas:
            try:
                row = pg.get_first(f"SELECT COUNT(*) FROM bronze.{tabela}")
                log.info("  %-35s : %8d", descricao, row[0])
            except Exception:
                log.warning("  %-35s : [erro na contagem]", descricao)

        # Status do manifest
        stats = pg.get_records(
            """
            SELECT download_status, parse_status, COUNT(*)
            FROM bronze.rnds_s3_manifest
            GROUP BY download_status, parse_status
            ORDER BY 1, 2
            """
        )
        log.info("=== Manifest — Status combinado ===")
        for r in stats:
            log.info("  dl=%-12s  parse=%-8s  : %d", r[0], r[1], r[2])

    sec = parsear_recursos_secundarios()
    val = validar_integridade_bronze()
    rep = reprocessar_erros()
    rel = relatorio_final_bronze()

    sec >> val >> rep >> rel


rnds_dag_03_qualidade_bronze()
