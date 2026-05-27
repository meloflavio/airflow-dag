"""DAG Airflow 02: parsing dos JSON FHIR para a camada Bronze."""

from __future__ import annotations

import logging

import pendulum
from airflow.decorators import dag, task

from dag.config import BATCH_SIZE, DAG_DEFAULT_ARGS, MAX_RETRIES, PSEUDONYMIZE
from dag.db import pg_execute, pg_fetchall, pg_fetchone
from dag.dispatcher import processar_arquivo

log = logging.getLogger(__name__)

DOC_MD = """
## DAG 02 - Parsing FHIR -> Bronze

Responsabilidades:
1. Buscar arquivos baixados com `parse_status in ('PENDING','ERROR')`.
2. Abrir JSON, JSON.GZ, Bundle FHIR ou lista de resources.
3. Processar primeiro recursos compartilhados: Patient, Organization, Practitioner.
4. Persistir eventos nos modelos Bronze conforme o DDL v2 (`data_arquivo`, `cns`).
5. Atualizar status e estatisticas no manifest.

Pseudonimizacao:
- `RNDS_PSEUDONYMIZE=0`: grava CNS bruto no Bronze.
- `RNDS_PSEUDONYMIZE=1`: grava SHA-256(CNS+salt), util para homologacao.
"""


@dag(
    dag_id="rnds_dag_02_parsing_bronze",
    description=(
        "RNDS - Parseia arquivos JSON FHIR baixados e insere nas tabelas Bronze. "
        f"Pseudonimizacao: {'ATIVA' if PSEUDONYMIZE else 'INATIVA'}."
    ),
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Araguaina"),
    schedule="30 3 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DAG_DEFAULT_ARGS,
    tags=["rnds", "fhir", "bronze", "parsing", "lgpd"],
    doc_md=DOC_MD,
)
def rnds_dag_02_parsing_bronze():
    @task(task_id="parsear_arquivos_pendentes")
    def parsear_arquivos_pendentes(**context) -> dict:
        run_id = context["run_id"]
        pendentes = pg_fetchall(
            """
            SELECT id, local_path, resource_type, data_arquivo
            FROM bronze.rnds_s3_manifest
            WHERE download_status = 'DONE'
              AND parse_status IN ('PENDING', 'ERROR')
              AND parse_attempts < %s
              AND local_path IS NOT NULL
            ORDER BY
                CASE resource_type
                    WHEN 'Patient' THEN 1
                    WHEN 'Organization' THEN 2
                    WHEN 'Practitioner' THEN 3
                    ELSE 4
                END,
                id ASC
            LIMIT %s
            FOR UPDATE SKIP LOCKED
            """,
            (MAX_RETRIES, BATCH_SIZE),
        )

        if not pendentes:
            log.info("Nenhum arquivo pendente para parsing.")
            return {"total": 0, "inseridos": 0, "ignorados": 0, "erros": 0}

        ids = [row[0] for row in pendentes]
        pg_execute(
            """
            UPDATE bronze.rnds_s3_manifest
            SET parse_status = 'RUNNING',
                parse_attempts = parse_attempts + 1,
                parse_dag_run_id = %s
            WHERE id = ANY(%s::bigint[])
            """,
            (run_id, ids),
        )

        total_inserted = total_skipped = total_errors = 0
        for row in pendentes:
            _, inserted, skipped = processar_arquivo(row, run_id)
            total_inserted += inserted
            total_skipped += skipped
            if inserted == 0:
                total_errors += 1

        result = {
            "total": len(pendentes),
            "inseridos": total_inserted,
            "ignorados": total_skipped,
            "erros": total_errors,
        }
        log.info("Resultado do parsing: %s", result)
        return result

    @task(task_id="relatorio_bronze")
    def relatorio_bronze() -> None:
        tabelas = [
            "br_paciente",
            "br_estabelecimento",
            "br_profissional",
            "redfm_dispensacao",
            "redfm_item_medicamento",
            "repm_prescricao",
            "ria_imunizacao",
            "rac_atendimento",
            "rac_diagnostico",
            "rira_internacao",
            "rel_exame",
            "rel_resultado",
        ]
        log.info("=== Bronze - Contagem de registros ===")
        for table in tabelas:
            try:
                row = pg_fetchone(f"SELECT COUNT(*) FROM bronze.{table}")
                log.info("  %-35s : %d", table, row[0])
            except Exception as exc:
                log.warning("  %-35s : ERRO (%s)", table, exc)

        stats = pg_fetchall(
            """
            SELECT parse_status, resource_type, COUNT(*)
            FROM bronze.rnds_s3_manifest
            GROUP BY parse_status, resource_type
            ORDER BY parse_status, resource_type
            """
        )
        log.info("=== Manifest - Parse status ===")
        for status, resource_type, total in stats:
            log.info("  %-12s | %-25s | %d", status, resource_type or "-", total)

    parsear = parsear_arquivos_pendentes()
    parsear >> relatorio_bronze()


rnds_dag_02_parsing_bronze_dag = rnds_dag_02_parsing_bronze()
