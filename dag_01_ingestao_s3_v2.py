"""
rnds_dag_01_ingestao_s3.py  —  v2.0
DAG: rnds_dag_01_ingestao_s3

MUDANÇAS v2.0 (em relação à v1.0):
  - Agendamento: a cada 3 horas (near real-time) em vez de diário às 03h
  - Estrutura de pastas S3: MODELO/ano/mes/dia/*.json
    (antes: fhir/{ResourceType}/competencia=YYYY-MM/*.json.gz)
  - Novos modelos: CMD, RA, RPM adicionados ao mapa de roteamento
  - Sem pseudonimização no Bronze: CNS armazenado como recebido da RNDS
    (pseudonimização é responsabilidade da camada Prata)
  - Lógica de listagem incremental: varredura apenas das pastas
    ano/mes/dia do intervalo das últimas 3 horas para eficiência

Responsabilidade: descobrir arquivos novos no bucket S3 da RNDS,
registrar no manifest e baixar para o sistema de arquivos local.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path

import boto3
import psycopg2
import pendulum
from airflow.decorators import dag, task

log = logging.getLogger(__name__)

# ─── Configurações ──────────────────────────────────────────────────────────
BUCKET       = os.getenv("RNDS_S3_BUCKET",   "rnds-dados-saude-ms")
S3_PREFIX    = os.getenv("RNDS_S3_PREFIX", "topics/fhir.document.federalizacao.to.producao/")
LOCAL_BASE   = Path(os.getenv("RNDS_LOCAL_BASE", "/opt/airflow/data/rnds/raw"))
PG_HOST      = os.getenv("RNDS_PG_HOST", "host.docker.internal")
PG_PORT      = int(os.getenv("RNDS_PG_PORT", "5432"))
PG_DATABASE  = os.getenv("RNDS_PG_DATABASE", "airflow")
PG_USER      = os.getenv("RNDS_PG_USER", "postgres")
PG_PASSWORD  = os.getenv("RNDS_PG_PASSWORD", "airflow")
MAX_WORKERS  = int(os.getenv("RNDS_MAX_WORKERS",  "6"))
MAX_RETRIES  = int(os.getenv("RNDS_MAX_RETRIES",  "3"))
BATCH_SIZE   = int(os.getenv("RNDS_BATCH_SIZE",   "500"))
EMAIL_ON_FAILURE = os.getenv("RNDS_EMAIL_ON_FAILURE", "0") == "1"
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID") or None
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY") or None
AWS_SESSION_TOKEN = os.getenv("AWS_SESSION_TOKEN") or None
AWS_REGION = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or None

# ─── Modelos disponíveis na RNDS (pastas raiz do bucket) ────────────────────
# Estrutura: {MODELO}/{ano}/{mes}/{dia}/*.json
MODELOS_RNDS: dict[str, str] = {
    "CMD":   "CMD",    # Conjunto Mínimo de Dados (contato assistencial)
    "RA":    "RA",     # Registro de Atendimento
    "RAC":   "RAC",    # Registro de Atendimento Clínico
    "REDFM": "REDFM",  # Registro Eletrônico de Dispensação/Fornecimento de Medicamento
    "REL":   "REL",    # Registro de Exame Laboratorial
    "REPM":  "REPM",   # Registro Eletrônico de Prescrição de Medicamento
    "RIA":   "RIA",    # Registro de Imunobiológico Administrado
    "RPM":   "RPM",    # Registro de Prescrição de Medicamento (legado)
}


# ─── Helpers ────────────────────────────────────────────────────────────────

def _sha256(path: Path) -> str:
    """SHA-256 em streaming — sem carregar tudo em memória."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _parse_object_key(key: str) -> tuple[str | None, str | None]:
    """
    Extrai (resource_type, data_arquivo) do object_key.

    Formato esperado: MODELO/ano/mes/dia/arquivo.json
    Exemplo: REDFM/2026/05/17/abc123.json
      → resource_type = 'REDFM'
      → data_arquivo  = '2026-05-17'

    Retorna (None, None) se o formato não corresponder.
    """
    relative_key = key.strip("/")
    prefix = S3_PREFIX.strip("/")
    if relative_key.startswith(prefix + "/"):
        relative_key = relative_key[len(prefix) + 1 :]

    parts = relative_key.split("/")
    if len(parts) < 4:
        return None, None
    modelo = parts[0].upper()
    if modelo not in MODELOS_RNDS:
        return None, None
    try:
        ano, mes, dia = parts[1], parts[2], parts[3]
        # Valida que são numéricos e no formato esperado
        data_str = f"{int(ano):04d}-{int(mes):02d}-{int(dia):02d}"
        return MODELOS_RNDS[modelo], data_str
    except (ValueError, IndexError):
        return None, None


def _validar_json_inicio(path: Path) -> bool:
    """
    Valida que o arquivo começa com '{' ou '[' (JSON válido) lendo
    apenas os primeiros 512 bytes — sem carregar em memória.
    """
    try:
        with open(path, "rb") as f:
            inicio = f.read(512).lstrip()
        return inicio.startswith((b"{", b"["))
    except Exception:
        return False


def _prefixos_para_varredura(janela_horas: int = 6) -> list[str]:
    """
    Gera a lista de prefixos MODELO/ano/mes/dia/ a varrer.

    Para ingestão a cada 3h, varremos as últimas `janela_horas` horas
    (com 2x de overlap por segurança). Para carga inicial, expandir
    manualmente via variável RNDS_FULL_SCAN=1.
    """
    full_scan = os.getenv("RNDS_FULL_SCAN", "0") == "1"
    prefixos = []
    agora = datetime.utcnow()

    if full_scan:
        # Carga inicial: todos os modelos sem filtro de data
        for modelo in MODELOS_RNDS:
            prefixos.append(f"{S3_PREFIX}{modelo}/")
        log.info("FULL_SCAN ativo: varrendo todos os prefixos")
        return prefixos

    # Varredura incremental: últimas `janela_horas` horas
    datas_unicas: set[str] = set()
    for h in range(janela_horas + 1):
        dt = agora - timedelta(hours=h)
        datas_unicas.add(f"{dt.year:04d}/{dt.month:02d}/{dt.day:02d}")

    for modelo in MODELOS_RNDS:
        for data_path in datas_unicas:
            prefixos.append(f"{S3_PREFIX}{modelo}/{data_path}/")

    log.info("Prefixos a varrer: %d (%s)", len(prefixos),
             ", ".join(sorted(datas_unicas)))
    return prefixos


def _s3_client():
    """Cria um cliente S3 usando credenciais vindas do ambiente."""
    session = boto3.session.Session(region_name=AWS_REGION)
    kwargs = {}
    if AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY:
        kwargs["aws_access_key_id"] = AWS_ACCESS_KEY_ID
        kwargs["aws_secret_access_key"] = AWS_SECRET_ACCESS_KEY
        if AWS_SESSION_TOKEN:
            kwargs["aws_session_token"] = AWS_SESSION_TOKEN
    if AWS_REGION:
        kwargs["region_name"] = AWS_REGION
    return session.client("s3", **kwargs)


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


def _pg_fetchall(sql: str, parameters: tuple | None = None) -> list[tuple]:
    with _pg_connection() as conn, conn.cursor() as cur:
        cur.execute(sql, parameters or ())
        return cur.fetchall()


def _pg_execute(sql: str, parameters: tuple | None = None) -> None:
    with _pg_connection() as conn, conn.cursor() as cur:
        cur.execute(sql, parameters or ())


# ─── DAG ────────────────────────────────────────────────────────────────────

@dag(
    dag_id="rnds_dag_01_ingestao_s3",
    description=(
        "RNDS v2.0 — Near real-time: lista bucket S3 (MODELO/ano/mes/dia) "
        "e baixa arquivos JSON novos a cada 3 horas."
    ),
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Araguaina"),
    schedule="0 */3 * * *",   # A cada 3 horas (00h, 03h, 06h, ..., 21h)
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries":          2,
        "retry_delay":      timedelta(minutes=10),
        "owner":            "stic-ses-to",
        "email_on_failure": EMAIL_ON_FAILURE,
        "email":            ["dados-saude@saude.to.gov.br"] if EMAIL_ON_FAILURE else [],
    },
    tags=["rnds", "s3", "ingestao", "bronze", "near-real-time"],
    doc_md="""
## DAG 01 — Ingestão S3 (v2.0 — Near Real-Time)

**Agendamento:** a cada 3 horas (`0 */3 * * *`)

**Estrutura de pastas S3:**
```
{MODELO}/{ano}/{mes}/{dia}/*.json
Exemplo: REDFM/2026/05/17/abc123.json
```

**Modelos suportados:** CMD · RA · RAC · REDFM · REL · REPM · RIA · RPM

**Varredura incremental:** apenas as pastas das últimas 6 horas
(2x o intervalo de agendamento para segurança).
Para carga inicial completa, setar variável `RNDS_FULL_SCAN=1`.

**Sem pseudonimização:** CNS armazenado como recebido da RNDS no Bronze.
A pseudonimização é responsabilidade da camada Prata.
    """,
)
def rnds_dag_01_ingestao_s3():

    @task(task_id="listar_e_registrar_novos")
    def listar_e_registrar_novos(**context) -> dict:
        """
        Varre os prefixos das últimas 6h no bucket S3,
        identifica arquivos não registrados no manifest
        e faz INSERT em batch (ON CONFLICT DO NOTHING).
        """
        s3     = _s3_client()
        run_id = context["run_id"]

        prefixos = _prefixos_para_varredura(janela_horas=6)
        todos: list[dict] = []

        paginator = s3.get_paginator("list_objects_v2")
        for prefixo in prefixos:
            for page in paginator.paginate(Bucket=BUCKET, Prefix=prefixo):
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    if not key.lower().endswith(".json"):
                        continue
                    rt, data_arq = _parse_object_key(key)
                    if rt is None:
                        log.debug("Prefixo não reconhecido, ignorando: %s", key)
                        continue
                    todos.append({
                        "bucket":        BUCKET,
                        "key":           key,
                        "etag":          obj["ETag"].strip('"'),
                        "size":          obj["Size"],
                        "last_modified": obj["LastModified"].isoformat(),
                        "resource_type": rt,
                        "data_arquivo":  data_arq,
                    })

        log.info("Objetos encontrados no S3: %d", len(todos))
        if not todos:
            return {"total_s3": 0, "novos_registrados": 0}

        # Verificação em batch — uma única query
        chaves_existentes: set[tuple] = set()
        BATCH = 200
        for i in range(0, len(todos), BATCH):
            slice_ = todos[i:i+BATCH]
            placeholders = ",".join(["(%s,%s,%s)"] * len(slice_))
            params = []
            for o in slice_:
                params += [o["bucket"], o["key"], o["etag"]]
            rows = _pg_fetchall(
                f"""
                SELECT bucket_name, object_key, etag
                FROM bronze.rnds_s3_manifest
                WHERE (bucket_name, object_key, etag) IN ({placeholders})
                """,
                parameters=tuple(params),
            )
            for row in rows:
                chaves_existentes.add((row[0], row[1], row[2]))

        novos = [o for o in todos
                 if (o["bucket"], o["key"], o["etag"]) not in chaves_existentes]
        log.info("Novos objetos a registrar: %d", len(novos))

        # INSERT em batch
        for i in range(0, len(novos), BATCH):
            slice_ = novos[i:i+BATCH]
            valores = ",".join(["(%s,%s,%s,%s,%s,%s,%s,%s)"] * len(slice_))
            params = []
            for o in slice_:
                params += [
                    o["bucket"], o["key"], o["etag"],
                    o["size"], o["last_modified"],
                    o["resource_type"], o["data_arquivo"],
                    run_id,
                ]
            _pg_execute(
                f"""
                INSERT INTO bronze.rnds_s3_manifest
                    (bucket_name, object_key, etag, size_bytes,
                     last_modified_s3, resource_type, data_arquivo,
                     dag_run_id)
                VALUES {valores}
                ON CONFLICT (bucket_name, object_key, etag) DO NOTHING
                """,
                parameters=tuple(params),
            )

        return {"total_s3": len(todos), "novos_registrados": len(novos)}

    @task(task_id="baixar_arquivos")
    def baixar_arquivos(**context) -> dict:
        """
        Baixa em paralelo os arquivos com download_status PENDING ou ERROR.
        Preserva a estrutura de pastas MODELO/ano/mes/dia no disco local.
        """
        s3 = _s3_client()
        run_id = context["run_id"]

        LOCAL_BASE.mkdir(parents=True, exist_ok=True)

        pendentes = _pg_fetchall(
            """
            SELECT id, bucket_name, object_key, etag, resource_type
            FROM bronze.rnds_s3_manifest
            WHERE download_status IN ('PENDING','ERROR')
              AND download_attempts < %s
            ORDER BY size_bytes ASC NULLS LAST
            LIMIT %s
            FOR UPDATE SKIP LOCKED
            """,
            parameters=(MAX_RETRIES, BATCH_SIZE),
        )

        if not pendentes:
            log.info("Nenhum arquivo pendente para download.")
            return {"baixados": 0, "erros": 0}

        log.info("Arquivos a baixar: %d", len(pendentes))
        ids = [r[0] for r in pendentes]
        _pg_execute(
            """
            UPDATE bronze.rnds_s3_manifest
            SET download_status   = 'DOWNLOADING',
                download_attempts = download_attempts + 1,
                dag_run_id        = %s
            WHERE id = ANY(%s::bigint[])
            """,
            parameters=(run_id, ids),
        )

        resultado = {"baixados": 0, "erros": 0}

        def _baixar_um(row: tuple) -> tuple[int, bool, str | None]:
            manifest_id, bucket, key, etag, rtype = row
            # Preserva estrutura: LOCAL_BASE/MODELO/ano/mes/dia/arquivo.json
            destino = LOCAL_BASE / key
            destino.parent.mkdir(parents=True, exist_ok=True)
            temp_path = destino.with_suffix(".json.tmp")
            try:
                s3.download_file(bucket, key, str(temp_path))
                if not _validar_json_inicio(temp_path):
                    temp_path.unlink(missing_ok=True)
                    return manifest_id, False, "Arquivo não é JSON válido"
                temp_path.rename(destino)
                digest = _sha256(destino)
                _pg_execute(
                    """
                    UPDATE bronze.rnds_s3_manifest
                    SET download_status = 'DONE',
                        downloaded_at   = now(),
                        local_path      = %s,
                        sha256          = %s
                    WHERE id = %s
                    """,
                    parameters=(str(destino), digest, manifest_id),
                )
                return manifest_id, True, None
            except Exception as exc:
                err = str(exc)[:400]
                temp_path.unlink(missing_ok=True)
                _pg_execute(
                    """
                    UPDATE bronze.rnds_s3_manifest
                    SET download_status = 'ERROR',
                        error_message   = %s
                    WHERE id = %s
                    """,
                    parameters=(err, manifest_id),
                )
                return manifest_id, False, err

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            futures = {pool.submit(_baixar_um, row): row for row in pendentes}
            for future in as_completed(futures):
                _, ok, err = future.result()
                if ok:
                    resultado["baixados"] += 1
                else:
                    resultado["erros"] += 1
                    log.warning("Download erro: %s", err)

        log.info("Resultado download: %s", resultado)
        return resultado

    @task(task_id="relatorio_ingestao")
    def relatorio_ingestao(**context) -> None:
        stats = _pg_fetchall(
            """
            SELECT download_status, resource_type,
                   COUNT(*) as total,
                   SUM(size_bytes)/1024/1024 as mb_total
            FROM bronze.rnds_s3_manifest
            GROUP BY 1, 2
            ORDER BY 1, 2
            """
        )
        log.info("=== Manifest — Status por modelo ===")
        for r in stats:
            log.info("  %-12s | %-8s | %6d arquivos | %8.1f MB",
                     r[0], r[1] or "-", r[2], r[3] or 0)

    novos    = listar_e_registrar_novos()
    baixados = baixar_arquivos()
    novos >> baixados >> relatorio_ingestao()


rnds_dag_01_ingestao_s3()
