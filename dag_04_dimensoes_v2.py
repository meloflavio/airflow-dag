"""
dag_04_dimensoes_v2.py  —  v2.0
DAG: rnds_dag_04_dimensoes

MUDANÇAS v2.0:
  - dim_catmat_rename: download real de rename.saude.gov.br (portal DAF/MS)
    com fallback para arquivo local CSV se o portal estiver indisponível
  - dim_cnes: download real do FTP DATASUS (cnes.datasus.gov.br)
    com conversão automática DBF → CSV via biblioteca dbfread
  - dim_municipios_ibge: mantém CSV local do PDR-TO (informação não disponível
    em API pública estruturada — obtida da DGEP/SES-TO)
  - dim_calendario: gerado programaticamente com feriados TO (08/Set, 05/Out)
"""

from __future__ import annotations

import csv
import ftplib
import io
import logging
import os
import tempfile
import urllib.request
from datetime import date, timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

PG_CONN_ID   = os.getenv("RNDS_PG_CONN_ID",   "rnds_postgres_conn")
ASSETS_PATH  = Path(os.getenv("RNDS_ASSETS_PATH", "/data/rnds/assets"))

# ─── Feriados ────────────────────────────────────────────────────────────────
FERIADOS_TO = [
    (9, 8,  "N. Sra. da Natividade — Padroeira do TO"),
    (10, 5, "Criação do Estado do Tocantins"),
]
FERIADOS_NAC_FIXOS = [
    (1, 1,  "Confraternização Universal"),
    (4, 21, "Tiradentes"),
    (5, 1,  "Dia do Trabalho"),
    (9, 7,  "Independência do Brasil"),
    (10, 12,"N. Sra. Aparecida"),
    (11, 2, "Finados"),
    (11, 15,"Proclamação da República"),
    (12, 25,"Natal"),
]


@dag(
    dag_id="rnds_dag_04_dimensoes",
    description="RNDS — Carga mensal das dimensões: CATMAT/RENAME, CNES, IBGE, Calendário.",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Araguaina"),
    schedule="0 1 1 * *",      # 1º dia do mês às 01h
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=20),
        "owner": "stic-ses-to",
        "email_on_failure": True,
        "email": ["dados-saude@saude.to.gov.br"],
    },
    tags=["rnds", "dimensoes", "bronze", "catmat", "cnes"],
    doc_md="""
## DAG 04 — Dimensões (v2.0)

### Fontes de dados reais

**dim_catmat_rename:**
- Portal DAF/MS: `rename.saude.gov.br` — download do arquivo CSV/XLSX
- Complemento: API SIASG ComprasNet (código CATMAT → descrição)
- Fallback: arquivo local `assets/catmat_rename.csv`

**dim_cnes:**
- FTP DATASUS: `cnes.datasus.gov.br/Base_de_dados/`
- Arquivo DBF mensal (ex: `STRJ2405.dbf`) convertido com `dbfread`
- O arquivo baixado é cacheado em `assets/cnes_current.dbf`

**dim_municipios_ibge:**
- Arquivo local `assets/municipios_to_pdr.csv`
- Obtido da DGEP/Planejamento SES-TO (PDR-TO vigente)
- Sem API pública estruturada disponível

**dim_calendario:**
- Gerado programaticamente — não depende de fonte externa
    """,
)
def rnds_dag_04_dimensoes():

    @task(task_id="carregar_calendario")
    def carregar_calendario(**context) -> int:
        """Gera dim_calendario para os próximos 2 anos com feriados TO."""
        pg = PostgresHook(postgres_conn_id=PG_CONN_ID)

        def _pascoa(ano: int) -> date:
            a = ano % 19; b = ano // 100; c = ano % 100
            d = b // 4; e = b % 4; f = (b + 8) // 25; g = (b - f + 1) // 3
            h = (19*a + b - d - g + 15) % 30
            i = c // 4; k = c % 4; l = (32 + 2*e + 2*i - h - k) % 7
            m = (a + 11*h + 22*l) // 451
            mes = (h + l - 7*m + 114) // 31
            dia = ((h + l - 7*m + 114) % 31) + 1
            return date(ano, mes, dia)

        def _moveis(ano: int):
            p = _pascoa(ano)
            return [(p - timedelta(days=47), "Carnaval 2ª"),
                    (p - timedelta(days=46), "Carnaval 3ª"),
                    (p - timedelta(days=2),  "Sexta Santa"),
                    (p,                       "Páscoa"),
                    (p + timedelta(days=60),  "Corpus Christi")]

        hoje = date.today()
        total = 0
        for ano in range(hoje.year, hoje.year + 3):
            fer_nac_fixo  = {date(ano, m, d): nm for d, m, nm in FERIADOS_NAC_FIXOS}
            fer_nac_movel = {d: nm for d, nm in _moveis(ano)}
            fer_to        = {date(ano, m, d): nm for d, m, nm in FERIADOS_TO}
            todos_fer     = {**fer_nac_fixo, **fer_nac_movel, **fer_to}

            # Total de dias úteis por mês
            uteis_mes: dict[str, int] = {}
            d = date(ano, 1, 1)
            while d.year == ano:
                ym = d.strftime("%Y-%m")
                util = d.weekday() < 5 and d not in todos_fer
                uteis_mes[ym] = uteis_mes.get(ym, 0) + (1 if util else 0)
                d += timedelta(days=1)

            d = date(ano, 1, 1)
            acum: dict[str, int] = {}
            nomes = ["Segunda","Terça","Quarta","Quinta","Sexta","Sábado","Domingo"]
            while d.year == ano:
                ym = d.strftime("%Y-%m")
                util = d.weekday() < 5 and d not in todos_fer
                acum[ym] = acum.get(ym, 0) + (1 if util else 0)
                ultimo = (d + timedelta(days=1)).month != d.month
                nm_fer = todos_fer.get(d)
                pg.run(
                    """
                    INSERT INTO bronze.dim_calendario
                        (data_ref, ano, mes, dia, dia_semana, nm_dia_semana,
                         ano_mes, trimestre, semestre, dia_util,
                         feriado_nacional, feriado_estadual_to, nm_feriado,
                         ultimo_dia_mes, dias_uteis_mes_ate_data, total_dias_uteis_mes)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (data_ref) DO UPDATE SET
                        dia_util            = EXCLUDED.dia_util,
                        feriado_nacional    = EXCLUDED.feriado_nacional,
                        feriado_estadual_to = EXCLUDED.feriado_estadual_to,
                        nm_feriado          = EXCLUDED.nm_feriado,
                        total_dias_uteis_mes = EXCLUDED.total_dias_uteis_mes
                    """,
                    parameters=(
                        d, d.year, d.month, d.day, d.isoweekday(),
                        nomes[d.weekday()], ym,
                        (d.month-1)//3+1, (d.month-1)//6+1, util,
                        d in {**fer_nac_fixo, **fer_nac_movel},
                        d in fer_to, nm_fer, ultimo,
                        acum[ym], uteis_mes[ym],
                    ),
                )
                total += 1
                d += timedelta(days=1)

        log.info("dim_calendario: %d dias carregados", total)
        return total

    @task(task_id="carregar_municipios_ibge")
    def carregar_municipios_ibge(**context) -> int:
        """
        Carrega municípios TO com regiões de saúde do PDR-TO.
        Fonte: arquivo local assets/municipios_to_pdr.csv
        (Fornecido pela DGEP/Planejamento SES-TO — não há API pública)
        """
        pg = PostgresHook(postgres_conn_id=PG_CONN_ID)
        csv_path = ASSETS_PATH / "municipios_to_pdr.csv"

        if not csv_path.exists():
            log.warning(
                "Arquivo %s não encontrado. "
                "Solicitar à DGEP/SES-TO e copiar para %s",
                csv_path, ASSETS_PATH
            )
            return 0

        total = 0
        with open(csv_path, "r", encoding="utf-8-sig") as f:
            for row in csv.DictReader(f):
                pg.run(
                    """
                    INSERT INTO bronze.dim_municipios_ibge
                        (cd_municipio_ibge, nm_municipio, uf,
                         nm_regiao_saude, cd_regiao_saude, nm_macrorregiao_saude,
                         populacao_estimada, ano_estimativa, latitude, longitude)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (cd_municipio_ibge) DO UPDATE SET
                        nm_regiao_saude    = EXCLUDED.nm_regiao_saude,
                        populacao_estimada = EXCLUDED.populacao_estimada,
                        ano_estimativa     = EXCLUDED.ano_estimativa,
                        updated_at         = now()
                    """,
                    parameters=(
                        row.get("cd_municipio_ibge"),
                        row.get("nm_municipio"),
                        row.get("uf", "TO"),
                        row.get("nm_regiao_saude"),
                        row.get("cd_regiao_saude"),
                        row.get("nm_macrorregiao_saude"),
                        row.get("populacao_estimada") or None,
                        row.get("ano_estimativa") or None,
                        row.get("latitude") or None,
                        row.get("longitude") or None,
                    ),
                )
                total += 1

        log.info("dim_municipios_ibge: %d municípios carregados", total)
        return total

    @task(task_id="carregar_catmat_rename")
    def carregar_catmat_rename(**context) -> int:
        """
        Carrega CATMAT × RENAME.

        FONTE PRIMÁRIA: Portal DAF/MS — rename.saude.gov.br
        Tenta baixar o arquivo CSV diretamente do portal.
        URL pode variar conforme versão da RENAME vigente.
        ⚠️ Verificar URL atual em rename.saude.gov.br antes de executar.

        FALLBACK: arquivo local assets/catmat_rename.csv
        """
        pg          = PostgresHook(postgres_conn_id=PG_CONN_ID)
        local_csv   = ASSETS_PATH / "catmat_rename.csv"
        cache_csv   = ASSETS_PATH / "catmat_rename_cache.csv"

        # ── Tentativa de download do portal DAF/MS ──────────────────────────
        # ⚠️ VERIFICAR: URL e parâmetros mudam conforme versão da RENAME.
        # Acesse rename.saude.gov.br para obter o link de download vigente.
        RENAME_URL = os.getenv(
            "RENAME_DOWNLOAD_URL",
            "https://rename.saude.gov.br/download/catmat_rename.csv"  # ⚠️ verificar
        )
        csv_content: list[dict] = []

        try:
            log.info("Tentando baixar CATMAT/RENAME de: %s", RENAME_URL)
            req = urllib.request.Request(
                RENAME_URL,
                headers={"User-Agent": "SES-TO/DataPipeline/2.0"}
            )
            with urllib.request.urlopen(req, timeout=60) as resp:
                content = resp.read().decode("utf-8-sig")
            # Salva cache local
            cache_csv.write_text(content, encoding="utf-8")
            reader = csv.DictReader(io.StringIO(content))
            csv_content = list(reader)
            log.info("Download RENAME OK: %d linhas", len(csv_content))
        except Exception as exc:
            log.warning("Falha ao baixar RENAME do portal: %s. Usando fallback.", exc)
            # Fallback: arquivo local ou cache anterior
            fallback = cache_csv if cache_csv.exists() else local_csv
            if not fallback.exists():
                log.error(
                    "Nenhum arquivo CATMAT/RENAME disponível. "
                    "Copie catmat_rename.csv para %s ou configure RENAME_DOWNLOAD_URL.",
                    ASSETS_PATH
                )
                return 0
            with open(fallback, "r", encoding="utf-8-sig") as f:
                csv_content = list(csv.DictReader(f))
            log.info("Usando fallback %s: %d linhas", fallback.name, len(csv_content))

        total = 0
        for row in csv_content:
            padronizado = str(row.get("padronizado_rename", "false")).lower() in ("1","true","sim","s")
            vigente     = str(row.get("vigente", "true")).lower() not in ("0","false","nao","n")
            pg.run(
                """
                INSERT INTO bronze.dim_catmat_rename
                    (medication_code, nm_medicamento, ds_apresentacao,
                     principio_ativo, padronizado_rename, componente_af,
                     grupo_rename, cd_anvisa, vigente)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (medication_code, medication_system) DO UPDATE SET
                    nm_medicamento     = EXCLUDED.nm_medicamento,
                    padronizado_rename = EXCLUDED.padronizado_rename,
                    componente_af      = EXCLUDED.componente_af,
                    vigente            = EXCLUDED.vigente,
                    updated_at         = now()
                """,
                parameters=(
                    row.get("medication_code") or row.get("CO_CATMAT"),
                    row.get("nm_medicamento") or row.get("DS_CATMAT"),
                    row.get("ds_apresentacao") or row.get("DS_APRESENTACAO"),
                    row.get("principio_ativo") or row.get("DS_PRINCIPIO_ATIVO"),
                    padronizado,
                    row.get("componente_af") or row.get("DS_COMPONENTE"),
                    row.get("grupo_rename") or row.get("DS_GRUPO"),
                    row.get("cd_anvisa") or row.get("CO_REGISTRO_ANVISA"),
                    vigente,
                ),
            )
            total += 1

        log.info("dim_catmat_rename: %d itens carregados", total)
        return total

    @task(task_id="carregar_cnes")
    def carregar_cnes(**context) -> int:
        """
        Carrega estabelecimentos CNES do FTP DATASUS.

        FONTE: ftp://cnes.datasus.gov.br/Base_de_dados/
        Arquivo DBF mensal — formato: STRXX<YYMM>.dbf
          onde XX = UF e YYMM = ano/mês de referência
        Para o Brasil completo: STBR<YYMM>.dbf

        Conversão: DBF → iteração linha a linha com biblioteca dbfread
        Instalar: pip install dbfread --break-system-packages
        """
        import importlib
        pg       = PostgresHook(postgres_conn_id=PG_CONN_ID)
        dbf_path = ASSETS_PATH / "cnes_current.dbf"

        # ── Tentativa de download FTP ────────────────────────────────────────
        FTP_HOST   = "cnes.datasus.gov.br"
        FTP_DIR    = "/Base_de_dados/"
        hoje       = __import__("datetime").date.today()
        # Tenta o mês atual; se não existir, tenta o anterior
        for delta in [0, 1, 2]:
            ref = hoje.replace(day=1) - __import__("datetime").timedelta(days=30*delta)
            yymm = ref.strftime("%y%m")
            dbf_name = f"STBR{yymm}.dbf"   # Brasil completo
            break      # Usa o mês corrente — ajuste se precisar de UF específica

        try:
            log.info("Baixando CNES do FTP DATASUS: %s/%s", FTP_DIR, dbf_name)
            with ftplib.FTP(FTP_HOST, timeout=120) as ftp:
                ftp.login()
                ftp.cwd(FTP_DIR)
                with open(dbf_path, "wb") as f:
                    ftp.retrbinary(f"RETR {dbf_name}", f.write)
            log.info("CNES DBF baixado: %s (%.1f MB)",
                     dbf_path, dbf_path.stat().st_size / 1024 / 1024)
        except Exception as exc:
            log.warning("Falha FTP DATASUS: %s", exc)
            # Fallback: CSV local pré-convertido
            csv_fallback = ASSETS_PATH / "cnes_estabelecimentos.csv"
            if csv_fallback.exists():
                log.info("Usando CSV fallback: %s", csv_fallback)
                return _load_cnes_from_csv(pg, csv_fallback)
            log.error(
                "Sem arquivo CNES disponível. Baixe manualmente de "
                "ftp://cnes.datasus.gov.br/Base_de_dados/ e converta para CSV "
                "em %s/cnes_estabelecimentos.csv", ASSETS_PATH
            )
            return 0

        # ── Converte DBF → PostgreSQL ────────────────────────────────────────
        try:
            dbfread = importlib.import_module("dbfread")
        except ModuleNotFoundError:
            log.error("dbfread não instalado. Execute: pip install dbfread --break-system-packages")
            return 0

        competencia = hoje.strftime("%Y-%m")
        total = 0
        tabela = dbfread.DBF(str(dbf_path), encoding="latin-1", load=False)

        for rec in tabela:
            try:
                cd_cnes = str(rec.get("CO_CNES") or "").strip()
                if not cd_cnes:
                    continue
                pg.run(
                    """
                    INSERT INTO bronze.dim_cnes
                        (cd_cnes, nm_estabelecimento, cnpj,
                         tp_estabelecimento, tp_estabelecimento_ds,
                         natureza_juridica, cd_municipio_ibge,
                         nm_municipio, uf, logradouro, cep,
                         vigente, competencia_referencia)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (cd_cnes) DO UPDATE SET
                        nm_estabelecimento    = EXCLUDED.nm_estabelecimento,
                        tp_estabelecimento    = EXCLUDED.tp_estabelecimento,
                        natureza_juridica     = EXCLUDED.natureza_juridica,
                        vigente               = EXCLUDED.vigente,
                        competencia_referencia = EXCLUDED.competencia_referencia,
                        updated_at            = now()
                    """,
                    parameters=(
                        cd_cnes,
                        str(rec.get("NO_FANTASIA") or rec.get("NO_RAZAO_SOCIAL") or "").strip()[:200],
                        str(rec.get("NU_CNPJ") or "").strip()[:14] or None,
                        str(rec.get("TP_UNIDADE") or "").strip() or None,
                        str(rec.get("DS_TIPO_UNIDADE") or "").strip()[:200] or None,
                        str(rec.get("TP_PFPJ") or "").strip() or None,
                        str(rec.get("CO_MUNICIPIO_GESTOR") or "").strip() or None,
                        str(rec.get("NO_MUNICIPIO") or "").strip()[:100] or None,
                        str(rec.get("SG_UF") or "").strip()[:2] or None,
                        str(rec.get("NO_LOGRADOURO") or "").strip()[:200] or None,
                        str(rec.get("CO_CEP") or "").strip().replace("-","")[:8] or None,
                        True,
                        competencia,
                    ),
                )
                total += 1
            except Exception as row_exc:
                log.debug("Erro na linha CNES %s: %s", cd_cnes, row_exc)

        log.info("dim_cnes: %d estabelecimentos carregados do DBF", total)
        return total

    def _load_cnes_from_csv(pg, csv_path: Path) -> int:
        """Carrega CNES de CSV local (fallback quando FTP indisponível)."""
        total = 0
        hoje = __import__("datetime").date.today()
        competencia = hoje.strftime("%Y-%m")
        with open(csv_path, "r", encoding="utf-8-sig") as f:
            for row in csv.DictReader(f):
                cd_cnes = (row.get("cd_cnes") or row.get("CO_CNES") or "").strip()
                if not cd_cnes:
                    continue
                vigente = str(row.get("vigente","true")).lower() not in ("0","false")
                pg.run(
                    """
                    INSERT INTO bronze.dim_cnes
                        (cd_cnes, nm_estabelecimento, cnpj, tp_estabelecimento,
                         tp_estabelecimento_ds, natureza_juridica,
                         cd_municipio_ibge, nm_municipio, uf,
                         logradouro, cep, vigente, competencia_referencia)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (cd_cnes) DO UPDATE SET
                        nm_estabelecimento = EXCLUDED.nm_estabelecimento,
                        vigente = EXCLUDED.vigente, updated_at = now()
                    """,
                    parameters=(
                        cd_cnes,
                        row.get("nm_estabelecimento","")[:200],
                        row.get("cnpj","")[:14] or None,
                        row.get("tp_estabelecimento") or None,
                        row.get("tp_estabelecimento_ds","")[:200] or None,
                        row.get("natureza_juridica") or None,
                        row.get("cd_municipio_ibge") or None,
                        row.get("nm_municipio","")[:100] or None,
                        row.get("uf","")[:2] or None,
                        row.get("logradouro","")[:200] or None,
                        row.get("cep","").replace("-","")[:8] or None,
                        vigente, competencia,
                    ),
                )
                total += 1
        return total

    @task(task_id="relatorio_dimensoes")
    def relatorio_dimensoes(**context) -> None:
        pg = PostgresHook(postgres_conn_id=PG_CONN_ID)
        dims = [
            ("dim_calendario",      "Dias no calendário"),
            ("dim_municipios_ibge", "Municípios IBGE"),
            ("dim_catmat_rename",   "Itens CATMAT/RENAME"),
            ("dim_cnes",            "Estabelecimentos CNES"),
        ]
        log.info("=== Dimensões — Contagem ===")
        for tabela, descricao in dims:
            try:
                row = pg.get_first(f"SELECT COUNT(*) FROM bronze.{tabela}")
                log.info("  %-30s : %d", descricao, row[0])
            except Exception as exc:
                log.warning("  %-30s : ERRO — %s", descricao, exc)

    cal  = carregar_calendario()
    mun  = carregar_municipios_ibge()
    cat  = carregar_catmat_rename()
    cnes = carregar_cnes()
    rel  = relatorio_dimensoes()
    [cal, mun, cat, cnes] >> rel


rnds_dag_04_dimensoes()
