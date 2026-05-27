-- =============================================================================
-- 05_dimensoes_ddl.sql
-- Tabelas de dimensão necessárias para enriquecimento na camada Prata
-- SES-TO / DAF / STIC — v1.0 | 2026-05-17
--
-- Fontes:
--   dim_catmat_rename   → CATMAT (SIASG/ComprasNet) + RENAME (DAF/MS)
--   dim_cnes            → CNES (DATASUS) — estabelecimentos de saúde
--   dim_municipios_ibge → IBGE — municípios e regiões de saúde do TO
--   dim_calendario      → gerada localmente — dias úteis e feriados
-- =============================================================================

SET search_path TO bronze, public;

-- -----------------------------------------------------------------------------
-- 1. CATMAT × RENAME — medicamentos padronizados
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.dim_catmat_rename (
    id                      serial          PRIMARY KEY,
    medication_code         text            NOT NULL,   -- código CATMAT (7 dígitos)
    medication_system       text            NOT NULL DEFAULT 'CATMAT',
    nm_medicamento          text,
    ds_apresentacao         text,           -- ex: "comprimido 500mg"
    forma_farmaceutica      text,           -- comprimido, solução, injetável...
    concentracao            text,
    via_administracao       text,
    -- Classificação terapêutica
    grupo_terapeutico       text,           -- ATC nível 2
    subgrupo_terapeutico    text,           -- ATC nível 4
    principio_ativo         text,
    -- RENAME / componente AF
    padronizado_rename      boolean         NOT NULL DEFAULT false,
    componente_af           text,           -- 'Basico','Especializado','Estratégico','Especial'
    grupo_rename            text,           -- Grupo 1A, 1B, 2, 3A, 3B
    -- ANVISA
    cd_anvisa               text,
    registro_anvisa         text,
    -- Controle
    vigente                 boolean         NOT NULL DEFAULT true,
    dt_inclusao_rename      date,
    dt_exclusao_rename      date,
    -- Auditoria
    fonte_carga             text            DEFAULT 'CATMAT/DAF-MS',
    updated_at              timestamptz     NOT NULL DEFAULT now(),
    UNIQUE (medication_code, medication_system)
);

COMMENT ON TABLE bronze.dim_catmat_rename IS
    'Catálogo de medicamentos CATMAT com classificação RENAME. '
    'Fonte: SIASG/ComprasNet + DAF/MS. Atualização: mensal.';

CREATE INDEX IF NOT EXISTS idx_dim_catmat_code
    ON bronze.dim_catmat_rename (medication_code);
CREATE INDEX IF NOT EXISTS idx_dim_catmat_rename_flag
    ON bronze.dim_catmat_rename (padronizado_rename, componente_af);
CREATE INDEX IF NOT EXISTS idx_dim_catmat_pa
    ON bronze.dim_catmat_rename (principio_ativo);

-- -----------------------------------------------------------------------------
-- 2. CNES — Estabelecimentos de Saúde
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.dim_cnes (
    id                      serial          PRIMARY KEY,
    cd_cnes                 text            UNIQUE NOT NULL,   -- 7 dígitos
    cnpj                    text,
    nm_estabelecimento      text,
    nm_fantasia             text,
    -- Tipo e natureza
    tp_estabelecimento      text,           -- código tipo CNES
    tp_estabelecimento_ds   text,           -- descrição
    natureza_juridica       text,           -- público / privado / filantrópico
    esfera_adm              text,           -- federal / estadual / municipal
    -- Localização
    cd_municipio_ibge       text,           -- 7 dígitos IBGE
    nm_municipio            text,
    uf                      char(2),
    regiao_saude            text,
    macrorregiao            text,
    logradouro              text,
    nr_logradouro           text,
    complemento             text,
    bairro                  text,
    cep                     char(8),
    latitude                numeric(10,7),
    longitude               numeric(10,7),
    -- Telefone / contato
    telefone                text,
    email                   text,
    -- Status
    vigente                 boolean         NOT NULL DEFAULT true,
    -- Auditoria
    fonte_carga             text            DEFAULT 'CNES/DATASUS',
    competencia_referencia  char(7),        -- YYYY-MM da extração
    updated_at              timestamptz     NOT NULL DEFAULT now()
);

COMMENT ON TABLE bronze.dim_cnes IS
    'Cadastro Nacional de Estabelecimentos de Saúde. '
    'Fonte: DATASUS/CNES (arquivo XML mensal ou API). '
    'Atualização: mensal.';

CREATE INDEX IF NOT EXISTS idx_dim_cnes_municipio
    ON bronze.dim_cnes (cd_municipio_ibge);
CREATE INDEX IF NOT EXISTS idx_dim_cnes_uf
    ON bronze.dim_cnes (uf);
CREATE INDEX IF NOT EXISTS idx_dim_cnes_tipo
    ON bronze.dim_cnes (tp_estabelecimento, natureza_juridica);

-- -----------------------------------------------------------------------------
-- 3. Municípios IBGE com regiões de saúde do Tocantins
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.dim_municipios_ibge (
    id                      serial          PRIMARY KEY,
    cd_municipio_ibge       text            UNIQUE NOT NULL,  -- 7 dígitos
    cd_municipio_ibge_6     text,           -- 6 dígitos (sem dígito verificador)
    nm_municipio            text            NOT NULL,
    uf                      char(2)         NOT NULL,
    nm_uf                   text,
    cd_regiao_ibge          char(1),        -- 1=N, 2=NE, 3=SE, 4=S, 5=CO
    nm_regiao_ibge          text,
    -- Regiões de Saúde (PDR-TO)
    nm_regiao_saude         text,           -- ex: 'Palmas', 'Araguaína', 'Gurupi'
    cd_regiao_saude         text,
    nm_macrorregiao_saude   text,
    -- Dados populacionais (IBGE estimativa)
    populacao_estimada      int,
    ano_estimativa          smallint,
    area_km2                numeric(12,3),
    -- Coordenadas do centróide do município
    latitude                numeric(10,7),
    longitude               numeric(10,7),
    -- Auditoria
    fonte_carga             text            DEFAULT 'IBGE/PDR-TO',
    updated_at              timestamptz     NOT NULL DEFAULT now()
);

COMMENT ON TABLE bronze.dim_municipios_ibge IS
    'Municípios IBGE com regiões de saúde do PDR-TO. '
    'Fonte: IBGE (malha municipal) + PDR-TO/SES-TO. '
    'Atualização: anual (estimativa IBGE) + quando houver revisão do PDR.';

CREATE INDEX IF NOT EXISTS idx_dim_mun_uf
    ON bronze.dim_municipios_ibge (uf);
CREATE INDEX IF NOT EXISTS idx_dim_mun_regiao
    ON bronze.dim_municipios_ibge (nm_regiao_saude);

-- -----------------------------------------------------------------------------
-- 4. Calendário — dias úteis, feriados, competências
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.dim_calendario (
    data_ref                date            PRIMARY KEY,
    ano                     smallint        NOT NULL,
    mes                     smallint        NOT NULL,
    dia                     smallint        NOT NULL,
    dia_semana              smallint        NOT NULL, -- 1=Dom ... 7=Sáb
    nm_dia_semana           text,
    ano_mes                 char(7)         NOT NULL, -- 'YYYY-MM'
    trimestre               smallint,
    semestre                smallint,
    -- Dias úteis
    dia_util                boolean         NOT NULL DEFAULT true,
    feriado_nacional        boolean         NOT NULL DEFAULT false,
    feriado_estadual_to     boolean         NOT NULL DEFAULT false,
    feriado_municipal       boolean,
    nm_feriado              text,
    -- Flags de gestão
    primeiro_dia_mes        boolean         GENERATED ALWAYS AS (dia = 1) STORED,
    ultimo_dia_mes          boolean,        -- preenchido na carga
    dias_uteis_mes_ate_data int,            -- acumulado no mês
    total_dias_uteis_mes    int             -- total de dias úteis do mês (para normalização)
);

COMMENT ON TABLE bronze.dim_calendario IS
    'Tabela de calendário com feriados nacionais e estaduais do Tocantins. '
    'Feriados TO: 08/Set (N. Sra. da Natividade), 05/Out (Criação do Estado). '
    'Atualização: anual (início do ano vigente).';

CREATE INDEX IF NOT EXISTS idx_dim_cal_anomes
    ON bronze.dim_calendario (ano_mes);
CREATE INDEX IF NOT EXISTS idx_dim_cal_util
    ON bronze.dim_calendario (dia_util, ano_mes);
