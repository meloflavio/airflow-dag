-- =============================================================================
-- bronze_ddl_v2.sql
-- Schema Bronze RNDS — v2.0 | SES-TO / STIC / Saúde Digital
-- Data: 17/05/2026
--
-- MUDANÇAS v2.0:
--   - rnds_s3_manifest: campo 'competencia' substituído por 'data_arquivo'
--     (data exata do arquivo: YYYY-MM-DD, extraída da estrutura MODELO/ano/mes/dia)
--   - br_paciente: campo cns_token renomeado para cns (sem pseudonimização no Bronze)
--     A pseudonimização (SHA-256) ocorre na camada Prata.
--   - Novos modelos: cmd_atendimento (CMD), ra_atendimento (RA), rpm_prescricao (RPM)
--   - Resource_type no manifest agora reflete os nomes das pastas S3
--     (CMD, RA, RAC, REDFM, REL, REPM, RIA, RPM)
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS "pgcrypto";
CREATE EXTENSION IF NOT EXISTS "unaccent";

CREATE SCHEMA IF NOT EXISTS bronze;
SET search_path TO bronze, public;

-- =============================================================================
-- 0. CONTROLE INCREMENTAL
-- =============================================================================

CREATE TABLE IF NOT EXISTS bronze.rnds_s3_manifest (
    id                  bigserial       PRIMARY KEY,
    bucket_name         text            NOT NULL,
    object_key          text            NOT NULL,
    etag                text            NOT NULL,
    size_bytes          bigint,
    last_modified_s3    timestamptz,

    -- Classificação do arquivo (extraída do prefixo MODELO/ano/mes/dia)
    resource_type       text,       -- 'CMD','RA','RAC','REDFM','REL','REPM','RIA','RPM'
    data_arquivo        date,       -- data exata do arquivo (ano/mes/dia do path)
    fhir_profile        text,       -- canonical URL do profile RNDS (preenchido no parse)

    -- Máquina de estados — download
    download_status     text        NOT NULL DEFAULT 'PENDING'
                        CHECK (download_status IN
                               ('PENDING','DOWNLOADING','DONE','ERROR','SKIPPED')),
    download_attempts   smallint    NOT NULL DEFAULT 0,
    downloaded_at       timestamptz,
    local_path          text,
    sha256              text,
    error_message       text,

    -- Máquina de estados — parsing
    parse_status        text        NOT NULL DEFAULT 'PENDING'
                        CHECK (parse_status IN
                               ('PENDING','RUNNING','DONE','ERROR','SKIPPED')),
    parse_attempts      smallint    NOT NULL DEFAULT 0,
    parsed_at           timestamptz,
    rows_inserted       int,
    rows_skipped        int,
    parse_error         text,

    -- Rastreabilidade
    dag_run_id          text,
    parse_dag_run_id    text,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),

    UNIQUE (bucket_name, object_key, etag)
);

COMMENT ON TABLE bronze.rnds_s3_manifest IS
    'Controle incremental de objetos S3 da RNDS. '
    'Estrutura de path: MODELO/ano/mes/dia/*.json. '
    'data_arquivo = data exata extraída do path. '
    'resource_type = nome da pasta raiz (CMD, RA, RAC, REDFM, REL, REPM, RIA, RPM).';

CREATE INDEX IF NOT EXISTS idx_manifest_dl_status
    ON bronze.rnds_s3_manifest (download_status)
    WHERE download_status IN ('PENDING','ERROR');

CREATE INDEX IF NOT EXISTS idx_manifest_parse_status
    ON bronze.rnds_s3_manifest (parse_status, resource_type)
    WHERE parse_status IN ('PENDING','ERROR');

CREATE INDEX IF NOT EXISTS idx_manifest_resource_data
    ON bronze.rnds_s3_manifest (resource_type, data_arquivo);

CREATE INDEX IF NOT EXISTS idx_manifest_data_arquivo
    ON bronze.rnds_s3_manifest (data_arquivo);

-- Trigger updated_at
CREATE OR REPLACE FUNCTION bronze.fn_set_updated_at()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN NEW.updated_at = now(); RETURN NEW; END;
$$;

CREATE TRIGGER trg_manifest_updated_at
    BEFORE UPDATE ON bronze.rnds_s3_manifest
    FOR EACH ROW EXECUTE FUNCTION bronze.fn_set_updated_at();

-- Log de processamento
CREATE TABLE IF NOT EXISTS bronze.rnds_processing_log (
    id          bigserial   PRIMARY KEY,
    manifest_id bigint      NOT NULL REFERENCES bronze.rnds_s3_manifest(id),
    operation   text        NOT NULL CHECK (operation IN ('DOWNLOAD','PARSE')),
    status      text        NOT NULL CHECK (status IN ('START','SUCCESS','ERROR')),
    dag_run_id  text,
    task_id     text,
    message     text,
    duration_ms int,
    logged_at   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_proc_log_manifest
    ON bronze.rnds_processing_log (manifest_id, operation);

-- =============================================================================
-- 1. RECURSOS COMPARTILHADOS
-- NOTA: CNS armazenado como recebido da RNDS.
--       Pseudonimização (SHA-256 com sal) é responsabilidade da CAMADA PRATA.
-- =============================================================================

CREATE TABLE IF NOT EXISTS bronze.br_paciente (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,

    -- Identificadores (sem pseudonimização no Bronze)
    cns                 text,       -- Cartão Nacional de Saúde (raw — LGPD: acesso restrito)
    cpf                 text,       -- CPF (raw — restrito a roles com permissão explícita)

    -- Dados demográficos
    data_nascimento     date,
    sexo_biologico      char(1)     CHECK (sexo_biologico IN ('M','F','I')),
    raca_cor            text,
    raca_cor_display    text,
    etnia_indigena      text,
    nacionalidade       text,

    -- Endereço (município — sem logradouro)
    cd_municipio_residencia text,
    nm_municipio_residencia text,
    uf_residencia       char(2),

    -- Óbito
    obito               boolean     NOT NULL DEFAULT false,
    data_obito          date,

    fhir_profile        text,
    raw_json            jsonb,
    source_manifest_id  bigint      REFERENCES bronze.rnds_s3_manifest(id),
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE bronze.br_paciente IS
    'BRIndividuo/Patient — camada Bronze. '
    'CNS e CPF armazenados como recebidos da RNDS (sem pseudonimização). '
    'Acesso às colunas cns e cpf restrito via Row Level Security ao role rnds_writer. '
    'A pseudonimização ocorre na CAMADA PRATA antes de qualquer análise.';

COMMENT ON COLUMN bronze.br_paciente.cns IS
    'CNS bruto — acesso restrito. Pseudonimizar na camada Prata antes de usar em análises.';
COMMENT ON COLUMN bronze.br_paciente.cpf IS
    'CPF bruto — acesso restrito. Nunca expor em datasets analíticos.';

-- RLS: colunas sensíveis visíveis apenas para rnds_writer (ETL)
-- rnds_reader (Superset) vê a view bronze.vw_paciente_anonimizado
CREATE INDEX IF NOT EXISTS idx_paciente_municipio
    ON bronze.br_paciente (cd_municipio_residencia);
CREATE INDEX IF NOT EXISTS idx_paciente_obito
    ON bronze.br_paciente (obito) WHERE obito = true;

CREATE TRIGGER trg_paciente_updated_at
    BEFORE UPDATE ON bronze.br_paciente
    FOR EACH ROW EXECUTE FUNCTION bronze.fn_set_updated_at();

-- View anonimizada para consumo analítico (sem CNS/CPF)
CREATE OR REPLACE VIEW bronze.vw_paciente_anonimizado AS
SELECT
    id, fhir_id,
    data_nascimento, sexo_biologico, raca_cor, raca_cor_display,
    cd_municipio_residencia, nm_municipio_residencia, uf_residencia,
    obito, data_obito, fhir_profile, created_at, updated_at
FROM bronze.br_paciente;

COMMENT ON VIEW bronze.vw_paciente_anonimizado IS
    'View sem CNS e CPF para uso analítico seguro (Superset, BI). '
    'O join com eventos usa o id interno (bigserial), não o CNS.';


CREATE TABLE IF NOT EXISTS bronze.br_estabelecimento (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,
    cd_cnes             text        UNIQUE NOT NULL,
    cnpj                text,
    nm_estabelecimento  text,
    tp_estabelecimento  text,
    tp_estabelecimento_display text,
    cd_municipio        text,
    nm_municipio        text,
    uf                  char(2),
    nm_regiao_saude     text,
    logradouro          text,
    cep                 char(8),
    natureza_juridica   text,
    natureza_juridica_display text,
    fhir_profile        text,
    raw_json            jsonb,
    source_manifest_id  bigint      REFERENCES bronze.rnds_s3_manifest(id),
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_estab_municipio ON bronze.br_estabelecimento (cd_municipio);
CREATE INDEX IF NOT EXISTS idx_estab_uf        ON bronze.br_estabelecimento (uf);
CREATE TRIGGER trg_estab_updated_at
    BEFORE UPDATE ON bronze.br_estabelecimento
    FOR EACH ROW EXECUTE FUNCTION bronze.fn_set_updated_at();


CREATE TABLE IF NOT EXISTS bronze.br_profissional (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,
    cns                 text,       -- CNS bruto (sem pseudonimização)
    tp_conselho         text,
    nr_registro         text,
    uf_registro         char(2),
    cd_cbo              text,
    ds_cbo              text,
    fhir_profile        text,
    raw_json            jsonb,
    source_manifest_id  bigint      REFERENCES bronze.rnds_s3_manifest(id),
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);

CREATE TRIGGER trg_prof_updated_at
    BEFORE UPDATE ON bronze.br_profissional
    FOR EACH ROW EXECUTE FUNCTION bronze.fn_set_updated_at();

-- =============================================================================
-- 2. REDFM — Dispensação de Medicamentos
-- =============================================================================
CREATE TABLE IF NOT EXISTS bronze.redfm_dispensacao (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,
    manifest_id         bigint      NOT NULL REFERENCES bronze.rnds_s3_manifest(id),
    status              text        NOT NULL,
    tipo_documento_code text,
    tipo_documento_display text,
    data_documento      timestamptz,
    paciente_id         bigint      REFERENCES bronze.br_paciente(id),
    cns_paciente        text,       -- CNS bruto (join rápido — sem pseudonimização)
    estabelecimento_id  bigint      REFERENCES bronze.br_estabelecimento(id),
    cd_cnes_dispensador text,
    repm_fhir_ref       text,
    fhir_profile        text,
    bundle_id           text,
    raw_json            jsonb,
    data_arquivo        date,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_redfm_cns         ON bronze.redfm_dispensacao (cns_paciente);
CREATE INDEX IF NOT EXISTS idx_redfm_cnes        ON bronze.redfm_dispensacao (cd_cnes_dispensador);
CREATE INDEX IF NOT EXISTS idx_redfm_data        ON bronze.redfm_dispensacao (data_arquivo);
CREATE INDEX IF NOT EXISTS idx_redfm_data_doc    ON bronze.redfm_dispensacao (data_documento);

CREATE TABLE IF NOT EXISTS bronze.redfm_item_medicamento (
    id                  bigserial   PRIMARY KEY,
    dispensacao_id      bigint      NOT NULL REFERENCES bronze.redfm_dispensacao(id) ON DELETE CASCADE,
    fhir_id             text        UNIQUE NOT NULL,
    medication_system   text,
    medication_code     text,       -- código CATMAT
    medication_display  text,
    forma_farmaceutica  text,
    concentracao        text,
    quantidade_dispensada numeric(12,3),
    unidade_dispensada  text,
    quantidade_prescrita numeric(12,3),
    unidade_prescrita   text,
    nr_lote             text,
    data_validade       date,
    fabricante          text,
    status              text,
    data_dispensacao    timestamptz,
    data_preparacao     timestamptz,
    padronizado_rename  boolean,
    componente_af       text,
    tipo_demanda        text,
    based_on_ref        text,
    raw_json            jsonb,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_redfm_item_disp  ON bronze.redfm_item_medicamento (dispensacao_id);
CREATE INDEX IF NOT EXISTS idx_redfm_item_catmat ON bronze.redfm_item_medicamento (medication_code);
CREATE INDEX IF NOT EXISTS idx_redfm_item_data   ON bronze.redfm_item_medicamento (data_dispensacao);

-- =============================================================================
-- 3. REPM — Prescrição de Medicamentos
-- =============================================================================
CREATE TABLE IF NOT EXISTS bronze.repm_prescricao (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,
    manifest_id         bigint      NOT NULL REFERENCES bronze.rnds_s3_manifest(id),
    status              text        NOT NULL,
    intent              text,
    medication_system   text,
    medication_code     text,
    medication_display  text,
    forma_farmaceutica  text,
    paciente_id         bigint      REFERENCES bronze.br_paciente(id),
    cns_paciente        text,
    profissional_id     bigint      REFERENCES bronze.br_profissional(id),
    estabelecimento_id  bigint      REFERENCES bronze.br_estabelecimento(id),
    cd_cnes             text,
    encounter_ref       text,
    cid_system          text,
    cid_code            text,
    cid_display         text,
    dose_quantidade     numeric(12,3),
    dose_unidade        text,
    frequencia          text,
    duracao_dias        int,
    via_administracao   text,
    qtd_prescrita       numeric(12,3),
    unidade_prescrita   text,
    data_prescricao     timestamptz,
    data_validade_receita date,
    assinatura_digital  boolean,
    padronizado_rename  boolean,
    componente_af       text,
    tipo_demanda        text,
    fhir_profile        text,
    raw_json            jsonb,
    data_arquivo        date,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_repm_cns    ON bronze.repm_prescricao (cns_paciente);
CREATE INDEX IF NOT EXISTS idx_repm_catmat ON bronze.repm_prescricao (medication_code);
CREATE INDEX IF NOT EXISTS idx_repm_cid    ON bronze.repm_prescricao (cid_code);
CREATE INDEX IF NOT EXISTS idx_repm_cnes   ON bronze.repm_prescricao (cd_cnes);
CREATE INDEX IF NOT EXISTS idx_repm_data   ON bronze.repm_prescricao (data_prescricao);
CREATE INDEX IF NOT EXISTS idx_repm_darq   ON bronze.repm_prescricao (data_arquivo);

-- =============================================================================
-- 4. RPM — Registro de Prescrição de Medicamento (versão legado)
-- Estrutura similar ao REPM — mantida separada para rastreabilidade
-- =============================================================================
CREATE TABLE IF NOT EXISTS bronze.rpm_prescricao (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,
    manifest_id         bigint      NOT NULL REFERENCES bronze.rnds_s3_manifest(id),
    status              text,
    medication_code     text,
    medication_display  text,
    cns_paciente        text,
    cd_cnes             text,
    cid_code            text,
    data_prescricao     timestamptz,
    fhir_profile        text,
    raw_json            jsonb,
    data_arquivo        date,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_rpm_cns  ON bronze.rpm_prescricao (cns_paciente);
CREATE INDEX IF NOT EXISTS idx_rpm_data ON bronze.rpm_prescricao (data_arquivo);

-- =============================================================================
-- 5. RIA — Imunobiológico Administrado (Rotina e Campanha)
-- =============================================================================
CREATE TABLE IF NOT EXISTS bronze.ria_imunizacao (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,
    manifest_id         bigint      NOT NULL REFERENCES bronze.rnds_s3_manifest(id),
    tipo_ria            text        CHECK (tipo_ria IN ('RIA-R','RIA-C')),
    status              text        NOT NULL,
    vacina_system       text,
    vacina_code         text,
    vacina_display      text,
    nr_dose             text,
    dose_display        text,
    grupo_atendimento   text,
    estrategia_vacinacao text,
    paciente_id         bigint      REFERENCES bronze.br_paciente(id),
    cns_paciente        text,
    estabelecimento_id  bigint      REFERENCES bronze.br_estabelecimento(id),
    cd_cnes             text,
    profissional_id     bigint      REFERENCES bronze.br_profissional(id),
    data_aplicacao      timestamptz NOT NULL,
    data_vencimento_vacina date,
    nr_lote             text,
    fabricante          text,
    sistema_origem      text,
    nr_campanha         text,
    nm_campanha         text,
    motivo_nao_aplicacao text,
    composition_id      text,
    bundle_id           text,
    fhir_profile        text,
    raw_json            jsonb,
    data_arquivo        date,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_ria_cns    ON bronze.ria_imunizacao (cns_paciente);
CREATE INDEX IF NOT EXISTS idx_ria_vacina ON bronze.ria_imunizacao (vacina_code);
CREATE INDEX IF NOT EXISTS idx_ria_data   ON bronze.ria_imunizacao (data_aplicacao);
CREATE INDEX IF NOT EXISTS idx_ria_darq   ON bronze.ria_imunizacao (data_arquivo);

-- =============================================================================
-- 6. RAC — Registro de Atendimento Clínico
-- =============================================================================
CREATE TABLE IF NOT EXISTS bronze.rac_atendimento (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,
    manifest_id         bigint      NOT NULL REFERENCES bronze.rnds_s3_manifest(id),
    status              text        NOT NULL,
    data_documento      timestamptz,
    encounter_ref       text,
    modalidade_assistencial text,
    modalidade_display  text,
    tipo_atendimento    text,
    tipo_atendimento_display text,
    paciente_id         bigint      REFERENCES bronze.br_paciente(id),
    cns_paciente        text,
    estabelecimento_id  bigint      REFERENCES bronze.br_estabelecimento(id),
    cd_cnes             text,
    profissional_id     bigint      REFERENCES bronze.br_profissional(id),
    data_inicio_atendimento timestamptz,
    data_fim_atendimento    timestamptz,
    duracao_minutos     int,
    fhir_profile        text,
    bundle_id           text,
    raw_json            jsonb,
    data_arquivo        date,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_rac_cns  ON bronze.rac_atendimento (cns_paciente);
CREATE INDEX IF NOT EXISTS idx_rac_cnes ON bronze.rac_atendimento (cd_cnes);
CREATE INDEX IF NOT EXISTS idx_rac_data ON bronze.rac_atendimento (data_inicio_atendimento);
CREATE INDEX IF NOT EXISTS idx_rac_darq ON bronze.rac_atendimento (data_arquivo);

CREATE TABLE IF NOT EXISTS bronze.rac_diagnostico (
    id                  bigserial   PRIMARY KEY,
    atendimento_id      bigint      NOT NULL REFERENCES bronze.rac_atendimento(id) ON DELETE CASCADE,
    fhir_id             text        UNIQUE NOT NULL,
    cid_system          text,
    cid_code            text,
    cid_display         text,
    tipo_diagnostico    text,
    confirmacao         text,
    raw_json            jsonb,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_rac_diag_atend ON bronze.rac_diagnostico (atendimento_id);
CREATE INDEX IF NOT EXISTS idx_rac_diag_cid   ON bronze.rac_diagnostico (cid_code);

CREATE TABLE IF NOT EXISTS bronze.rac_procedimento (
    id                  bigserial   PRIMARY KEY,
    atendimento_id      bigint      NOT NULL REFERENCES bronze.rac_atendimento(id) ON DELETE CASCADE,
    fhir_id             text        UNIQUE NOT NULL,
    procedimento_system text,
    procedimento_code   text,
    procedimento_display text,
    status              text,
    data_procedimento   timestamptz,
    raw_json            jsonb,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_rac_proc_atend ON bronze.rac_procedimento (atendimento_id);
CREATE INDEX IF NOT EXISTS idx_rac_proc_code  ON bronze.rac_procedimento (procedimento_code);

CREATE TABLE IF NOT EXISTS bronze.rac_alergia (
    id                  bigserial   PRIMARY KEY,
    atendimento_id      bigint      NOT NULL REFERENCES bronze.rac_atendimento(id) ON DELETE CASCADE,
    fhir_id             text        UNIQUE NOT NULL,
    substancia_system   text,
    substancia_code     text,
    substancia_display  text,
    tipo                text,
    categoria           text,
    criticidade         text,
    status_clinical     text,
    raw_json            jsonb,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_rac_alergia_atend ON bronze.rac_alergia (atendimento_id);

-- =============================================================================
-- 7. CMD — Conjunto Mínimo de Dados (Contato Assistencial)
-- Estrutura análoga ao RAC; mantida separada por modelo distinto na RNDS
-- =============================================================================
CREATE TABLE IF NOT EXISTS bronze.cmd_contato (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,
    manifest_id         bigint      NOT NULL REFERENCES bronze.rnds_s3_manifest(id),
    status              text,
    data_documento      timestamptz,
    modalidade_assistencial text,
    modalidade_display  text,
    paciente_id         bigint      REFERENCES bronze.br_paciente(id),
    cns_paciente        text,
    estabelecimento_id  bigint      REFERENCES bronze.br_estabelecimento(id),
    cd_cnes             text,
    data_inicio         timestamptz,
    data_fim            timestamptz,
    cid_principal       text,
    cid_principal_display text,
    fhir_profile        text,
    raw_json            jsonb,
    data_arquivo        date,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_cmd_cns  ON bronze.cmd_contato (cns_paciente);
CREATE INDEX IF NOT EXISTS idx_cmd_data ON bronze.cmd_contato (data_arquivo);

-- =============================================================================
-- 8. RA — Registro de Atendimento (modelo simplificado)
-- =============================================================================
CREATE TABLE IF NOT EXISTS bronze.ra_atendimento (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,
    manifest_id         bigint      NOT NULL REFERENCES bronze.rnds_s3_manifest(id),
    status              text,
    data_atendimento    timestamptz,
    tipo_atendimento    text,
    cns_paciente        text,
    cd_cnes             text,
    cid_code            text,
    fhir_profile        text,
    raw_json            jsonb,
    data_arquivo        date,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_ra_cns  ON bronze.ra_atendimento (cns_paciente);
CREATE INDEX IF NOT EXISTS idx_ra_data ON bronze.ra_atendimento (data_arquivo);

-- =============================================================================
-- 9. RIRA — Regulação e Internação
-- =============================================================================
CREATE TABLE IF NOT EXISTS bronze.rira_internacao (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,
    manifest_id         bigint      NOT NULL REFERENCES bronze.rnds_s3_manifest(id),
    status              text        NOT NULL,
    classe_internacao   text,
    tipo_internacao     text,
    modalidade_internacao text,
    paciente_id         bigint      REFERENCES bronze.br_paciente(id),
    cns_paciente        text,
    estabelecimento_id  bigint      REFERENCES bronze.br_estabelecimento(id),
    cd_cnes_internador  text,
    cd_cnes_solicitante text,
    tipo_leito          text,
    especialidade       text,
    cd_cbo_especialidade text,
    cid_principal       text,
    cid_principal_display text,
    cid_secundario      text,
    nr_solicitacao_regulacao text,
    prioridade_regulacao text,
    status_regulacao    text,
    data_solicitacao    timestamptz,
    data_internacao     timestamptz,
    data_alta           timestamptz,
    dias_internacao     int,
    nr_aih              text,
    fhir_profile        text,
    bundle_id           text,
    raw_json            jsonb,
    data_arquivo        date,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_rira_cns  ON bronze.rira_internacao (cns_paciente);
CREATE INDEX IF NOT EXISTS idx_rira_cnes ON bronze.rira_internacao (cd_cnes_internador);
CREATE INDEX IF NOT EXISTS idx_rira_cid  ON bronze.rira_internacao (cid_principal);
CREATE INDEX IF NOT EXISTS idx_rira_data ON bronze.rira_internacao (data_internacao);

CREATE TABLE IF NOT EXISTS bronze.rira_procedimento (
    id                  bigserial   PRIMARY KEY,
    internacao_id       bigint      NOT NULL REFERENCES bronze.rira_internacao(id) ON DELETE CASCADE,
    fhir_id             text        UNIQUE NOT NULL,
    procedimento_system text,
    procedimento_code   text,
    procedimento_display text,
    quantidade          int,
    data_procedimento   timestamptz,
    raw_json            jsonb,
    created_at          timestamptz NOT NULL DEFAULT now()
);

-- =============================================================================
-- 10. REL — Exame Laboratorial
-- =============================================================================
CREATE TABLE IF NOT EXISTS bronze.rel_exame (
    id                  bigserial   PRIMARY KEY,
    fhir_id             text        UNIQUE NOT NULL,
    manifest_id         bigint      NOT NULL REFERENCES bronze.rnds_s3_manifest(id),
    status              text        NOT NULL,
    exame_system        text,
    exame_code          text,
    exame_display       text,
    categoria           text,
    paciente_id         bigint      REFERENCES bronze.br_paciente(id),
    cns_paciente        text,
    estabelecimento_id  bigint      REFERENCES bronze.br_estabelecimento(id),
    cd_cnes             text,
    profissional_id     bigint      REFERENCES bronze.br_profissional(id),
    encounter_ref       text,
    data_solicitacao    timestamptz,
    data_coleta         timestamptz,
    data_resultado      timestamptz,
    data_efetiva        timestamptz,
    conclusao           text,
    interpretacao       text,
    fhir_profile        text,
    bundle_id           text,
    raw_json            jsonb,
    data_arquivo        date,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_rel_cns   ON bronze.rel_exame (cns_paciente);
CREATE INDEX IF NOT EXISTS idx_rel_loinc ON bronze.rel_exame (exame_code);
CREATE INDEX IF NOT EXISTS idx_rel_data  ON bronze.rel_exame (data_resultado);
CREATE INDEX IF NOT EXISTS idx_rel_darq  ON bronze.rel_exame (data_arquivo);

CREATE TABLE IF NOT EXISTS bronze.rel_resultado (
    id                  bigserial   PRIMARY KEY,
    exame_id            bigint      NOT NULL REFERENCES bronze.rel_exame(id) ON DELETE CASCADE,
    fhir_id             text        UNIQUE NOT NULL,
    analito_system      text,
    analito_code        text,
    analito_display     text,
    valor_quantidade    numeric(18,6),
    valor_unidade       text,
    valor_texto         text,
    valor_codigo        text,
    valor_codigo_display text,
    ref_baixo           numeric(18,6),
    ref_alto            numeric(18,6),
    ref_unidade         text,
    interpretacao       text,
    status              text,
    raw_json            jsonb,
    created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_rel_res_exame ON bronze.rel_resultado (exame_id);
CREATE INDEX IF NOT EXISTS idx_rel_res_loinc ON bronze.rel_resultado (analito_code);

-- =============================================================================
-- 11. DIMENSÕES DE ENRIQUECIMENTO
-- (preenchidas pela DAG 04 — fontes detalhadas nos comentários)
-- =============================================================================

-- CATMAT × RENAME
-- Fonte primária: rename.saude.gov.br (download CSV/XLSX — DAF/MS)
-- Fonte complementar: API SIASG/ComprasNet (comprasnet.gov.br)
-- DAG 04 task: carregar_catmat_rename()
CREATE TABLE IF NOT EXISTS bronze.dim_catmat_rename (
    id                      serial  PRIMARY KEY,
    medication_code         text    NOT NULL,   -- código CATMAT (7 dígitos)
    medication_system       text    NOT NULL DEFAULT 'CATMAT',
    nm_medicamento          text,
    ds_apresentacao         text,
    forma_farmaceutica      text,
    concentracao            text,
    via_administracao       text,
    grupo_terapeutico       text,
    subgrupo_terapeutico    text,
    principio_ativo         text,
    padronizado_rename      boolean NOT NULL DEFAULT false,
    componente_af           text,
    grupo_rename            text,
    cd_anvisa               text,
    registro_anvisa         text,
    vigente                 boolean NOT NULL DEFAULT true,
    dt_inclusao_rename      date,
    dt_exclusao_rename      date,
    fonte_carga             text DEFAULT 'rename.saude.gov.br + SIASG',
    updated_at              timestamptz NOT NULL DEFAULT now(),
    UNIQUE (medication_code, medication_system)
);

COMMENT ON TABLE bronze.dim_catmat_rename IS
    'Catálogo CATMAT com classificação RENAME. '
    'Fonte: rename.saude.gov.br (portal DAF/MS) — download CSV mensal. '
    'Complemento: API SIASG/ComprasNet para descrição e forma farmacêutica. '
    'Atualização: mensal via DAG 04 (task carregar_catmat_rename).';

CREATE INDEX IF NOT EXISTS idx_dim_catmat_code
    ON bronze.dim_catmat_rename (medication_code);
CREATE INDEX IF NOT EXISTS idx_dim_catmat_rename_flag
    ON bronze.dim_catmat_rename (padronizado_rename, componente_af);

-- CNES — Estabelecimentos de Saúde
-- Fonte: FTP DATASUS cnes.datasus.gov.br/Base_de_dados/ (arquivo DBF mensal)
-- Conversão: DBF → CSV com biblioteca dbfread (Python)
-- DAG 04 task: carregar_cnes()
CREATE TABLE IF NOT EXISTS bronze.dim_cnes (
    id                      serial  PRIMARY KEY,
    cd_cnes                 text    UNIQUE NOT NULL,
    cnpj                    text,
    nm_estabelecimento      text,
    nm_fantasia             text,
    tp_estabelecimento      text,
    tp_estabelecimento_ds   text,
    natureza_juridica       text,
    esfera_adm              text,
    cd_municipio_ibge       text,
    nm_municipio            text,
    uf                      char(2),
    regiao_saude            text,
    macrorregiao            text,
    logradouro              text,
    nr_logradouro           text,
    cep                     char(8),
    latitude                numeric(10,7),
    longitude               numeric(10,7),
    telefone                text,
    vigente                 boolean NOT NULL DEFAULT true,
    fonte_carga             text DEFAULT 'FTP DATASUS cnes.datasus.gov.br',
    competencia_referencia  char(7),
    updated_at              timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE bronze.dim_cnes IS
    'Cadastro Nacional de Estabelecimentos de Saúde. '
    'Fonte: FTP DATASUS — ftp://cnes.datasus.gov.br/Base_de_dados/ '
    'Arquivo DBF mensal (ex: STRJ2405.dbf). Converter com dbfread em Python. '
    'Atualização: mensal via DAG 04 (task carregar_cnes).';

CREATE INDEX IF NOT EXISTS idx_dim_cnes_municipio ON bronze.dim_cnes (cd_municipio_ibge);
CREATE INDEX IF NOT EXISTS idx_dim_cnes_uf        ON bronze.dim_cnes (uf);

-- Municípios IBGE + PDR-TO
CREATE TABLE IF NOT EXISTS bronze.dim_municipios_ibge (
    id                  serial  PRIMARY KEY,
    cd_municipio_ibge   text    UNIQUE NOT NULL,
    nm_municipio        text    NOT NULL,
    uf                  char(2) NOT NULL,
    nm_uf               text,
    cd_regiao_ibge      char(1),
    nm_regiao_ibge      text,
    nm_regiao_saude     text,
    cd_regiao_saude     text,
    nm_macrorregiao_saude text,
    populacao_estimada  int,
    ano_estimativa      smallint,
    area_km2            numeric(12,3),
    latitude            numeric(10,7),
    longitude           numeric(10,7),
    fonte_carga         text DEFAULT 'IBGE + PDR-TO/SES-TO',
    updated_at          timestamptz NOT NULL DEFAULT now()
);

-- Calendário
CREATE TABLE IF NOT EXISTS bronze.dim_calendario (
    data_ref            date    PRIMARY KEY,
    ano                 smallint NOT NULL,
    mes                 smallint NOT NULL,
    dia                 smallint NOT NULL,
    dia_semana          smallint NOT NULL,
    nm_dia_semana       text,
    ano_mes             char(7) NOT NULL,
    trimestre           smallint,
    semestre            smallint,
    dia_util            boolean NOT NULL DEFAULT true,
    feriado_nacional    boolean NOT NULL DEFAULT false,
    feriado_estadual_to boolean NOT NULL DEFAULT false,
    nm_feriado          text,
    ultimo_dia_mes      boolean,
    dias_uteis_mes_ate_data int,
    total_dias_uteis_mes    int
);
CREATE INDEX IF NOT EXISTS idx_dim_cal_anomes ON bronze.dim_calendario (ano_mes);

-- =============================================================================
-- 12. VIEW UNIFICADA
-- =============================================================================
CREATE OR REPLACE VIEW bronze.vw_eventos_saude AS
SELECT 'REDFM'   AS tipo_evento, d.id AS evento_id,
       d.cns_paciente, d.cd_cnes_dispensador AS cd_cnes,
       d.data_arquivo, d.data_documento AS data_evento,
       NULL::text AS cid_code,
       im.medication_code AS codigo_principal,
       im.medication_display AS descricao_principal
FROM bronze.redfm_dispensacao d
LEFT JOIN bronze.redfm_item_medicamento im ON im.dispensacao_id = d.id

UNION ALL
SELECT 'REPM', p.id, p.cns_paciente, p.cd_cnes, p.data_arquivo,
       p.data_prescricao, p.cid_code, p.medication_code, p.medication_display
FROM bronze.repm_prescricao p

UNION ALL
SELECT 'RPM', p.id, p.cns_paciente, p.cd_cnes, p.data_arquivo,
       p.data_prescricao, p.cid_code, p.medication_code, p.medication_display
FROM bronze.rpm_prescricao p

UNION ALL
SELECT 'RIA', r.id, r.cns_paciente, r.cd_cnes, r.data_arquivo,
       r.data_aplicacao, NULL, r.vacina_code, r.vacina_display
FROM bronze.ria_imunizacao r

UNION ALL
SELECT 'RAC', a.id, a.cns_paciente, a.cd_cnes, a.data_arquivo,
       a.data_inicio_atendimento, d.cid_code, d.cid_code, d.cid_display
FROM bronze.rac_atendimento a
LEFT JOIN bronze.rac_diagnostico d ON d.atendimento_id = a.id

UNION ALL
SELECT 'CMD', c.id, c.cns_paciente, c.cd_cnes, c.data_arquivo,
       c.data_inicio, c.cid_principal, c.cid_principal, c.cid_principal_display
FROM bronze.cmd_contato c

UNION ALL
SELECT 'RA', r.id, r.cns_paciente, r.cd_cnes, r.data_arquivo,
       r.data_atendimento, r.cid_code, r.cid_code, NULL
FROM bronze.ra_atendimento r

UNION ALL
SELECT 'RIRA', i.id, i.cns_paciente, i.cd_cnes_internador, i.data_arquivo,
       i.data_internacao, i.cid_principal, i.cid_principal, i.cid_principal_display
FROM bronze.rira_internacao i

UNION ALL
SELECT 'REL', e.id, e.cns_paciente, e.cd_cnes, e.data_arquivo,
       e.data_resultado, NULL, e.exame_code, e.exame_display
FROM bronze.rel_exame e;

COMMENT ON VIEW bronze.vw_eventos_saude IS
    'Visão unificada de todos os eventos de saúde da RNDS Bronze. '
    'ATENÇÃO: cns_paciente é o CNS bruto. '
    'Para análises, usar a view equivalente na camada Prata (com cns_token pseudonimizado).';

-- =============================================================================
-- 13. GRANTS
-- =============================================================================
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='rnds_reader') THEN
        CREATE ROLE rnds_reader NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='rnds_writer') THEN
        CREATE ROLE rnds_writer NOLOGIN;
    END IF;
END $$;

GRANT USAGE ON SCHEMA bronze TO rnds_reader, rnds_writer;
GRANT SELECT ON ALL TABLES IN SCHEMA bronze TO rnds_reader;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA bronze TO rnds_writer;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA bronze TO rnds_writer;

-- Revogar acesso às colunas CNS/CPF do rnds_reader (Superset usa a view anonimizada)
REVOKE SELECT ON bronze.br_paciente FROM rnds_reader;
GRANT SELECT ON bronze.vw_paciente_anonimizado TO rnds_reader;
REVOKE SELECT ON bronze.br_profissional FROM rnds_reader;

ALTER DEFAULT PRIVILEGES IN SCHEMA bronze GRANT SELECT ON TABLES TO rnds_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA bronze GRANT SELECT, INSERT, UPDATE ON TABLES TO rnds_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA bronze GRANT USAGE, SELECT ON SEQUENCES TO rnds_writer;
