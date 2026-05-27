"""Alteracoes pendentes para adicionar parser de Encounter.

Copiar este trecho para `dag/event_parsers.py`, preferencialmente depois de
`parse_composition` e antes de `parse_diagnostic_report`.
"""


def parse_encounter(_pg, res: dict, manifest_id: int, data_arquivo: str) -> None:
    """RAC: Encounter -> complementa bronze.rac_atendimento."""
    fhir_id = res.get("id")
    if not fhir_id:
        return

    paciente_id, cns_paciente = _paciente_por_subject(res.get("subject"), manifest_id)
    estabelecimento_id, cd_cnes = _estabelecimento_por_actor(res.get("serviceProvider"))
    profissional_id = _profissional_por_ref(safe(res, "participant", 0, "individual", "reference"))

    modalidade_assistencial = safe(res, "class", "code")
    modalidade_display = safe(res, "class", "display")
    tipo_atendimento = safe(res, "priority", "coding", 0, "code")
    tipo_atendimento_display = safe(res, "priority", "coding", 0, "display")
    data_inicio = safe(res, "period", "start")
    data_fim = safe(res, "period", "end")

    pg_execute(
        """
        INSERT INTO bronze.rac_atendimento
            (fhir_id, manifest_id, status,
             modalidade_assistencial, modalidade_display,
             tipo_atendimento, tipo_atendimento_display,
             paciente_id, cns_paciente,
             estabelecimento_id, cd_cnes, profissional_id,
             data_inicio_atendimento, data_fim_atendimento,
             fhir_profile, raw_json, data_arquivo)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s)
        ON CONFLICT (fhir_id) DO UPDATE SET
            status = EXCLUDED.status,
            modalidade_assistencial = COALESCE(EXCLUDED.modalidade_assistencial, bronze.rac_atendimento.modalidade_assistencial),
            modalidade_display = COALESCE(EXCLUDED.modalidade_display, bronze.rac_atendimento.modalidade_display),
            tipo_atendimento = COALESCE(EXCLUDED.tipo_atendimento, bronze.rac_atendimento.tipo_atendimento),
            tipo_atendimento_display = COALESCE(EXCLUDED.tipo_atendimento_display, bronze.rac_atendimento.tipo_atendimento_display),
            paciente_id = COALESCE(EXCLUDED.paciente_id, bronze.rac_atendimento.paciente_id),
            cns_paciente = COALESCE(EXCLUDED.cns_paciente, bronze.rac_atendimento.cns_paciente),
            estabelecimento_id = COALESCE(EXCLUDED.estabelecimento_id, bronze.rac_atendimento.estabelecimento_id),
            cd_cnes = COALESCE(EXCLUDED.cd_cnes, bronze.rac_atendimento.cd_cnes),
            profissional_id = COALESCE(EXCLUDED.profissional_id, bronze.rac_atendimento.profissional_id),
            data_inicio_atendimento = COALESCE(EXCLUDED.data_inicio_atendimento, bronze.rac_atendimento.data_inicio_atendimento),
            data_fim_atendimento = COALESCE(EXCLUDED.data_fim_atendimento, bronze.rac_atendimento.data_fim_atendimento),
            fhir_profile = COALESCE(EXCLUDED.fhir_profile, bronze.rac_atendimento.fhir_profile),
            raw_json = EXCLUDED.raw_json
        """,
        (
            fhir_id,
            manifest_id,
            res.get("status"),
            modalidade_assistencial,
            modalidade_display,
            tipo_atendimento,
            tipo_atendimento_display,
            paciente_id,
            cns_paciente,
            estabelecimento_id,
            cd_cnes,
            profissional_id,
            data_inicio,
            data_fim,
            safe(res, "meta", "profile", 0),
            json.dumps(strip_runtime_fields(res)),
            data_arquivo,
        ),
    )

