# Alteracao pendente: Encounter RAC

Esta pasta nao e importada pelo Airflow. Ela guarda apenas os trechos que
precisam ser copiados depois para ativar o mapeamento de `Encounter`.

Arquivos que precisam mudar:

- `dag/event_parsers.py`: adicionar `parse_encounter`.
- `dag/dispatcher.py`: importar e registrar `"Encounter": parse_encounter`.

Destino no DDL:

- `bronze.rac_atendimento`

Campos mapeados do exemplo `data/Example-RAC.json`:

- `Encounter.id` -> `fhir_id`
- `Encounter.status` -> `status`
- `Encounter.class.code/display` -> `modalidade_assistencial` / `modalidade_display`
- `Encounter.priority.coding[0].code/display` -> `tipo_atendimento` / `tipo_atendimento_display`
- `Encounter.subject.identifier.value` -> paciente minimo / `cns_paciente`
- `Encounter.serviceProvider.identifier.value` -> `cd_cnes`
- `Encounter.period.start/end` -> `data_inicio_atendimento` / `data_fim_atendimento`
