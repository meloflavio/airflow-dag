# DAG 02 - Parsing Bronze RNDS

Esta pasta decompõe o antigo `dag2.py` em módulos pequenos.

## Mapa dos arquivos

- `rnds_dag_02_parsing_bronze.py`: definição Airflow, tasks e dependências.
- `dispatcher.py`: abre cada arquivo do manifest e chama o parser por `resourceType`.
- `event_parsers.py`: parsers dos eventos FHIR para tabelas Bronze.
- `shared_resources.py`: upserts de `Patient`, `Organization` e `Practitioner`.
- `fhir_utils.py`: leitura JSON/JSON.GZ, Bundle FHIR, navegação segura e `coding`.
- `db.py`: conexão e funções simples de PostgreSQL.
- `config.py`: variáveis de ambiente, defaults e política de pseudonimização.

## Alinhamento com o DDL v2

- A coluna de data de partição usada nos inserts é `data_arquivo`.
- CNS é gravado na coluna `cns` das entidades compartilhadas e em `cns_paciente` nos eventos.
- Os exemplos RIA e RIRA usam bastante `identifier` em vez de `reference`; os helpers resolvem ambos os formatos.
- Em RIRA, alguns exemplos têm `Composition` sem `id`; nesses casos o parser usa o `Bundle.id` como `fhir_id`.
