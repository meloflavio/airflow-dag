"""Airflow entrypoint for RNDS DAG 02 v2.

This file is intentionally small: the implementation lives in the `dag/`
package so Airflow only has to import a DAG object here.
"""

from dag.rnds_dag_02_parsing_bronze import rnds_dag_02_parsing_bronze_dag

# Airflow discovers DAG instances exposed as module globals.
dag = rnds_dag_02_parsing_bronze_dag

