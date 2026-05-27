"""Configuracoes compartilhadas dos DAGs RNDS."""

from __future__ import annotations

import os
from datetime import timedelta

PG_HOST = os.getenv("RNDS_PG_HOST", "host.docker.internal")
PG_PORT = int(os.getenv("RNDS_PG_PORT", "5432"))
PG_DATABASE = os.getenv("RNDS_PG_DATABASE", "bronze")
PG_USER = os.getenv("RNDS_PG_USER", "postgres")
PG_PASSWORD = os.getenv("RNDS_PG_PASSWORD", "")

BATCH_SIZE = int(os.getenv("RNDS_PARSE_BATCH", "100"))
MAX_RETRIES = int(os.getenv("RNDS_MAX_RETRIES", "3"))
EMAIL_ON_FAILURE = os.getenv("RNDS_EMAIL_ON_FAILURE", "0") == "1"

PSEUDONYMIZE = os.getenv("RNDS_PSEUDONYMIZE", "0") == "1"
PSEUDO_SALT = os.getenv("RNDS_PSEUDO_SALT", "")

DAG_DEFAULT_ARGS = {
    "retries": 1,
    "retry_delay": timedelta(minutes=15),
    "owner": "stic-ses-to",
    "email_on_failure": EMAIL_ON_FAILURE,
    "email": ["dados-saude@saude.to.gov.br"] if EMAIL_ON_FAILURE else [],
}

if PSEUDONYMIZE and not PSEUDO_SALT:
    raise RuntimeError(
        "RNDS_PSEUDONYMIZE=1 requer RNDS_PSEUDO_SALT definido. "
        "Gere um sal com: openssl rand -hex 32."
    )

