"""Acesso pequeno e explicito ao PostgreSQL usado pelo DAG 02."""

from __future__ import annotations

from contextlib import contextmanager

import psycopg2

from dag.config import PG_DATABASE, PG_HOST, PG_PASSWORD, PG_PORT, PG_USER


@contextmanager
def pg_connection():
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


def pg_fetchall(query: str, parameters: tuple | None = None) -> list[tuple]:
    with pg_connection() as conn, conn.cursor() as cur:
        cur.execute(query, parameters or ())
        return cur.fetchall()


def pg_fetchone(query: str, parameters: tuple | None = None) -> tuple | None:
    with pg_connection() as conn, conn.cursor() as cur:
        cur.execute(query, parameters or ())
        return cur.fetchone()


def pg_execute(query: str, parameters: tuple | None = None) -> None:
    with pg_connection() as conn, conn.cursor() as cur:
        cur.execute(query, parameters or ())

