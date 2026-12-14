"""Tipos logicos, comuns aos motores, para declarar esquemas de entrada e saida."""

from enum import StrEnum


class Tipo(StrEnum):
    TEXTO = "texto"
    INTEIRO = "inteiro"
    DECIMAL = "decimal"


Esquema = dict[str, Tipo]
"""Coluna -> tipo, na ordem das colunas."""

_DUCKDB = {Tipo.TEXTO: "VARCHAR", Tipo.INTEIRO: "BIGINT", Tipo.DECIMAL: "DOUBLE"}


def esquema_polars(esquema: Esquema) -> dict:
    import polars as pl

    tipos = {Tipo.TEXTO: pl.String, Tipo.INTEIRO: pl.Int64, Tipo.DECIMAL: pl.Float64}
    return {coluna: tipos[tipo] for coluna, tipo in esquema.items()}


def esquema_duckdb(esquema: Esquema) -> dict[str, str]:
    return {coluna: _DUCKDB[tipo] for coluna, tipo in esquema.items()}


def literal_sql(texto: str) -> str:
    """Texto entre aspas simples, seguro para interpolar em SQL."""
    return "'" + str(texto).replace("'", "''") + "'"


def identificador_sql(nome: str) -> str:
    return '"' + nome.replace('"', '""') + '"'
