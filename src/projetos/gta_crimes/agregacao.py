"""Cenario agregacao: crimes por data e estado."""

from collections.abc import Mapping

from bench.cenarios.base import Cenario
from bench.fontes.base import Fonte
from bench.tipos import Esquema, Tipo, literal_sql

COLUNAS_CRIME = (
    "actual_index_total",
    "actual_index_violent",
    "actual_index_property",
    "actual_murder",
    "actual_robbery_total",
    "actual_assault_total",
    "actual_burglary_total",
    "actual_motor_vehicle_theft_total",
    "actual_theft_total",
)

ESQUEMA_AGREGADO: Esquema = {
    "date": Tipo.TEXTO,
    "year": Tipo.INTEIRO,
    "month": Tipo.TEXTO,
    "state_abb": Tipo.TEXTO,
    "state": Tipo.TEXTO,
    "qtd_linhas": Tipo.INTEIRO,
    "qtd_agencias_month_missing_0": Tipo.INTEIRO,
    **{coluna: Tipo.INTEIRO for coluna in COLUNAS_CRIME},
}


class Agregacao(Cenario):
    """Linhas sem sigla de estado ou de estados excluidos ficam de fora.

    Contagens ausentes entram na soma como zero.
    """

    nome = "agregacao"
    chaves = ("date", "state_abb")

    def __init__(self, anos: tuple[int, ...], estados_excluidos: tuple[str, ...]) -> None:
        self.anos = anos
        self.estados_excluidos = estados_excluidos

    @property
    def esquema_saida(self) -> Esquema:
        return ESQUEMA_AGREGADO

    def agregar_polars(self, fontes: Mapping[str, Fonte]):
        """Agregacao sem ordenacao, reaproveitada pelo cruzamento."""
        import polars as pl

        return (
            fontes["crimes"]
            .ler_polars()
            .with_columns(pl.col("state_abb").str.strip_chars().str.to_uppercase())
            .filter(
                pl.col("state_abb").is_not_null()
                & (pl.col("state_abb") != "")
                & ~pl.col("state_abb").is_in(list(self.estados_excluidos))
                & pl.col("year").is_in([float(a) for a in self.anos])
            )
            .group_by("date", "year", "month", "state_abb")
            .agg(
                pl.col("state").str.to_lowercase().min(),
                pl.len().cast(pl.Int64).alias("qtd_linhas"),
                (pl.col("month_missing") == 0)
                .sum()
                .cast(pl.Int64)
                .alias("qtd_agencias_month_missing_0"),
                *[pl.col(c).sum().cast(pl.Int64) for c in COLUNAS_CRIME],
            )
            .with_columns(pl.col("year").cast(pl.Int64))
            .select(list(ESQUEMA_AGREGADO))
        )

    def agregar_sql(self, fontes: Mapping[str, Fonte]) -> str:
        somas = ", ".join(f"CAST(coalesce(sum({c}), 0) AS BIGINT) AS {c}" for c in COLUNAS_CRIME)
        anos = ", ".join(str(a) for a in self.anos)
        excluidos = ", ".join(literal_sql(s) for s in self.estados_excluidos)
        # NOT IN (NULL) nunca e verdadeiro: sem estados excluidos, o filtro some.
        filtro_estados = f"AND state_abb NOT IN ({excluidos}) " if excluidos else ""
        colunas = ", ".join(("date", "year", "month", "state", "month_missing", *COLUNAS_CRIME))
        base = (
            f"SELECT {colunas}, upper(trim(state_abb)) AS state_abb "
            f"FROM {fontes['crimes'].sql_duckdb()}"
        )
        return (
            "SELECT date, CAST(year AS BIGINT) AS year, month, state_abb, "
            "min(lower(state)) AS state, count(*) AS qtd_linhas, "
            "count(*) FILTER (WHERE month_missing = 0) AS qtd_agencias_month_missing_0, "
            f"{somas} "
            f"FROM ({base}) "
            "WHERE state_abb IS NOT NULL AND state_abb <> '' "
            f"{filtro_estados}AND year IN ({anos}) "
            "GROUP BY date, year, month, state_abb"
        )

    def plano_polars(self, fontes: Mapping[str, Fonte]):
        return self.agregar_polars(fontes).sort("date", "state_abb")

    def consulta_duckdb(self, fontes: Mapping[str, Fonte]) -> str:
        return f"{self.agregar_sql(fontes)} ORDER BY date, state_abb"
