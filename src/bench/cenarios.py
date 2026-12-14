"""O QUE fazer com os dados. Cada cenario e escrito duas vezes: Polars e SQL.

Para um assunto novo, crie uma classe aqui e registre em CENARIOS.
`trabalho` e um dicionario com os arquivos, anos e tipos da medicao.
"""

from abc import ABC, abstractmethod
from typing import ClassVar

CRIMES = [
    "actual_index_total",
    "actual_index_violent",
    "actual_index_property",
    "actual_murder",
    "actual_robbery_total",
    "actual_assault_total",
    "actual_burglary_total",
    "actual_motor_vehicle_theft_total",
    "actual_theft_total",
]
TIPOS_SQL = {"String": "VARCHAR", "Float64": "DOUBLE", "Int64": "BIGINT"}


def texto_sql(valor: str) -> str:
    return "'" + str(valor).replace("'", "''") + "'"


def ler_polars(trabalho: dict):
    import polars as pl

    if trabalho["entrada"] == "parquet":
        return pl.scan_parquet(trabalho["crimes"])
    esquema = {coluna: getattr(pl, tipo) for coluna, tipo in trabalho["esquema"].items()}
    return pl.scan_csv(trabalho["crimes"], schema=esquema, null_values=["NA", ""])


def ler_sql(trabalho: dict) -> str:
    arquivos = "[" + ", ".join(texto_sql(a) for a in trabalho["crimes"]) + "]"
    if trabalho["entrada"] == "parquet":
        return f"read_parquet({arquivos})"
    colunas = ", ".join(f"{texto_sql(c)}: '{TIPOS_SQL[t]}'" for c, t in trabalho["esquema"].items())
    return (
        f"read_csv({arquivos}, header=true, auto_detect=false, delim=',', quote='\"', "
        f"escape='\"', nullstr=['NA', ''], columns={{{colunas}}})"
    )


class Cenario(ABC):
    chaves: ClassVar[list[str]]  # identificam uma linha; usadas para conferir os resultados

    @abstractmethod
    def polars(self, trabalho: dict):
        """Devolve um LazyFrame."""

    @abstractmethod
    def sql(self, trabalho: dict) -> str:
        """Devolve um SELECT do DuckDB."""


class Conversao(Cenario):
    """Le e grava todas as colunas, sem transformar."""

    chaves: ClassVar = ["ori", "date"]

    def polars(self, trabalho):
        return ler_polars(trabalho)

    def sql(self, trabalho):
        return f"SELECT * FROM {ler_sql(trabalho)}"


class Agregacao(Cenario):
    """Soma os crimes por mes e estado."""

    chaves: ClassVar = ["date", "state_abb"]

    def polars(self, trabalho):
        import polars as pl

        return (
            ler_polars(trabalho)
            .filter(
                pl.col("state_abb").is_not_null()
                & ~pl.col("state_abb").is_in(trabalho["estados_excluidos"])
                & pl.col("year").cast(pl.Int64).is_in(trabalho["anos"])
            )
            .group_by("date", "state_abb")
            .agg(
                pl.col("state").str.to_lowercase().min(),
                *[pl.col(c).sum().cast(pl.Int64) for c in CRIMES],
            )
        )

    def sql(self, trabalho):
        somas = ", ".join(f"CAST(coalesce(sum({c}), 0) AS BIGINT) AS {c}" for c in CRIMES)
        excluidos = ", ".join(texto_sql(e) for e in trabalho["estados_excluidos"]) or "''"
        anos = ", ".join(str(int(a)) for a in trabalho["anos"])
        return (
            f"SELECT date, state_abb, min(lower(state)) AS state, {somas} "
            f"FROM {ler_sql(trabalho)} "
            f"WHERE state_abb IS NOT NULL AND state_abb NOT IN ({excluidos}) "
            f"AND CAST(year AS BIGINT) IN ({anos}) "
            "GROUP BY date, state_abb"
        )


class Cruzamento(Agregacao):
    """Agregacao + interesse por "GTA V" no mes e no estado."""

    def polars(self, trabalho):
        import polars as pl

        def trends(arquivo, chave, nome):
            lido = pl.scan_csv(arquivo, infer_schema=False)
            valor = pl.col("GTA V").str.replace("<1", "0.5", literal=True).cast(pl.Float64)
            return lido.select(chave, valor.alias(nome))

        mes = pl.col("Time").str.slice(0, 7).alias("ano_mes")
        estado = pl.col("Region").str.to_lowercase().alias("state")
        mensal = trends(trabalho["trends_mensal"], mes, "interesse_mes")
        estados = trends(trabalho["trends_estados"], estado, "interesse_estado")
        return (
            super()
            .polars(trabalho)
            .with_columns(pl.col("date").str.slice(0, 7).alias("ano_mes"))
            .join(mensal, on="ano_mes", how="left")
            .join(estados, on="state", how="left")
            .drop("ano_mes")
        )

    def sql(self, trabalho):
        def trends(arquivo):
            return f"read_csv({texto_sql(arquivo)}, header=true, all_varchar=true)"

        valor = "CAST(replace(\"GTA V\", '<1', '0.5') AS DOUBLE)"
        return (
            f"WITH crimes AS ({super().sql(trabalho)}), "
            f'mensal AS (SELECT substr("Time", 1, 7) AS ano_mes, {valor} AS interesse_mes '
            f"FROM {trends(trabalho['trends_mensal'])}), "
            f'estados AS (SELECT lower("Region") AS state, {valor} AS interesse_estado '
            f"FROM {trends(trabalho['trends_estados'])}) "
            "SELECT c.*, m.interesse_mes, e.interesse_estado FROM crimes c "
            "LEFT JOIN mensal m ON substr(c.date, 1, 7) = m.ano_mes "
            "LEFT JOIN estados e ON c.state = e.state"
        )


CENARIOS = {"agregacao": Agregacao(), "conversao": Conversao(), "cruzamento": Cruzamento()}
