"""Cenario cruzamento: crimes agregados + interesse de busca (Google Trends).

Regras:
- interesse mensal: cruzado pelo mes (AAAA-MM) da data do crime;
- interesse por estado: um unico valor por estado para o periodo inteiro, repetido
  em todos os meses (nao permite antes/depois por estado);
- "<1" vale 0.5; valor ausente fica nulo (nao vira zero).
"""

from collections.abc import Mapping
from dataclasses import dataclass

from bench.cenarios.base import Cenario
from bench.fontes.base import Fonte
from bench.tipos import Esquema, Tipo, identificador_sql
from projetos.gta_crimes.agregacao import ESQUEMA_AGREGADO, Agregacao

ESQUEMA_CRUZADO: Esquema = {
    **ESQUEMA_AGREGADO,
    "gta_interesse_mes": Tipo.DECIMAL,
    "gta_interesse_estado": Tipo.DECIMAL,
}


@dataclass(frozen=True)
class ColunasTrends:
    """Nomes das colunas de um CSV do Trends, vindos do YAML."""

    chave: str  # data (mensal) ou nome da regiao (estados)
    valor: str


def _indice_polars(coluna: str):
    import polars as pl

    texto = pl.col(coluna).str.strip_chars()
    return pl.when(texto == "<1").then(0.5).otherwise(texto.cast(pl.Float64, strict=False))


def _indice_sql(coluna: str) -> str:
    texto = f"trim({identificador_sql(coluna)})"
    return f"CASE WHEN {texto} = '<1' THEN 0.5 ELSE TRY_CAST({texto} AS DOUBLE) END"


class Cruzamento(Cenario):
    """Usa as fontes "crimes", "trends_mensal" e "trends_estados"."""

    nome = "cruzamento"
    chaves = ("date", "state_abb")

    def __init__(self, agregacao: Agregacao, mensal: ColunasTrends, estados: ColunasTrends) -> None:
        self.agregacao = agregacao
        self.mensal = mensal
        self.estados = estados

    @property
    def esquema_saida(self) -> Esquema:
        return ESQUEMA_CRUZADO

    def mensal_polars(self, fontes: Mapping[str, Fonte]):
        import polars as pl

        return (
            fontes["trends_mensal"]
            .ler_polars()
            .select(
                pl.col(self.mensal.chave).str.strip_chars().str.slice(0, 7).alias("ano_mes"),
                _indice_polars(self.mensal.valor).alias("gta_interesse_mes"),
            )
        )

    def estados_polars(self, fontes: Mapping[str, Fonte]):
        import polars as pl

        return (
            fontes["trends_estados"]
            .ler_polars()
            .select(
                pl.col(self.estados.chave).str.strip_chars().str.to_lowercase().alias("state"),
                _indice_polars(self.estados.valor).alias("gta_interesse_estado"),
            )
        )

    def plano_polars(self, fontes: Mapping[str, Fonte]):
        import polars as pl

        return (
            self.agregacao.agregar_polars(fontes)
            .with_columns(pl.col("date").str.slice(0, 7).alias("ano_mes"))
            .join(self.mensal_polars(fontes), on="ano_mes", how="left")
            .join(self.estados_polars(fontes), on="state", how="left")
            .select(list(ESQUEMA_CRUZADO))
            .sort("date", "state_abb")
        )

    def consulta_duckdb(self, fontes: Mapping[str, Fonte]) -> str:
        mensal = (
            f"SELECT substr(trim({identificador_sql(self.mensal.chave)}), 1, 7) AS ano_mes, "
            f"{_indice_sql(self.mensal.valor)} AS gta_interesse_mes "
            f"FROM {fontes['trends_mensal'].sql_duckdb()}"
        )
        estados = (
            f"SELECT lower(trim({identificador_sql(self.estados.chave)})) AS state, "
            f"{_indice_sql(self.estados.valor)} AS gta_interesse_estado "
            f"FROM {fontes['trends_estados'].sql_duckdb()}"
        )
        colunas = ", ".join(f"c.{c}" for c in ESQUEMA_AGREGADO)
        return (
            f"WITH crimes AS ({self.agregacao.agregar_sql(fontes)}), "
            f"mensal AS ({mensal}), estados AS ({estados}) "
            f"SELECT {colunas}, m.gta_interesse_mes, e.gta_interesse_estado "
            "FROM crimes c "
            "LEFT JOIN mensal m ON substr(c.date, 1, 7) = m.ano_mes "
            "LEFT JOIN estados e ON c.state = e.state "
            "ORDER BY c.date, c.state_abb"
        )
