"""Conversao de formato: le e grava todas as colunas de uma fonte."""

from collections.abc import Mapping

from bench.cenarios.base import Cenario
from bench.fontes.base import Fonte
from bench.tipos import Esquema


class Conversao(Cenario):
    nome = "conversao"

    def __init__(self, fonte: str, esquema: Esquema, chaves: tuple[str, ...]) -> None:
        self.fonte = fonte
        self._esquema = esquema
        self.chaves = chaves

    @property
    def esquema_saida(self) -> Esquema:
        return self._esquema

    def plano_polars(self, fontes: Mapping[str, Fonte]):
        return fontes[self.fonte].ler_polars()

    def consulta_duckdb(self, fontes: Mapping[str, Fonte]) -> str:
        return f"SELECT * FROM {fontes[self.fonte].sql_duckdb()}"
