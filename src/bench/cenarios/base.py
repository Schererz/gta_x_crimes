"""Contrato de um cenario: a mesma transformacao escrita para Polars e para DuckDB.

Os modulos de cenario nao podem importar Polars nem DuckDB no topo: o processo filho
so deve carregar a biblioteca do motor que esta medindo.
"""

from abc import ABC, abstractmethod
from collections.abc import Mapping
from typing import TYPE_CHECKING, ClassVar

from bench.fontes.base import Fonte
from bench.tipos import Esquema

if TYPE_CHECKING:
    import polars as pl


class Cenario(ABC):
    nome: ClassVar[str]
    chaves: ClassVar[tuple[str, ...]]
    """Colunas que identificam uma linha da saida; usadas para comparar motores."""

    @property
    @abstractmethod
    def esquema_saida(self) -> Esquema:
        """Colunas e tipos que todos os motores devem produzir."""

    @abstractmethod
    def plano_polars(self, fontes: Mapping[str, Fonte]) -> "pl.LazyFrame": ...

    @abstractmethod
    def consulta_duckdb(self, fontes: Mapping[str, Fonte]) -> str: ...
