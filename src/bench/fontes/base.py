"""Contrato das fontes de dados.

PONTO DE EXTENSAO PARA SQL (nao implementado): uma FonteSQL deve herdar de Fonte e
implementar `ler_polars` (por exemplo com `pl.read_database(...).lazy()`), `sql_duckdb`
(uma relacao consultavel, via ATTACH da base) e `conferir` (conexao e colunas).
Cenarios e motores so conhecem este contrato e nao precisam mudar.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from bench.erros import ErroConfig
from bench.tipos import Esquema

if TYPE_CHECKING:
    import polars as pl


@dataclass(frozen=True)
class Fonte(ABC):
    arquivos: tuple[Path, ...]
    esquema: Esquema

    @abstractmethod
    def ler_polars(self) -> "pl.LazyFrame":
        """Plano lazy de leitura com o esquema explicito."""

    @abstractmethod
    def sql_duckdb(self) -> str:
        """Expressao que pode aparecer depois de FROM."""

    @abstractmethod
    def colunas_do_arquivo(self, arquivo: Path) -> list[str]:
        """Nomes das colunas presentes no arquivo (usado fora da medicao)."""

    def conferir(self) -> None:
        """Garante que os arquivos existem e tem exatamente as colunas declaradas."""
        esperadas = list(self.esquema)
        for arquivo in self.arquivos:
            if not arquivo.is_file():
                raise ErroConfig(f"Arquivo de entrada nao encontrado: {arquivo}")
            achadas = self.colunas_do_arquivo(arquivo)
            if achadas != esperadas:
                diferenca = sorted(set(achadas) ^ set(esperadas)) or ["(ordem diferente)"]
                raise ErroConfig(
                    f"Colunas de {arquivo.name} diferem do esquema declarado: {diferenca[:8]}"
                )
