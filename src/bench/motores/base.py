"""Contrato dos motores. Cada processo filho usa um motor uma unica vez."""

from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar

from bench.cenarios.base import Cenario
from bench.fontes.base import Fonte


@dataclass(frozen=True)
class OpcoesParquet:
    """Opcoes de escrita aplicadas igualmente a todos os motores."""

    compressao: str = "zstd"
    nivel: int = 3
    linhas_por_grupo: int = 122_880


class Motor(ABC):
    nome: ClassVar[str]

    def __init__(self, threads: int, parquet: OpcoesParquet) -> None:
        self.threads = threads
        self.parquet = parquet

    @abstractmethod
    def preparar(self) -> None:
        """Importa a biblioteca e fixa as threads. Fica fora do tempo medido."""

    @abstractmethod
    def executar(
        self, cenario: Cenario, fontes: Mapping[str, Fonte], destino: Path, formato: str
    ) -> None:
        """Le, transforma e grava. E exatamente o trecho cronometrado."""

    @abstractmethod
    def threads_efetivas(self) -> int:
        """Numero de threads que a biblioteca diz estar usando."""
