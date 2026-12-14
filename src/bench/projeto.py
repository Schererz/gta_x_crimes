"""Contrato entre o nucleo generico e um projeto especifico."""

import importlib
from abc import ABC, abstractmethod
from collections.abc import Mapping
from pathlib import Path

from bench.cenarios.base import Cenario
from bench.erros import ErroConfig
from bench.fontes.base import Fonte


class Projeto(ABC):
    @abstractmethod
    def cenarios(self) -> dict[str, Cenario]: ...

    @abstractmethod
    def fontes(self, formato_entrada: str) -> Mapping[str, Fonte]:
        """Fontes dos cenarios quando a entrada principal esta no formato dado."""

    @abstractmethod
    def conferir(self, formatos_entrada: tuple[str, ...]) -> None:
        """Valida dados de entrada antes de qualquer medicao."""

    def avisos(self) -> list[str]:
        """Ressalvas que devem aparecer no relatorio."""
        return []

    def graficos(self, resumo: list[dict], saidas: Mapping[str, Path], destino: Path) -> list[Path]:
        """Gera os graficos; `saidas` traz, por cenario, um Parquet da saida verificada."""
        return []


def carregar_projeto(modulo: str, dados: dict, raiz: Path) -> Projeto:
    """Importa `modulo` e chama sua funcao `criar_projeto(dados, raiz)`."""
    try:
        implementacao = importlib.import_module(modulo)
    except ModuleNotFoundError as erro:
        raise ErroConfig(f"Projeto nao encontrado: {modulo} ({erro})") from erro
    if not hasattr(implementacao, "criar_projeto"):
        raise ErroConfig(f"O modulo {modulo} nao define criar_projeto(dados, raiz).")
    return implementacao.criar_projeto(dados, raiz)
