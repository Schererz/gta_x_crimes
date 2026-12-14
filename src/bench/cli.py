"""Linha de comando: python -m bench --config config/benchmark.yaml."""

import argparse
import sys
from pathlib import Path

from bench.config import carregar_config
from bench.erros import ErroConfig
from bench.orquestrador import rodar
from bench.relatorio import OK


def main(argv: list[str] | None = None) -> int:
    """Codigos de saida: 0 tudo ok; 1 houve falha ou divergencia; 2 configuracao invalida."""
    parser = argparse.ArgumentParser(prog="bench", description="Benchmark Polars x DuckDB.")
    parser.add_argument("--config", required=True, type=Path, help="arquivo YAML")
    args = parser.parse_args(argv)
    # Saida redirecionada no Windows usa cp1252: um caractere fora dele nao pode derrubar tudo.
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="replace", line_buffering=True)
    try:
        resumo = rodar(carregar_config(args.config))
    except ErroConfig as erro:
        print(f"Erro de configuracao: {erro}")
        return 2
    return 0 if all(x["status"] == OK for x in resumo) else 1
