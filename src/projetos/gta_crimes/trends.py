"""Conferencia dos CSVs do Google Trends (fora da medicao)."""

import csv
from datetime import date
from pathlib import Path

from bench.erros import ErroConfig
from projetos.gta_crimes.cruzamento import ColunasTrends


def _linhas(arquivo: Path, colunas: ColunasTrends) -> list[dict[str, str]]:
    """Linhas do CSV, com os indices ja conferidos (0-100, "<1" ou vazio)."""
    with arquivo.open(encoding="utf-8-sig", newline="") as f:
        linhas = list(csv.DictReader(f))
    for linha in linhas:
        valor = (linha[colunas.valor] or "").strip()
        if valor in ("", "<1", "NA"):
            continue
        try:
            numero = float(valor)
        except ValueError:
            numero = -1.0
        if not 0 <= numero <= 100:
            raise ErroConfig(f"{arquivo.name}: indice invalido {valor!r} (esperado 0-100 ou <1)")
    return linhas


def conferir_mensal(arquivo: Path, colunas: ColunasTrends, anos: tuple[int, ...]) -> None:
    """Exige exatamente uma linha por mes e todos os meses dos anos pedidos."""
    try:
        datas = [date.fromisoformat(x[colunas.chave].strip()) for x in _linhas(arquivo, colunas)]
    except ValueError as erro:
        raise ErroConfig(f"{arquivo.name}: data fora do formato AAAA-MM-DD ({erro})") from erro
    meses = [(d.year, d.month) for d in datas]
    if len(set(meses)) != len(meses):
        raise ErroConfig(f"{arquivo.name}: meses repetidos (a serie deve ser mensal)")
    faltando = [f"{a}-{m:02d}" for a in anos for m in range(1, 13) if (a, m) not in set(meses)]
    if faltando:
        raise ErroConfig(f"{arquivo.name}: meses ausentes: {faltando[:6]}")


def conferir_estados(arquivo: Path, colunas: ColunasTrends) -> None:
    regioes = [x[colunas.chave].strip().lower() for x in _linhas(arquivo, colunas)]
    if len(set(regioes)) != len(regioes):
        raise ErroConfig(f"{arquivo.name}: regioes repetidas")
