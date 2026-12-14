"""Lado do pai: lanca um processo novo para cada medicao."""

import json
import os
import subprocess
import sys
from dataclasses import asdict, dataclass
from pathlib import Path

from bench.medicao.filho import MARCA


@dataclass(frozen=True)
class Trabalho:
    config: str
    cenario: str
    motor: str
    formato_entrada: str
    formato_saida: str
    destino: str


@dataclass(frozen=True)
class Medicao:
    sucesso: bool
    tempo_s: float | None = None
    pico_mb: float | None = None
    base_mb: float | None = None
    threads: int | None = None
    erro: str = ""


def medir(trabalho: Trabalho, threads: int, timeout_s: float) -> Medicao:
    """Roda o trabalho em um interpretador novo. Nunca levanta excecao por falha do motor."""
    ambiente = {**os.environ, "POLARS_MAX_THREADS": str(threads), "PYTHONIOENCODING": "utf-8"}
    try:
        Path(trabalho.destino).unlink(missing_ok=True)  # saida antiga nao pode passar por nova
    except OSError as erro:
        return Medicao(sucesso=False, erro=f"nao foi possivel apagar a saida antiga: {erro}")
    try:
        processo = subprocess.run(
            [sys.executable, "-m", "bench.medicao.filho"],
            input=json.dumps(asdict(trabalho)),
            capture_output=True,
            encoding="utf-8",
            errors="replace",
            env=ambiente,
            timeout=timeout_s,
        )
    except subprocess.TimeoutExpired:
        return Medicao(sucesso=False, erro=f"tempo limite de {timeout_s:.0f}s excedido")

    resposta = _ler_resposta(processo.stdout)
    if processo.returncode != 0 or resposta is None or "erro" in resposta:
        detalhe = (resposta or {}).get("erro") or processo.stderr.strip()[-800:]
        return Medicao(sucesso=False, erro=f"codigo {processo.returncode}: {detalhe}")
    return Medicao(sucesso=True, **resposta)


def _ler_resposta(saida: str) -> dict | None:
    for linha in reversed(saida.splitlines()):
        if linha.startswith(MARCA):
            return json.loads(linha[len(MARCA) :])
    return None
