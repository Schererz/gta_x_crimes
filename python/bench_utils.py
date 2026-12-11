from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
import time
from typing import Iterator

import polars as pl
import psutil

RAIZ = Path(__file__).resolve().parent.parent
PASTA_BENCHMARK = RAIZ / "outputs" / "benchmark"
LOG_BENCH_CSV = PASTA_BENCHMARK / "historico_benchmarks.csv"

ORDEM_COLUNAS = [
    "timestamp_utc",
    "etapa",
    "ferramenta",
    "modo",
    "formato_entrada",
    "formato_saida",
    "tamanho_entrada_mb",
    "tamanho_saida_mb",
    "linhas_saida",
    "colunas_saida",
    "tempo_s",
    "pico_mem_mb",
    "mem_fim_mb",
    "delta_mem_mb",
]


def _mem_atual_mb() -> float:
    info = psutil.Process().memory_info()
    return round(info.rss / (1024 * 1024), 2)


def pico_memoria_mb() -> float:
    info = psutil.Process().memory_info()
    # peak_wset e o pico acumulado do processo no Windows; rss serve de fallback em outros SOs
    pico_bytes = getattr(info, "peak_wset", info.rss)
    return round(pico_bytes / (1024 * 1024), 2)


def tamanho_arquivo_mb(caminho: Path | str | list[Path | str] | None) -> float | None:
    if caminho is None:
        return None

    caminhos = caminho if isinstance(caminho, list) else [caminho]
    total_bytes = 0
    encontrou = False

    for item in caminhos:
        p = Path(item)
        if p.exists() and p.is_file():
            total_bytes += p.stat().st_size
            encontrou = True

    if not encontrou:
        return None

    return round(total_bytes / (1024 * 1024), 4)


@dataclass
class ResultadoMedicao:
    tempo_s: float = 0.0
    pico_mem_mb: float = 0.0
    mem_fim_mb: float = 0.0
    delta_mem_mb: float = 0.0


@contextmanager
def medir_bloco() -> Iterator[ResultadoMedicao]:
    res = ResultadoMedicao()
    mem_inicio = _mem_atual_mb()
    inicio = time.perf_counter()
    try:
        yield res
    finally:
        res.tempo_s = round(time.perf_counter() - inicio, 4)
        res.mem_fim_mb = _mem_atual_mb()
        res.delta_mem_mb = round(res.mem_fim_mb - mem_inicio, 2)
        res.pico_mem_mb = pico_memoria_mb()


def _ordenar_colunas(df: pl.DataFrame) -> pl.DataFrame:
    principais = [c for c in ORDEM_COLUNAS if c in df.columns]
    extras = [c for c in df.columns if c not in ORDEM_COLUNAS]
    return df.select(principais + extras)


def registrar_benchmark(
    etapa: str,
    ferramenta: str,
    modo: str,
    formato_entrada: str,
    linhas_saida: int,
    colunas_saida: int,
    tempo_s: float,
    pico_mem_mb: float,
    formato_saida: str = "-",
    tamanho_entrada_mb: float | None = None,
    tamanho_saida_mb: float | None = None,
    mem_fim_mb: float | None = None,
    delta_mem_mb: float | None = None,
    caminho_log: Path = LOG_BENCH_CSV,
) -> pl.DataFrame:
    caminho_log.parent.mkdir(parents=True, exist_ok=True)

    nova_linha = pl.DataFrame(
        {
            "timestamp_utc": [datetime.now(timezone.utc).isoformat()],
            "etapa": [etapa],
            "ferramenta": [ferramenta],
            "modo": [modo],
            "formato_entrada": [formato_entrada],
            "formato_saida": [formato_saida],
            "tamanho_entrada_mb": pl.Series([tamanho_entrada_mb], dtype=pl.Float64),
            "tamanho_saida_mb": pl.Series([tamanho_saida_mb], dtype=pl.Float64),
            "linhas_saida": [int(linhas_saida)],
            "colunas_saida": [int(colunas_saida)],
            "tempo_s": [round(float(tempo_s), 4)],
            "pico_mem_mb": [float(pico_mem_mb)],
            "mem_fim_mb": pl.Series([mem_fim_mb], dtype=pl.Float64),
            "delta_mem_mb": pl.Series([delta_mem_mb], dtype=pl.Float64),
        }
    )

    if caminho_log.exists():
        df_hist = pl.read_csv(caminho_log)
        df_total = pl.concat([df_hist, nova_linha], how="diagonal_relaxed")
    else:
        df_total = nova_linha

    df_total = _ordenar_colunas(df_total)
    df_total.write_csv(caminho_log)
    return df_total