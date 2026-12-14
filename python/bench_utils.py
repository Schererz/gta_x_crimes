from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import os
from pathlib import Path
import sys
import time
from typing import Iterator

import polars as pl
import psutil

RAIZ = Path(__file__).resolve().parent.parent
PASTA_PROC = RAIZ / "data" / "processed"
PASTA_BENCHMARK = PASTA_PROC
LOG_BENCH_CSV = PASTA_PROC / "historico_benchmarks.csv"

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

ESQUEMA_BENCHMARK: dict[str, pl.DataType] = {
    "timestamp_utc": pl.Utf8,
    "etapa": pl.Utf8,
    "ferramenta": pl.Utf8,
    "modo": pl.Utf8,
    "formato_entrada": pl.Utf8,
    "formato_saida": pl.Utf8,
    "tamanho_entrada_mb": pl.Float64,
    "tamanho_saida_mb": pl.Float64,
    "linhas_saida": pl.Int64,
    "colunas_saida": pl.Int64,
    "tempo_s": pl.Float64,
    "pico_mem_mb": pl.Float64,
    "mem_fim_mb": pl.Float64,
    "delta_mem_mb": pl.Float64,
}


def _mem_atual_mb() -> float:
    info = psutil.Process().memory_info()
    return round(info.rss / (1024 * 1024), 2)


def pico_memoria_mb() -> float:
    info = psutil.Process().memory_info()
    peak_wset = getattr(info, "peak_wset", None)
    if peak_wset is not None and peak_wset > 0:
        return round(peak_wset / (1024 * 1024), 2)

    if os.name == "posix":
        try:
            import resource

            maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            divisor = 1.0 if sys.platform == "darwin" else 1024.0
            return round((maxrss * divisor) / (1024 * 1024), 2)
        except Exception:
            pass

    return round(info.rss / (1024 * 1024), 2)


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


def _normalizar_df_benchmark(df: pl.DataFrame) -> pl.DataFrame:
    colunas_presentes = set(df.columns)
    expressoes: list[pl.Expr] = []

    for col, dtype in ESQUEMA_BENCHMARK.items():
        if col in colunas_presentes:
            expressoes.append(pl.col(col).cast(dtype, strict=False).alias(col))
        else:
            expressoes.append(pl.lit(None, dtype=dtype).alias(col))

    extras = [pl.col(c) for c in df.columns if c not in ESQUEMA_BENCHMARK]
    return df.select(expressoes + extras)


def carregar_historico_benchmarks(caminho_log: Path = LOG_BENCH_CSV) -> pl.DataFrame:
    if not caminho_log.exists():
        return pl.DataFrame(schema=ESQUEMA_BENCHMARK)

    df = pl.read_csv(caminho_log, infer_schema_length=10_000)
    return _normalizar_df_benchmark(df)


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
    arquivo_existe = caminho_log.exists() and caminho_log.stat().st_size > 0

    nova_linha = _normalizar_df_benchmark(
        pl.DataFrame(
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
    )

    with open(caminho_log, mode="a", encoding="utf-8", newline="") as fh:
        nova_linha.write_csv(fh, include_header=not arquivo_existe)

    return nova_linha