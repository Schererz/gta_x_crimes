from datetime import datetime, timezone
from pathlib import Path

import polars as pl
import psutil

RAIZ = Path(__file__).resolve().parent.parent
LOG_BENCH_CSV = RAIZ / "data" / "processed" / "historico_benchmarks.csv"


def pico_memoria_mb() -> float:
    info = psutil.Process().memory_info()
    return round(getattr(info, "peak_wset", info.rss) / 1e6, 2)


def registrar_benchmark(
    etapa: str,
    ferramenta: str,
    modo: str,
    formato_entrada: str,
    linhas_saida: int,
    colunas_saida: int,
    tempo_s: float,
    pico_mem_mb: float,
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
            "linhas_saida": [linhas_saida],
            "colunas_saida": [colunas_saida],
            "tempo_s": [round(tempo_s, 4)],
            "pico_mem_mb": [pico_mem_mb],
        }
    )

    if caminho_log.exists():
        df_hist = pl.read_csv(caminho_log)
        df_total = pl.concat([df_hist, nova_linha], how="diagonal_relaxed")
    else:
        df_total = nova_linha

    df_total.write_csv(caminho_log)
    return df_total