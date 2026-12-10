import argparse
import time
from pathlib import Path
from bench_utils import pico_memoria_mb, registrar_benchmark

import duckdb
import polars as pl
import psutil

RAIZ = Path(__file__).resolve().parent.parent
PASTA_RAW = RAIZ / "data" / "raw"
PASTA_PROC = RAIZ / "data" / "processed"

ARQUIVOS_CRIMES = [
    PASTA_RAW / "offenses_known_monthly_2012.csv",
    PASTA_RAW / "offenses_known_monthly_2013.csv",
    PASTA_RAW / "offenses_known_monthly_2014.csv",
]

SAIDA_PARQUET = PASTA_PROC / "crimes_mensal_estado_2012_2014.parquet"
SAIDA_CSV = PASTA_PROC / "crimes_mensal_estado_2012_2014.csv"

FORA_ESCOPO_ESTADOS = ["CZ", "DC", "GU", "NA", "PR"] 

COLUNAS_CRIME = [
    "actual_index_total",
    "actual_index_violent",
    "actual_index_property",
    "actual_murder",
    "actual_robbery_total",
    "actual_assault_total",
    "actual_burglary_total",
    "actual_motor_vehicle_theft_total",
    "actual_theft_total",
]


def pico_memoria_mb() -> float:
    info = psutil.Process().memory_info()
    return getattr(info, "peak_wset", info.rss) / 1e6


def plano_polars() -> pl.LazyFrame:
    return (
        pl.scan_csv(ARQUIVOS_CRIMES, infer_schema_length=10_000)
        .filter(
            pl.col("year").is_in([2012, 2013, 2014])
            & pl.col("state_abb").is_not_null()
            & (~pl.col("state_abb").is_in(FORA_ESCOPO_ESTADOS))
        )
        .select(
            "date",
            "year",
            "month",
            pl.col("state_abb").str.strip_chars().str.to_uppercase(),
            pl.col("state").str.strip_chars().str.to_lowercase(),
            *[pl.col(c).cast(pl.Int64, strict=False).fill_null(0) for c in COLUNAS_CRIME],
        )
        .group_by("date", "year", "month", "state_abb", "state")
        .agg(
            pl.len().alias("qtd_agencias_linhas"),
            *[pl.col(c).sum() for c in COLUNAS_CRIME],
        )
        .sort("date", "state_abb")
    )


def rodar_polars(engine: str) -> None:
    PASTA_PROC.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()
    df = plano_polars().collect(engine=engine)
    df.write_parquet(SAIDA_PARQUET)
    tempo_s = time.perf_counter() - t0
    mem_mb = pico_memoria_mb()

    registrar_benchmark(
        etapa="agregacao_mensal_estado_2012_2014",
        ferramenta="polars",
        modo=engine,
        formato_entrada="csv",
        linhas_saida=df.height,
        colunas_saida=df.width,
        tempo_s=tempo_s,
        pico_mem_mb=mem_mb,
    )
    print(f"Polars ({engine}) -> {df.shape} | {tempo_s:.3f}s | {mem_mb:.0f} MB (salvo no log)")


def rodar_duckdb() -> None:
    PASTA_PROC.mkdir(parents=True, exist_ok=True)
    arquivos_sql = [str(p).replace("\\", "/") for p in ARQUIVOS_CRIMES]
    saida_sql = str(SAIDA_PARQUET).replace("\\", "/")
    somas_sql = ",\n            ".join(
        f"COALESCE(SUM(CAST({c} AS BIGINT)), 0) AS {c}" for c in COLUNAS_CRIME
    )

    t0 = time.perf_counter()
    con = duckdb.connect()
    con.execute(
        f"""
        COPY (
            SELECT
                date,
                year,
                month,
                UPPER(TRIM(state_abb)) AS state_abb,
                LOWER(TRIM(state)) AS state,
                COUNT(*) AS qtd_agencias_linhas,
                {somas_sql}
            FROM read_csv({arquivos_sql}, union_by_name=true)
            WHERE year IN (2012, 2013, 2014)
              AND state_abb IS NOT NULL
              AND UPPER(TRIM(state_abb)) NOT IN ('CZ', 'DC', 'GU', 'NA', 'PR')
            GROUP BY date, year, month, UPPER(TRIM(state_abb)), LOWER(TRIM(state))
            ORDER BY date, state_abb
        ) TO '{saida_sql}' (FORMAT PARQUET);
        """
    )
    linhas = con.execute(f"SELECT COUNT(*) FROM read_parquet('{saida_sql}')").fetchone()[0]
    tempo_s = time.perf_counter() - t0
    mem_mb = pico_memoria_mb()
    colunas = 6 + len(COLUNAS_CRIME)

    registrar_benchmark(
        etapa="agregacao_mensal_estado_2012_2014",
        ferramenta="duckdb",
        modo="sql",
        formato_entrada="csv",
        linhas_saida=linhas,
        colunas_saida=colunas,
        tempo_s=tempo_s,
        pico_mem_mb=mem_mb,
    )
    print(f"DuckDB -> ({linhas}, {colunas}) | {tempo_s:.3f}s | {mem_mb:.0f} MB (salvo no log)")

def main() -> None:
    parser = argparse.ArgumentParser(description="Transformação e benchmark de crimes EUA (2012-2014).")
    parser.add_argument("modo", choices=["polars", "streaming", "duckdb"])
    args = parser.parse_args()

    if args.modo == "polars":
        rodar_polars("auto")
    elif args.modo == "streaming":
        rodar_polars("streaming")
    elif args.modo == "duckdb":
        rodar_duckdb()


if __name__ == "__main__":
    main()