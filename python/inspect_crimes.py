import argparse
import time
from pathlib import Path

import polars as pl
import psutil

RAIZ = Path(__file__).resolve().parent.parent
PASTA_RAW = RAIZ / "data" / "raw"

ARQUIVOS_CRIMES = [
    PASTA_RAW / "offenses_known_monthly_2012.csv",
    PASTA_RAW / "offenses_known_monthly_2013.csv",
    PASTA_RAW / "offenses_known_monthly_2014.csv",
]


def pico_memoria_mb() -> float:
    info = psutil.Process().memory_info()
    return getattr(info, "peak_wset", info.rss) / 1e6


def bases() -> None:
    t0 = time.perf_counter()
    schemas: dict[str, dict[str, str]] = {}

    for arq in ARQUIVOS_CRIMES:
        lf = pl.scan_csv(arq, infer_schema_length=10_000)
        schema = lf.collect_schema()
        qtd_linhas = lf.select(pl.len().alias("n")).collect().item()
        schemas[arq.name] = {col: str(dtype) for col, dtype in schema.items()}
        print(f"- {arq.name}: {qtd_linhas:,} linhas | {len(schema)} colunas")

    dt = time.perf_counter() - t0
    print(f"\nTempo total: {dt:.3f}s | Pico mem: {pico_memoria_mb():.0f} MB")

    nomes_arquivos = list(schemas.keys())
    base_cols = set(schemas[nomes_arquivos[0]].keys())
    iguais = all(set(schemas[k].keys()) == base_cols for k in nomes_arquivos[1:])
    print(f"Mesmas colunas nos 3 anos? {iguais}")


def chaves() -> None:
    lf = pl.scan_csv(ARQUIVOS_CRIMES, infer_schema_length=10_000)

    print("Anos distintos:")
    print(lf.select("year").unique().sort("year").collect())

    print("\nAmostra de year, month, date, state_abb, state:")
    print(lf.select("year", "month", "date", "state_abb", "state").unique().head(15).collect())

    qtd_estados = lf.select(pl.col("state_abb").n_unique()).collect().item()
    print("\nEstados distintos (qtd):", qtd_estados)


def colunas() -> None:
    schema = pl.scan_csv(ARQUIVOS_CRIMES[0], infer_schema_length=10_000).collect_schema()
    print(f"Total de colunas ({len(schema)}):")
    for col, tipo in schema.items():
        print(f"  - {col}: {tipo}")

def estados() -> None:
    lf = pl.scan_csv(ARQUIVOS_CRIMES, infer_schema_length=10_000)

    print("Valores distintos de state_abb e state:")
    print(
        lf.select("state_abb", "state")
        .unique()
        .sort("state_abb")
        .collect()
    )

    print("\nNulos nas colunas principais:")
    print(
        lf.select(
            pl.col("year").null_count().alias("null_year"),
            pl.col("month").null_count().alias("null_month"),
            pl.col("date").null_count().alias("null_date"),
            pl.col("state_abb").null_count().alias("null_state_abb"),
            pl.col("actual_index_total").null_count().alias("null_actual_index_total"),
        ).collect()
    )

def codigos_estados() -> None:
    lf = pl.scan_csv(ARQUIVOS_CRIMES, infer_schema_length=10_000)

    df_estados = (
        lf.select("state_abb", "state", pl.len().alias("qtd_linhas"))
        .group_by("state_abb", "state")
        .agg(pl.col("qtd_linhas").sum())
        .sort("state_abb")
        .collect()
    )

    with pl.Config(tbl_rows=60):
        print(df_estados)


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspeção das bases de crimes (2012-2014).")
    parser.add_argument(
        "acao",
        choices=["bases", "chaves", "colunas", "estados", "codigos_estados", "tudo"],
        help="Qual verificação rodar",
    )
    args = parser.parse_args()

    if args.acao == "bases":
        bases()
    elif args.acao == "chaves":
        chaves()
    elif args.acao == "colunas":
        colunas()
    elif args.acao == "estados":
        estados()
    elif args.acao == "codigos_estados":
        codigos_estados() 
    elif args.acao == "tudo":
        bases()
        print("\n" + "=" * 50 + "\n")
        chaves()


if __name__ == "__main__":
    main()
