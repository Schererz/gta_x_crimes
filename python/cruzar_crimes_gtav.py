import argparse
import re
import time
from pathlib import Path

import duckdb
import polars as pl

from bench_utils import pico_memoria_mb, registrar_benchmark

RAIZ = Path(__file__).resolve().parent.parent
PASTA_RAW = RAIZ / "data" / "raw"
PASTA_PROC = RAIZ / "data" / "processed"

BASE_CRIMES_PARQUET = PASTA_PROC / "crimes_mensal_estado_2012_2014.parquet"
SAIDA_CRUZADA_PARQUET = PASTA_PROC / "crimes_gtav_mensal_estado_2012_2014.parquet"

ARQUIVOS_TIME_SERIES = sorted(PASTA_RAW.glob("time_series_US_*.csv"))
ARQUIVOS_BY_REGION = sorted(PASTA_RAW.glob("by_region_US_*.csv"))

# Mapeamento dos 50 estados (nomes normalizados em minúsculas)
ESTADO_PARA_SIGLA = {
    "alabama": "AL",
    "alaska": "AK",
    "arizona": "AZ",
    "arkansas": "AR",
    "california": "CA",
    "colorado": "CO",
    "connecticut": "CT",
    "delaware": "DE",
    "florida": "FL",
    "georgia": "GA",
    "hawaii": "HI",
    "idaho": "ID",
    "illinois": "IL",
    "indiana": "IN",
    "iowa": "IA",
    "kansas": "KS",
    "kentucky": "KY",
    "louisiana": "LA",
    "maine": "ME",
    "maryland": "MD",
    "massachusetts": "MA",
    "michigan": "MI",
    "minnesota": "MN",
    "mississippi": "MS",
    "missouri": "MO",
    "montana": "MT",
    "nebraska": "NE",
    "nevada": "NV",
    "new hampshire": "NH",
    "new jersey": "NJ",
    "new mexico": "NM",
    "new york": "NY",
    "north carolina": "NC",
    "north dakota": "ND",
    "ohio": "OH",
    "oklahoma": "OK",
    "oregon": "OR",
    "pennsylvania": "PA",
    "rhode island": "RI",
    "south carolina": "SC",
    "south dakota": "SD",
    "tennessee": "TN",
    "texas": "TX",
    "utah": "UT",
    "vermont": "VT",
    "virginia": "VA",
    "washington": "WA",
    "west virginia": "WV",
    "wisconsin": "WI",
    "wyoming": "WY",
}


def _extrair_ano_arquivo(caminho: Path) -> int:
    # Nos nomes by_region_US_20121231-..., o primeiro bloco de 8 dígitos indica o fim do ano
    m = re.search(r"(\d{4})\d{4}-\d+", caminho.name)
    if m:
        return int(m.group(1))
    raise ValueError(f"Não foi possível extrair o ano de '{caminho.name}'")


def _limpar_indice_trends(expr: pl.Expr) -> pl.Expr:
    # Trata eventuais valores "<1" ou nulos como 0.5 / 0 ao converter para Float64
    limpo = expr.cast(pl.Utf8).str.strip_chars()
    return (
        pl.when(limpo == "<1")
        .then(0.5)
        .otherwise(limpo.cast(pl.Float64, strict=False))
        .fill_null(0.0)
    )

def _numero_mes_para_nome(expr_mes: pl.Expr) -> pl.Expr:
    return (
        pl.when(expr_mes == 1).then(pl.lit("january"))
        .when(expr_mes == 2).then(pl.lit("february"))
        .when(expr_mes == 3).then(pl.lit("march"))
        .when(expr_mes == 4).then(pl.lit("april"))
        .when(expr_mes == 5).then(pl.lit("may"))
        .when(expr_mes == 6).then(pl.lit("june"))
        .when(expr_mes == 7).then(pl.lit("july"))
        .when(expr_mes == 8).then(pl.lit("august"))
        .when(expr_mes == 9).then(pl.lit("september"))
        .when(expr_mes == 10).then(pl.lit("october"))
        .when(expr_mes == 11).then(pl.lit("november"))
        .when(expr_mes == 12).then(pl.lit("december"))
        .otherwise(pl.lit(None, dtype=pl.String))
    )

def carregar_trends_mensal_polars() -> pl.LazyFrame:
    if not ARQUIVOS_TIME_SERIES:
        raise FileNotFoundError("Nenhum ficheiro time_series_US_*.csv encontrado em data/raw/")

    frames = [
        pl.scan_csv(arq, infer_schema_length=10_000).select(
            pl.col("Time").cast(pl.Utf8).str.strip_chars().str.to_date("%Y-%m-%d", strict=False).alias("data_semana"),
            _limpar_indice_trends(pl.col("GTA 5")).alias("gta5_indice"),
        )
        for arq in ARQUIVOS_TIME_SERIES
    ]
    return (
        pl.concat(frames, how="diagonal_relaxed")
        .filter(pl.col("data_semana").is_not_null())
        .with_columns(
            pl.col("data_semana").dt.year().cast(pl.Int64).alias("year"),
            _numero_mes_para_nome(pl.col("data_semana").dt.month()).alias("month"),
        )
        .filter(pl.col("year").is_in([2012, 2013, 2014]))
        .group_by("year", "month")
        .agg(
            pl.col("gta5_indice").mean().round(2).alias("gta5_trends_media_mensal"),
            pl.col("gta5_indice").max().alias("gta5_trends_max_mensal"),
        )
    )


def carregar_trends_regiao_polars() -> pl.LazyFrame:
    if not ARQUIVOS_BY_REGION:
        raise FileNotFoundError("Nenhum ficheiro by_region_US_*.csv encontrado em data/raw/")

    frames = []
    for arq in ARQUIVOS_BY_REGION:
        ano_ref = _extrair_ano_arquivo(arq)
        col_nome = f"gta5_regiao_indice_{ano_ref}"
        lf = (
            pl.scan_csv(arq, infer_schema_length=10_000)
            .with_columns(
                pl.col("Region")
                .cast(pl.Utf8)
                .str.strip_chars()
                .str.to_lowercase()
                .alias("region_norm"),
                _limpar_indice_trends(pl.col("GTA 5")).alias(col_nome),
            )
            .with_columns(pl.col("region_norm").replace(ESTADO_PARA_SIGLA).alias("state_abb"))
            .filter(pl.col("state_abb").is_in(list(ESTADO_PARA_SIGLA.values())))
            .select("state_abb", col_nome)
        )
        frames.append(lf)

    base = frames[0]
    for outro in frames[1:]:
        base = base.join(outro, on="state_abb", how="full", coalesce=True)
    return base


def plano_polars() -> pl.LazyFrame:
    if not BASE_CRIMES_PARQUET.exists():
        raise FileNotFoundError(
            f"Base de crimes não encontrada em '{BASE_CRIMES_PARQUET}'. "
            "Rode primeiro transformar_crimes.py."
        )

    crimes = pl.scan_parquet(BASE_CRIMES_PARQUET).with_columns(
        pl.col("year").cast(pl.Int64),
        pl.col("month").cast(pl.Utf8).str.strip_chars().str.to_lowercase(),
        pl.col("state_abb").str.strip_chars().str.to_uppercase(),
    )

    mensal = carregar_trends_mensal_polars()
    regiao = carregar_trends_regiao_polars()

    return (
        crimes.join(mensal, on=["year", "month"], how="left")
        .join(regiao, on="state_abb", how="left")
        .sort("date", "state_abb")
    )


def rodar_polars(engine: str = "auto") -> None:
    PASTA_PROC.mkdir(parents=True, exist_ok=True)
    t0 = time.perf_counter()
    df = plano_polars().collect(engine=engine)
    df.write_parquet(SAIDA_CRUZADA_PARQUET)
    tempo_s = time.perf_counter() - t0
    mem_mb = pico_memoria_mb()

    registrar_benchmark(
        etapa="cruzamento_crimes_gtav_2012_2014",
        ferramenta="polars",
        modo=engine,
        formato_entrada="parquet+csv",
        linhas_saida=df.height,
        colunas_saida=df.width,
        tempo_s=tempo_s,
        pico_mem_mb=mem_mb,
    )
    print(f"Polars ({engine}) -> {df.shape} | {tempo_s:.3f}s | {mem_mb:.0f} MB (salvo no log)")


def rodar_duckdb() -> None:
    if not BASE_CRIMES_PARQUET.exists():
        raise FileNotFoundError(
            f"Base de crimes não encontrada em '{BASE_CRIMES_PARQUET}'. "
            "Rode primeiro transformar_crimes.py."
        )
    if not ARQUIVOS_TIME_SERIES or not ARQUIVOS_BY_REGION:
        raise FileNotFoundError("Ficheiros do Google Trends não encontrados em data/raw/.")

    PASTA_PROC.mkdir(parents=True, exist_ok=True)
    crimes_sql = str(BASE_CRIMES_PARQUET).replace("\\", "/")
    saida_sql = str(SAIDA_CRUZADA_PARQUET).replace("\\", "/")
    ts_sql = [str(p).replace("\\", "/") for p in ARQUIVOS_TIME_SERIES]

    # Monta CTEs por ano para by_region sem misturar escalas de anos diferentes
    ctes_regiao = []
    joins_regiao = []
    cols_regiao = []
    for arq in ARQUIVOS_BY_REGION:
        ano_ref = _extrair_ano_arquivo(arq)
        cte_nome = f"reg_{ano_ref}"
        col_nome = f"gta5_regiao_indice_{ano_ref}"
        arq_sql = str(arq).replace("\\", "/")
        mapa_sql = " ".join(
            f"WHEN LOWER(TRIM(CAST(\"Region\" AS VARCHAR))) = '{nome}' THEN '{sigla}'"
            for nome, sigla in ESTADO_PARA_SIGLA.items()
        )
        ctes_regiao.append(
            f"""
            {cte_nome} AS (
                SELECT
                    CASE {mapa_sql} ELSE NULL END AS state_abb,
                    COALESCE(
                        CASE WHEN TRIM(CAST("GTA 5" AS VARCHAR)) = '<1' THEN 0.5
                             ELSE TRY_CAST(TRIM(CAST("GTA 5" AS VARCHAR)) AS DOUBLE)
                        END,
                        0.0
                    ) AS {col_nome}
                FROM read_csv('{arq_sql}', union_by_name=true)
            )
            """
        )
        joins_regiao.append(
            f"LEFT JOIN {cte_nome} ON c.state_abb = {cte_nome}.state_abb AND {cte_nome}.state_abb IS NOT NULL"
        )
        cols_regiao.append(f"{cte_nome}.{col_nome}")

    t0 = time.perf_counter()
    con = duckdb.connect()
    con.execute(
        f"""
        COPY (
            WITH
            ts_raw AS (
                SELECT
                    TRY_CAST("Time" AS DATE) AS data_semana,
                    COALESCE(
                        CASE WHEN TRIM(CAST("GTA 5" AS VARCHAR)) = '<1' THEN 0.5
                             ELSE TRY_CAST(TRIM(CAST("GTA 5" AS VARCHAR)) AS DOUBLE)
                        END,
                        0.0
                    ) AS gta5_indice
                FROM read_csv({ts_sql}, union_by_name=true)
            ),
            ts_mensal AS (
                SELECT
                    CAST(EXTRACT(YEAR FROM data_semana) AS BIGINT) AS year,
                    CASE EXTRACT(MONTH FROM data_semana)
                        WHEN 1 THEN 'january'
                        WHEN 2 THEN 'february'
                        WHEN 3 THEN 'march'
                        WHEN 4 THEN 'april'
                        WHEN 5 THEN 'may'
                        WHEN 6 THEN 'june'
                        WHEN 7 THEN 'july'
                        WHEN 8 THEN 'august'
                        WHEN 9 THEN 'september'
                        WHEN 10 THEN 'october'
                        WHEN 11 THEN 'november'
                        WHEN 12 THEN 'december'
                    END AS month,
                    ROUND(AVG(gta5_indice), 2) AS gta5_trends_media_mensal,
                    MAX(gta5_indice) AS gta5_trends_max_mensal
                FROM ts_raw
                WHERE data_semana IS NOT NULL
                  AND EXTRACT(YEAR FROM data_semana) IN (2012, 2013, 2014)
                GROUP BY 1, 2
            ),
            {",".join(ctes_regiao)}
            SELECT
                c.*,
                m.gta5_trends_media_mensal,
                m.gta5_trends_max_mensal,
                {", ".join(cols_regiao)}
            FROM read_parquet('{crimes_sql}') AS c
            LEFT JOIN ts_mensal AS m
              ON CAST(c.year AS BIGINT) = m.year
             AND LOWER(TRIM(CAST(c.month AS VARCHAR))) = m.month
            {" ".join(joins_regiao)}
            ORDER BY c.date, c.state_abb
        ) TO '{saida_sql}' (FORMAT PARQUET);
        """
    )
    linhas, colunas = con.execute(
        f"""
        SELECT COUNT(*), COUNT(*) FILTER (WHERE FALSE) + {
            len(con.execute(f"SELECT * FROM read_parquet('{saida_sql}') LIMIT 0").description)
        }
        FROM read_parquet('{saida_sql}')
        """
    ).fetchone()
    tempo_s = time.perf_counter() - t0
    mem_mb = pico_memoria_mb()

    registrar_benchmark(
        etapa="cruzamento_crimes_gtav_2012_2014",
        ferramenta="duckdb",
        modo="sql",
        formato_entrada="parquet+csv",
        linhas_saida=linhas,
        colunas_saida=colunas,
        tempo_s=tempo_s,
        pico_mem_mb=mem_mb,
    )
    print(f"DuckDB -> ({linhas}, {colunas}) | {tempo_s:.3f}s | {mem_mb:.0f} MB (salvo no log)")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Cruza crimes mensais por estado (2012-2014) com Google Trends GTA 5."
    )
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