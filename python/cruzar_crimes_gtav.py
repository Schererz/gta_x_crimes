import argparse
import re
import time
from pathlib import Path

import duckdb
import polars as pl

from bench_utils import pico_memoria_mb, registrar_benchmark, tamanho_arquivo_mb

RAIZ = Path(__file__).resolve().parent.parent
PASTA_RAW = RAIZ / "data" / "raw"
PASTA_PROC = RAIZ / "data" / "processed"

BASE_CRIMES_SEM_EXT = PASTA_PROC / "crimes_mensal_estado_2012_2014"
SAIDA_CRUZADA_SEM_EXT = PASTA_PROC / "crimes_gtav_mensal_estado_2012_2014"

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


def _resolver_base_crimes(formato: str) -> tuple[Path, str]:
    fmt = formato.lower()
    arq_pq = BASE_CRIMES_SEM_EXT.with_suffix(".parquet")
    arq_csv = BASE_CRIMES_SEM_EXT.with_suffix(".csv")

    if fmt == "parquet":
        if not arq_pq.exists():
            raise FileNotFoundError(
                f"Base de crimes em Parquet não encontrada em '{arq_pq}'. "
                "Rode transformar_crimes.py com --saida parquet."
            )
        return arq_pq, "parquet"

    if fmt == "csv":
        if not arq_csv.exists():
            raise FileNotFoundError(
                f"Base de crimes em CSV não encontrada em '{arq_csv}'. "
                "Rode transformar_crimes.py com --saida csv."
            )
        return arq_csv, "csv"

    if fmt == "auto":
        if arq_pq.exists():
            return arq_pq, "parquet"
        if arq_csv.exists():
            return arq_csv, "csv"
        raise FileNotFoundError(
            f"Base de crimes não encontrada em '{arq_pq}' nem em '{arq_csv}'. "
            "Rode primeiro transformar_crimes.py."
        )

    raise ValueError(f"Formato de entrada inválido: {formato}")


def _buscar_arquivos_trends(prefixo: str, formato: str) -> tuple[list[Path], str]:
    fmt = formato.lower()
    arqs_csv = sorted(PASTA_RAW.glob(f"{prefixo}*.csv"))
    arqs_pq = sorted(PASTA_RAW.glob(f"{prefixo}*.parquet"))

    if fmt == "parquet":
        if not arqs_pq:
            raise FileNotFoundError(f"Nenhum ficheiro {prefixo}*.parquet encontrado em data/raw/.")
        return arqs_pq, "parquet"

    if fmt == "csv":
        if not arqs_csv:
            raise FileNotFoundError(f"Nenhum ficheiro {prefixo}*.csv encontrado em data/raw/.")
        return arqs_csv, "csv"

    # auto: prioriza parquet se houver, senão csv
    if arqs_pq:
        return arqs_pq, "parquet"
    if arqs_csv:
        return arqs_csv, "csv"
    raise FileNotFoundError(f"Nenhum ficheiro {prefixo}*.parquet ou .csv encontrado em data/raw/.")


def _extrair_ano_arquivo(caminho: Path) -> int:
    m = re.search(r"(\d{4})\d{4}-\d+", caminho.name)
    if m:
        return int(m.group(1))
    raise ValueError(f"Não foi possível extrair o ano de '{caminho.name}'")


def _limpar_indice_trends(expr: pl.Expr) -> pl.Expr:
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


def _scan_tabela_polars(arq: Path, fmt: str) -> pl.LazyFrame:
    if fmt == "parquet":
        return pl.scan_parquet(arq)
    if fmt == "csv":
        return pl.scan_csv(arq, infer_schema_length=10_000)
    raise ValueError(f"Formato não suportado no Polars: {fmt}")


def carregar_trends_mensal_polars(arqs_ts: list[Path], fmt_ts: str) -> pl.LazyFrame:
    frames = [
        _scan_tabela_polars(arq, fmt_ts).select(
            pl.col("Time").cast(pl.Utf8).str.strip_chars().str.to_date("%Y-%m-%d", strict=False).alias("data_semana"),
            _limpar_indice_trends(pl.col("GTA 5")).alias("gta5_indice"),
        )
        for arq in arqs_ts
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


def carregar_trends_regiao_polars(arqs_reg: list[Path], fmt_reg: str) -> pl.LazyFrame:
    frames = []
    for arq in arqs_reg:
        ano_ref = _extrair_ano_arquivo(arq)
        col_nome = f"gta5_regiao_indice_{ano_ref}"
        lf = (
            _scan_tabela_polars(arq, fmt_reg)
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


def plano_polars(
    arq_crimes: Path,
    fmt_crimes: str,
    arqs_ts: list[Path],
    fmt_ts: str,
    arqs_reg: list[Path],
    fmt_reg: str,
) -> pl.LazyFrame:
    crimes = _scan_tabela_polars(arq_crimes, fmt_crimes).with_columns(
        pl.col("year").cast(pl.Int64),
        pl.col("month").cast(pl.Utf8).str.strip_chars().str.to_lowercase(),
        pl.col("state_abb").str.strip_chars().str.to_uppercase(),
    )

    mensal = carregar_trends_mensal_polars(arqs_ts, fmt_ts)
    regiao = carregar_trends_regiao_polars(arqs_reg, fmt_reg)

    return (
        crimes.join(mensal, on=["year", "month"], how="left")
        .join(regiao, on="state_abb", how="left")
        .sort("date", "state_abb")
    )


def _gravar_saida_polars(df: pl.DataFrame, formato_saida: str) -> list[Path]:
    fmt = formato_saida.lower()
    arquivos_gerados: list[Path] = []

    if fmt in ("parquet", "ambos"):
        arq_pq = SAIDA_CRUZADA_SEM_EXT.with_suffix(".parquet")
        df.write_parquet(arq_pq)
        arquivos_gerados.append(arq_pq)

    if fmt in ("csv", "ambos"):
        arq_csv = SAIDA_CRUZADA_SEM_EXT.with_suffix(".csv")
        df.write_csv(arq_csv)
        arquivos_gerados.append(arq_csv)

    if not arquivos_gerados:
        raise ValueError(f"Formato de saída inválido: {formato_saida}")

    return arquivos_gerados


def rodar_polars(engine: str = "auto", formato_entrada: str = "auto", formato_saida: str = "parquet") -> None:
    PASTA_PROC.mkdir(parents=True, exist_ok=True)
    arq_crimes, fmt_crimes = _resolver_base_crimes(formato_entrada)
    arqs_ts, fmt_ts = _buscar_arquivos_trends("time_series_US_", formato_entrada)
    arqs_reg, fmt_reg = _buscar_arquivos_trends("by_region_US_", formato_entrada)

    todos_entradas = [arq_crimes] + arqs_ts + arqs_reg
    tam_entrada_mb = tamanho_arquivo_mb(todos_entradas)
    formatos_lidos = sorted({fmt_crimes, fmt_ts, fmt_reg})
    rotulo_entrada = "+".join(formatos_lidos)

    t0 = time.perf_counter()
    df = plano_polars(arq_crimes, fmt_crimes, arqs_ts, fmt_ts, arqs_reg, fmt_reg).collect(engine=engine)
    arquivos_saida = _gravar_saida_polars(df, formato_saida)
    tempo_s = time.perf_counter() - t0
    mem_mb = pico_memoria_mb()
    tam_saida_mb = tamanho_arquivo_mb(arquivos_saida)

    registrar_benchmark(
        etapa="cruzamento_crimes_gtav_2012_2014",
        ferramenta="polars",
        modo=engine,
        formato_entrada=rotulo_entrada,
        formato_saida=formato_saida,
        tamanho_entrada_mb=tam_entrada_mb,
        tamanho_saida_mb=tam_saida_mb,
        linhas_saida=df.height,
        colunas_saida=df.width,
        tempo_s=tempo_s,
        pico_mem_mb=mem_mb,
    )
    print(
        f"Polars ({engine}) [in={rotulo_entrada} {tam_entrada_mb:.2f}MB -> out={formato_saida} {tam_saida_mb:.2f}MB] "
        f"-> {df.shape} | {tempo_s:.3f}s | {mem_mb:.0f} MB (salvo no log)"
    )


def _sql_leitura_duckdb(arquivos: list[Path], fmt: str) -> str:
    lista_sql = [str(p).replace("\\", "/") for p in arquivos]
    if fmt == "parquet":
        if len(lista_sql) == 1:
            return f"read_parquet('{lista_sql[0]}')"
        return f"read_parquet({lista_sql}, union_by_name=true)"
    if fmt == "csv":
        if len(lista_sql) == 1:
            return f"read_csv('{lista_sql[0]}', auto_detect=true)"
        return f"read_csv({lista_sql}, union_by_name=true, auto_detect=true)"
    raise ValueError(f"Formato não suportado no DuckDB: {fmt}")


def rodar_duckdb(formato_entrada: str = "auto", formato_saida: str = "parquet") -> None:
    PASTA_PROC.mkdir(parents=True, exist_ok=True)
    arq_crimes, fmt_crimes = _resolver_base_crimes(formato_entrada)
    arqs_ts, fmt_ts = _buscar_arquivos_trends("time_series_US_", formato_entrada)
    arqs_reg, fmt_reg = _buscar_arquivos_trends("by_region_US_", formato_entrada)

    todos_entradas = [arq_crimes] + arqs_ts + arqs_reg
    tam_entrada_mb = tamanho_arquivo_mb(todos_entradas)
    formatos_lidos = sorted({fmt_crimes, fmt_ts, fmt_reg})
    rotulo_entrada = "+".join(formatos_lidos)

    crimes_expr = _sql_leitura_duckdb([arq_crimes], fmt_crimes)
    ts_expr = _sql_leitura_duckdb(arqs_ts, fmt_ts)

    ctes_regiao = []
    joins_regiao = []
    cols_regiao = []
    for arq in arqs_reg:
        ano_ref = _extrair_ano_arquivo(arq)
        cte_nome = f"reg_{ano_ref}"
        col_nome = f"gta5_regiao_indice_{ano_ref}"
        reg_expr = _sql_leitura_duckdb([arq], fmt_reg)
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
                FROM {reg_expr}
            )
            """
        )
        joins_regiao.append(
            f"LEFT JOIN {cte_nome} ON c.state_abb = {cte_nome}.state_abb AND {cte_nome}.state_abb IS NOT NULL"
        )
        cols_regiao.append(f"{cte_nome}.{col_nome}")

    query_select = f"""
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
            FROM {ts_expr}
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
        FROM {crimes_expr} AS c
        LEFT JOIN ts_mensal AS m
          ON CAST(c.year AS BIGINT) = m.year
         AND LOWER(TRIM(CAST(c.month AS VARCHAR))) = m.month
        {" ".join(joins_regiao)}
        ORDER BY c.date, c.state_abb
    """

    fmt_out = formato_saida.lower()
    arquivos_saida: list[Path] = []

    t0 = time.perf_counter()
    con = duckdb.connect()

    if fmt_out in ("parquet", "ambos"):
        arq_pq = SAIDA_CRUZADA_SEM_EXT.with_suffix(".parquet")
        arq_pq_sql = str(arq_pq).replace("\\", "/")
        con.execute(f"COPY ({query_select}) TO '{arq_pq_sql}' (FORMAT PARQUET);")
        arquivos_saida.append(arq_pq)

    if fmt_out in ("csv", "ambos"):
        arq_csv = SAIDA_CRUZADA_SEM_EXT.with_suffix(".csv")
        arq_csv_sql = str(arq_csv).replace("\\", "/")
        con.execute(f"COPY ({query_select}) TO '{arq_csv_sql}' (FORMAT CSV, HEADER TRUE);")
        arquivos_saida.append(arq_csv)

    if not arquivos_saida:
        raise ValueError(f"Formato de saída inválido: {formato_saida}")

    amostra_sql = _sql_leitura_duckdb([arquivos_saida[0]], "parquet" if arquivos_saida[0].suffix == ".parquet" else "csv")
    linhas = con.execute(f"SELECT COUNT(*) FROM {amostra_sql}").fetchone()[0]
    colunas = len(con.execute(f"SELECT * FROM {amostra_sql} LIMIT 0").description)

    tempo_s = time.perf_counter() - t0
    mem_mb = pico_memoria_mb()
    tam_saida_mb = tamanho_arquivo_mb(arquivos_saida)

    registrar_benchmark(
        etapa="cruzamento_crimes_gtav_2012_2014",
        ferramenta="duckdb",
        modo="sql",
        formato_entrada=rotulo_entrada,
        formato_saida=formato_saida,
        tamanho_entrada_mb=tam_entrada_mb,
        tamanho_saida_mb=tam_saida_mb,
        linhas_saida=linhas,
        colunas_saida=colunas,
        tempo_s=tempo_s,
        pico_mem_mb=mem_mb,
    )
    print(
        f"DuckDB [in={rotulo_entrada} {tam_entrada_mb:.2f}MB -> out={formato_saida} {tam_saida_mb:.2f}MB] "
        f"-> ({linhas}, {colunas}) | {tempo_s:.3f}s | {mem_mb:.0f} MB (salvo no log)"
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Cruza crimes mensais por estado (2012-2014) com Google Trends GTA 5."
    )
    parser.add_argument("modo", choices=["polars", "streaming", "duckdb"])
    parser.add_argument(
        "--entrada",
        choices=["auto", "parquet", "csv"],
        default="auto",
        help="Formato de entrada (auto, parquet ou csv).",
    )
    parser.add_argument(
        "--saida",
        choices=["parquet", "csv", "ambos"],
        default="parquet",
        help="Formato de saída (parquet, csv ou ambos).",
    )
    args = parser.parse_args()

    if args.modo == "polars":
        rodar_polars("auto", formato_entrada=args.entrada, formato_saida=args.saida)
    elif args.modo == "streaming":
        rodar_polars("streaming", formato_entrada=args.entrada, formato_saida=args.saida)
    elif args.modo == "duckdb":
        rodar_duckdb(formato_entrada=args.entrada, formato_saida=args.saida)


if __name__ == "__main__":
    main()