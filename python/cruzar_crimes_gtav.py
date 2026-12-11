import argparse
import re
from pathlib import Path

import duckdb
import polars as pl

from bench_utils import medir_bloco, pico_memoria_mb, registrar_benchmark, tamanho_arquivo_mb

RAIZ = Path(__file__).resolve().parent.parent
PASTA_RAW = RAIZ / "data" / "raw"
PASTA_PROC = RAIZ / "data" / "processed"

BASE_CRIMES_SEM_EXT = PASTA_PROC / "crimes_mensal_estado_2012_2014"
SAIDA_CRUZADA_SEM_EXT = PASTA_PROC / "crimes_gtav_mensal_estado_2012_2014"

ESTADO_PARA_SIGLA = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR",
    "california": "CA", "colorado": "CO", "connecticut": "CT", "delaware": "DE",
    "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID",
    "illinois": "IL", "indiana": "IN", "iowa": "IA", "kansas": "KS",
    "kentucky": "KY", "louisiana": "LA", "maine": "ME", "maryland": "MD",
    "massachusetts": "MA", "michigan": "MI", "minnesota": "MN", "mississippi": "MS",
    "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
    "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY",
    "north carolina": "NC", "north dakota": "ND", "ohio": "OH", "oklahoma": "OK",
    "oregon": "OR", "pennsylvania": "PA", "rhode island": "RI", "south carolina": "SC",
    "south dakota": "SD", "tennessee": "TN", "texas": "TX", "utah": "UT",
    "vermont": "VT", "virginia": "VA", "washington": "WA", "west virginia": "WV",
    "wisconsin": "WI", "wyoming": "WY",
}


def _resolver_base_crimes(formato: str) -> tuple[Path, str]:
    fmt = formato.lower()
    arq_pq = BASE_CRIMES_SEM_EXT.with_suffix(".parquet")
    arq_csv = BASE_CRIMES_SEM_EXT.with_suffix(".csv")

    if fmt == "parquet":
        if not arq_pq.exists():
            raise FileNotFoundError(f"Base de crimes em Parquet não encontrada em '{arq_pq}'.")
        return arq_pq, "parquet"
    if fmt == "csv":
        if not arq_csv.exists():
            raise FileNotFoundError(f"Base de crimes em CSV não encontrada em '{arq_csv}'.")
        return arq_csv, "csv"
    if fmt == "auto":
        if arq_pq.exists():
            return arq_pq, "parquet"
        if arq_csv.exists():
            return arq_csv, "csv"
        raise FileNotFoundError(f"Base de crimes não encontrada em '{arq_pq}' nem em '{arq_csv}'.")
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


def _ler_df_polars(arq: Path, fmt: str) -> pl.DataFrame:
    if fmt == "parquet":
        return pl.read_parquet(arq)
    if fmt == "csv":
        return pl.read_csv(arq, infer_schema_length=10_000)
    raise ValueError(f"Formato não suportado no Polars: {fmt}")


def _log_etapa(
    etapa: str,
    ferramenta: str,
    modo: str,
    formato_entrada: str,
    formato_saida: str,
    tam_entrada_mb: float | None,
    tam_saida_mb: float | None,
    linhas: int,
    colunas: int,
    tempo_s: float,
    pico_mem_mb: float,
    mem_fim_mb: float | None = None,
    delta_mem_mb: float | None = None,
    detalhe: str = "",
) -> None:
    registrar_benchmark(
        etapa=etapa,
        ferramenta=ferramenta,
        modo=modo,
        formato_entrada=formato_entrada,
        formato_saida=formato_saida,
        tamanho_entrada_mb=tam_entrada_mb,
        tamanho_saida_mb=tam_saida_mb,
        linhas_saida=linhas,
        colunas_saida=colunas,
        tempo_s=tempo_s,
        pico_mem_mb=pico_mem_mb,
        mem_fim_mb=mem_fim_mb,
        delta_mem_mb=delta_mem_mb,
    )
    extra = f" | {detalhe}" if detalhe else ""
    delta_str = f" | delta={delta_mem_mb:+.2f}MB" if delta_mem_mb is not None else ""
    print(f"[{etapa}] ({ferramenta}/{modo}){extra} -> {tempo_s:.4f}s | pico={pico_mem_mb:.2f}MB{delta_str}")


def rodar_polars(engine: str = "auto", formato_entrada: str = "auto", formato_saida: str = "parquet") -> None:
    PASTA_PROC.mkdir(parents=True, exist_ok=True)
    arq_crimes, fmt_crimes = _resolver_base_crimes(formato_entrada)
    arqs_ts, fmt_ts = _buscar_arquivos_trends("time_series_US_", formato_entrada)
    arqs_reg, fmt_reg = _buscar_arquivos_trends("by_region_US_", formato_entrada)

    # 1. Leitura crimes
    tam_crimes_mb = tamanho_arquivo_mb(arq_crimes)
    with medir_bloco() as m1:
        df_crimes = _ler_df_polars(arq_crimes, fmt_crimes).with_columns(
            pl.col("year").cast(pl.Int64),
            pl.col("month").cast(pl.Utf8).str.strip_chars().str.to_lowercase(),
            pl.col("state_abb").str.strip_chars().str.to_uppercase(),
        )
    _log_etapa(
        "leitura_crimes", "polars", engine, fmt_crimes, "-",
        tam_crimes_mb, None, df_crimes.height, df_crimes.width,
        m1.tempo_s, m1.pico_mem_mb, m1.mem_fim_mb, m1.delta_mem_mb, f"{fmt_crimes} {tam_crimes_mb:.2f}MB"
    )

    # 2. Leitura trends time_series
    tam_ts_mb = tamanho_arquivo_mb(arqs_ts)
    with medir_bloco() as m2:
        frames_ts = [
            _ler_df_polars(arq, fmt_ts).select(
                pl.col("Time").cast(pl.Utf8).str.strip_chars().str.to_date("%Y-%m-%d", strict=False).alias("data_semana"),
                _limpar_indice_trends(pl.col("GTA 5")).alias("gta5_indice"),
            )
            for arq in arqs_ts
        ]
        df_ts_raw = pl.concat(frames_ts, how="diagonal_relaxed")
    _log_etapa(
        "leitura_trends_time_series", "polars", engine, fmt_ts, "-",
        tam_ts_mb, None, df_ts_raw.height, df_ts_raw.width,
        m2.tempo_s, m2.pico_mem_mb, m2.mem_fim_mb, m2.delta_mem_mb, f"{fmt_ts} {tam_ts_mb:.2f}MB"
    )

    # 3. Leitura trends by_region
    tam_reg_mb = tamanho_arquivo_mb(arqs_reg)
    with medir_bloco() as m3:
        frames_reg = []
        for arq in arqs_reg:
            ano_ref = _extrair_ano_arquivo(arq)
            col_nome = f"gta5_regiao_indice_{ano_ref}"
            lf = (
                _ler_df_polars(arq, fmt_reg)
                .with_columns(
                    pl.col("Region").cast(pl.Utf8).str.strip_chars().str.to_lowercase().alias("region_norm"),
                    _limpar_indice_trends(pl.col("GTA 5")).alias(col_nome),
                )
                .with_columns(pl.col("region_norm").replace(ESTADO_PARA_SIGLA).alias("state_abb"))
                .filter(pl.col("state_abb").is_in(list(ESTADO_PARA_SIGLA.values())))
                .select("state_abb", col_nome)
            )
            frames_reg.append(lf)
        df_reg_base = frames_reg[0]
        for outro in frames_reg[1:]:
            df_reg_base = df_reg_base.join(outro, on="state_abb", how="full", coalesce=True)
    _log_etapa(
        "leitura_trends_regiao", "polars", engine, fmt_reg, "-",
        tam_reg_mb, None, df_reg_base.height, df_reg_base.width,
        m3.tempo_s, m3.pico_mem_mb, m3.mem_fim_mb, m3.delta_mem_mb, f"{fmt_reg} {tam_reg_mb:.2f}MB"
    )

    # 4. Transformação / cruzamento em memória
    rotulo_entrada = "+".join(sorted({fmt_crimes, fmt_ts, fmt_reg}))
    tam_total_in = tamanho_arquivo_mb([arq_crimes] + arqs_ts + arqs_reg)
    with medir_bloco() as m4:
        mensal = (
            df_ts_raw.lazy()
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
        df_final = (
            df_crimes.lazy()
            .join(mensal, on=["year", "month"], how="left")
            .join(df_reg_base.lazy(), on="state_abb", how="left")
            .sort("date", "state_abb")
            .collect(engine=engine)
        )
    _log_etapa(
        "transformacao_cruzamento", "polars", engine, rotulo_entrada, "-",
        tam_total_in, None, df_final.height, df_final.width,
        m4.tempo_s, m4.pico_mem_mb, m4.mem_fim_mb, m4.delta_mem_mb, f"shape={df_final.shape}"
    )

    # 5. Escrita separada por formato escolhido
    fmt_out = formato_saida.lower()
    if fmt_out in ("parquet", "ambos"):
        arq_pq = SAIDA_CRUZADA_SEM_EXT.with_suffix(".parquet")
        with medir_bloco() as m_pq:
            df_final.write_parquet(arq_pq)
        tam_pq = tamanho_arquivo_mb(arq_pq)
        _log_etapa(
            "escrita_saida_parquet", "polars", engine, rotulo_entrada, "parquet",
            tam_total_in, tam_pq, df_final.height, df_final.width,
            m_pq.tempo_s, m_pq.pico_mem_mb, m_pq.mem_fim_mb, m_pq.delta_mem_mb, f"parquet {tam_pq:.2f}MB"
        )

    if fmt_out in ("csv", "ambos"):
        arq_csv = SAIDA_CRUZADA_SEM_EXT.with_suffix(".csv")
        with medir_bloco() as m_csv:
            df_final.write_csv(arq_csv)
        tam_csv = tamanho_arquivo_mb(arq_csv)
        _log_etapa(
            "escrita_saida_csv", "polars", engine, rotulo_entrada, "csv",
            tam_total_in, tam_csv, df_final.height, df_final.width,
            m_csv.tempo_s, m_csv.pico_mem_mb, m_csv.mem_fim_mb, m_csv.delta_mem_mb, f"csv {tam_csv:.2f}MB"
        )


def _sql_leitura_duckdb(arquivos: list[Path], fmt: str) -> str:
    lista_sql = [str(p).replace("\\", "/") for p in arquivos]
    if fmt == "parquet":
        return f"read_parquet('{lista_sql[0]}')" if len(lista_sql) == 1 else f"read_parquet({lista_sql}, union_by_name=true)"
    if fmt == "csv":
        return f"read_csv('{lista_sql[0]}', auto_detect=true)" if len(lista_sql) == 1 else f"read_csv({lista_sql}, union_by_name=true, auto_detect=true)"
    raise ValueError(f"Formato não suportado no DuckDB: {fmt}")


def rodar_duckdb(formato_entrada: str = "auto", formato_saida: str = "parquet") -> None:
    PASTA_PROC.mkdir(parents=True, exist_ok=True)
    arq_crimes, fmt_crimes = _resolver_base_crimes(formato_entrada)
    arqs_ts, fmt_ts = _buscar_arquivos_trends("time_series_US_", formato_entrada)
    arqs_reg, fmt_reg = _buscar_arquivos_trends("by_region_US_", formato_entrada)

    rotulo_entrada = "+".join(sorted({fmt_crimes, fmt_ts, fmt_reg}))
    tam_crimes_mb = tamanho_arquivo_mb(arq_crimes)
    tam_ts_mb = tamanho_arquivo_mb(arqs_ts)
    tam_reg_mb = tamanho_arquivo_mb(arqs_reg)
    tam_total_in = tamanho_arquivo_mb([arq_crimes] + arqs_ts + arqs_reg)

    crimes_expr = _sql_leitura_duckdb([arq_crimes], fmt_crimes)
    ts_expr = _sql_leitura_duckdb(arqs_ts, fmt_ts)

    con = duckdb.connect()
    try:
        with medir_bloco() as m1:
            con.execute(f"CREATE OR REPLACE TEMP TABLE tmp_crimes AS SELECT * FROM {crimes_expr};")
            n_c, m_c = con.execute(
                "SELECT COUNT(*), (SELECT COUNT(*) FROM (SELECT * FROM tmp_crimes LIMIT 0)) FROM tmp_crimes"
            ).fetchone()
        _log_etapa(
            "leitura_crimes", "duckdb", "sql", fmt_crimes, "-",
            tam_crimes_mb, None, n_c, m_c, m1.tempo_s, m1.pico_mem_mb, m1.mem_fim_mb, m1.delta_mem_mb
        )

        with medir_bloco() as m2:
            con.execute(f"CREATE OR REPLACE TEMP TABLE tmp_ts AS SELECT * FROM {ts_expr};")
            n_t, m_t = con.execute(
                "SELECT COUNT(*), (SELECT COUNT(*) FROM (SELECT * FROM tmp_ts LIMIT 0)) FROM tmp_ts"
            ).fetchone()
        _log_etapa(
            "leitura_trends_time_series", "duckdb", "sql", fmt_ts, "-",
            tam_ts_mb, None, n_t, m_t, m2.tempo_s, m2.pico_mem_mb, m2.mem_fim_mb, m2.delta_mem_mb
        )

        ctes_regiao = []
        joins_regiao = []
        cols_regiao = []
        with medir_bloco() as m3:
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

            query_cruzada = f"""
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
                    FROM tmp_ts
                ),
                ts_mensal AS (
                    SELECT
                        CAST(EXTRACT(YEAR FROM data_semana) AS BIGINT) AS year,
                        CASE EXTRACT(MONTH FROM data_semana)
                            WHEN 1 THEN 'january' WHEN 2 THEN 'february' WHEN 3 THEN 'march'
                            WHEN 4 THEN 'april' WHEN 5 THEN 'may' WHEN 6 THEN 'june'
                            WHEN 7 THEN 'july' WHEN 8 THEN 'august' WHEN 9 THEN 'september'
                            WHEN 10 THEN 'october' WHEN 11 THEN 'november' WHEN 12 THEN 'december'
                        END AS month,
                        ROUND(AVG(gta5_indice), 2) AS gta5_trends_media_mensal,
                        MAX(gta5_indice) AS gta5_trends_max_mensal
                    FROM ts_raw
                    WHERE data_semana IS NOT NULL AND EXTRACT(YEAR FROM data_semana) IN (2012, 2013, 2014)
                    GROUP BY 1, 2
                ),
                {",".join(ctes_regiao)}
                SELECT
                    c.*,
                    m.gta5_trends_media_mensal,
                    m.gta5_trends_max_mensal,
                    {", ".join(cols_regiao)}
                FROM tmp_crimes AS c
                LEFT JOIN ts_mensal AS m
                  ON CAST(c.year AS BIGINT) = m.year
                 AND LOWER(TRIM(CAST(c.month AS VARCHAR))) = m.month
                {" ".join(joins_regiao)}
                ORDER BY c.date, c.state_abb
            """
        _log_etapa(
            "leitura_trends_regiao", "duckdb", "sql", fmt_reg, "-",
            tam_reg_mb, None, len(arqs_reg), 2, m3.tempo_s, m3.pico_mem_mb, m3.mem_fim_mb, m3.delta_mem_mb
        )

        with medir_bloco() as m4:
            con.execute(f"CREATE OR REPLACE TEMP TABLE tmp_cruzada AS {query_cruzada};")
            linhas = con.execute("SELECT COUNT(*) FROM tmp_cruzada").fetchone()[0]
            colunas = len(con.execute("SELECT * FROM tmp_cruzada LIMIT 0").description)
        _log_etapa(
            "transformacao_cruzamento", "duckdb", "sql", rotulo_entrada, "-",
            tam_total_in, None, linhas, colunas, m4.tempo_s, m4.pico_mem_mb, m4.mem_fim_mb, m4.delta_mem_mb
        )

        fmt_out = formato_saida.lower()
        if fmt_out in ("parquet", "ambos"):
            arq_pq = SAIDA_CRUZADA_SEM_EXT.with_suffix(".parquet")
            arq_pq_sql = str(arq_pq).replace("\\", "/")
            with medir_bloco() as m_pq:
                con.execute(f"COPY tmp_cruzada TO '{arq_pq_sql}' (FORMAT PARQUET);")
            tam_pq = tamanho_arquivo_mb(arq_pq)
            _log_etapa(
                "escrita_saida_parquet", "duckdb", "sql", rotulo_entrada, "parquet",
                tam_total_in, tam_pq, linhas, colunas,
                m_pq.tempo_s, m_pq.pico_mem_mb, m_pq.mem_fim_mb, m_pq.delta_mem_mb, f"parquet {tam_pq:.2f}MB"
            )

        if fmt_out in ("csv", "ambos"):
            arq_csv = SAIDA_CRUZADA_SEM_EXT.with_suffix(".csv")
            arq_csv_sql = str(arq_csv).replace("\\", "/")
            with medir_bloco() as m_csv:
                con.execute(f"COPY tmp_cruzada TO '{arq_csv_sql}' (FORMAT CSV, HEADER TRUE);")
            tam_csv = tamanho_arquivo_mb(arq_csv)
            _log_etapa(
                "escrita_saida_csv", "duckdb", "sql", rotulo_entrada, "csv",
                tam_total_in, tam_csv, linhas, colunas,
                m_csv.tempo_s, m_csv.pico_mem_mb, m_csv.mem_fim_mb, m_csv.delta_mem_mb, f"csv {tam_csv:.2f}MB"
            )
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Cruza crimes mensais por estado (2012-2014) com Google Trends GTA 5.")
    parser.add_argument("modo", choices=["polars", "streaming", "duckdb"])
    parser.add_argument("--entrada", choices=["auto", "parquet", "csv"], default="auto")
    parser.add_argument("--saida", choices=["parquet", "csv", "ambos"], default="parquet")
    args = parser.parse_args()

    if args.modo == "polars":
        rodar_polars("auto", formato_entrada=args.entrada, formato_saida=args.saida)
    elif args.modo == "streaming":
        rodar_polars("streaming", formato_entrada=args.entrada, formato_saida=args.saida)
    elif args.modo == "duckdb":
        rodar_duckdb(formato_entrada=args.entrada, formato_saida=args.saida)


if __name__ == "__main__":
    main()