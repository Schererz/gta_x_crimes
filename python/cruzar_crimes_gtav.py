import argparse
from pathlib import Path

import duckdb
import polars as pl

from bench_utils import tamanho_arquivo_mb
from data_common import (
    ANOS_PADRAO,
    BASE_CRIMES_SEM_EXT,
    ESTADO_PARA_SIGLA,
    SAIDA_CRUZADA_SEM_EXT,
    SIGLAS_ESTADOS_VALIDOS,
    buscar_arquivos_trends,
    executar_com_medicao_e_log,
    expr_limpar_indice_trends,
    expr_numero_mes_para_nome,
    extrair_ano_arquivo,
    normalizar_anos,
    resolver_base_processada,
    scan_arquivo_polars,
    scan_lista_polars,
    sql_leitura_duckdb,
)


def _plano_crimes_lazy(arq_crimes: Path) -> pl.LazyFrame:
    return scan_arquivo_polars(arq_crimes).with_columns(
        pl.col("year").cast(pl.Int64, strict=False).alias("year"),
        pl.col("month").cast(pl.Utf8).str.strip_chars().str.to_lowercase().alias("month"),
        pl.col("date").cast(pl.Utf8).str.strip_chars().alias("date"),
        pl.col("state_abb").cast(pl.Utf8).str.strip_chars().str.to_uppercase().alias("state_abb"),
    )


def _plano_trends_mensal_lazy(arqs_ts: list[Path], anos: list[int]) -> pl.LazyFrame:
    return (
        scan_lista_polars(arqs_ts)
        .select(
            pl.col("Time").cast(pl.Utf8).str.strip_chars().str.to_date("%Y-%m-%d", strict=False).alias("data_semana"),
            expr_limpar_indice_trends(pl.col("GTA 5")).alias("gta5_indice"),
        )
        .filter(pl.col("data_semana").is_not_null())
        .with_columns(
            pl.col("data_semana").dt.year().cast(pl.Int64).alias("year"),
            expr_numero_mes_para_nome(pl.col("data_semana").dt.month()).alias("month"),
        )
        .filter(pl.col("year").is_in(anos))
        .group_by("year", "month")
        .agg(
            pl.col("gta5_indice").mean().round(2).alias("gta5_trends_media_mensal"),
            pl.col("gta5_indice").max().alias("gta5_trends_max_mensal"),
        )
    )


def _plano_trends_regiao_lazy(arqs_reg: list[Path]) -> pl.LazyFrame:
    frames_longos: list[pl.LazyFrame] = []

    for arq in arqs_reg:
        ano_ref = extrair_ano_arquivo(arq)
        lf_ano = (
            scan_arquivo_polars(arq)
            .with_columns(
                pl.col("Region")
                .cast(pl.Utf8)
                .str.strip_chars()
                .str.to_lowercase()
                .replace(ESTADO_PARA_SIGLA, default=None)
                .cast(pl.Utf8)
                .str.strip_chars()
                .str.to_uppercase()
                .alias("state_abb"),
                expr_limpar_indice_trends(pl.col("GTA 5")).alias("indice_regiao"),
            )
            .filter(pl.col("state_abb").is_in(SIGLAS_ESTADOS_VALIDOS))
            .group_by("state_abb")
            .agg(pl.col("indice_regiao").mean().alias("indice_regiao"))
            .with_columns(pl.lit(ano_ref).cast(pl.Int64).alias("ano_ref"))
            .select("state_abb", "ano_ref", "indice_regiao")
        )
        frames_longos.append(lf_ano)

    uniao = pl.concat(frames_longos, how="diagonal_relaxed")
    anos_ordenados = sorted({extrair_ano_arquivo(a) for a in arqs_reg})

    expressoes_pivot: list[pl.Expr] = [
        pl.col("indice_regiao")
        .filter(pl.col("ano_ref") == ano)
        .first()
        .alias(f"gta5_regiao_indice_{ano}")
        for ano in anos_ordenados
    ]
    return uniao.group_by("state_abb").agg(expressoes_pivot)


def _escrever_saida_cruzada_polars(
    df_final: pl.DataFrame,
    formato_saida: str,
    engine: str,
    rotulo_entrada: str,
    tam_total_in: float | None,
    saida_sem_ext: Path,
) -> None:
    fmt_out = formato_saida.lower()
    if fmt_out in ("parquet", "ambos"):
        arq_pq = saida_sem_ext.with_suffix(".parquet")
        executar_com_medicao_e_log(
            etapa="escrita_saida_parquet",
            ferramenta="polars",
            modo=engine,
            formato_entrada=rotulo_entrada,
            formato_saida="parquet",
            tam_entrada_mb=tam_total_in,
            fn_acao=lambda: df_final.write_parquet(arq_pq),
            fn_tam_saida=lambda _: tamanho_arquivo_mb(arq_pq),
            fn_dimensoes=lambda _: (df_final.height, df_final.width),
            detalhe=f"parquet -> {arq_pq.name}",
        )

    if fmt_out in ("csv", "ambos"):
        arq_csv = saida_sem_ext.with_suffix(".csv")
        executar_com_medicao_e_log(
            etapa="escrita_saida_csv",
            ferramenta="polars",
            modo=engine,
            formato_entrada=rotulo_entrada,
            formato_saida="csv",
            tam_entrada_mb=tam_total_in,
            fn_acao=lambda: df_final.write_csv(arq_csv),
            fn_tam_saida=lambda _: tamanho_arquivo_mb(arq_csv),
            fn_dimensoes=lambda _: (df_final.height, df_final.width),
            detalhe=f"csv -> {arq_csv.name}",
        )


def rodar_polars(
    engine: str = "auto",
    formato_entrada: str = "auto",
    formato_saida: str = "parquet",
    anos: list[int] | None = None,
    base_crimes_sem_ext: Path = BASE_CRIMES_SEM_EXT,
    saida_sem_ext: Path = SAIDA_CRUZADA_SEM_EXT,
    pasta_raw: Path | None = None,
) -> pl.DataFrame:
    anos_alvo = normalizar_anos(anos)
    saida_sem_ext.parent.mkdir(parents=True, exist_ok=True)
    raw_dir = pasta_raw or (saida_sem_ext.parent.parent / "raw")

    arq_crimes, fmt_crimes = resolver_base_processada(
        base_crimes_sem_ext, formato_entrada, rotulo_base="Base de crimes"
    )
    arqs_ts, fmt_ts = buscar_arquivos_trends("time_series_US_", formato_entrada, anos=None, pasta_raw=raw_dir)
    arqs_reg, fmt_reg = buscar_arquivos_trends("by_region_US_", formato_entrada, anos=anos_alvo, pasta_raw=raw_dir)

    rotulo_entrada = "+".join(sorted({fmt_crimes, fmt_ts, fmt_reg}))
    tam_total_in = tamanho_arquivo_mb([arq_crimes] + arqs_ts + arqs_reg)

    lf_crimes = _plano_crimes_lazy(arq_crimes)
    lf_mensal = _plano_trends_mensal_lazy(arqs_ts, anos_alvo)
    lf_regiao = _plano_trends_regiao_lazy(arqs_reg)

    lf_final = (
        lf_crimes.join(lf_mensal, on=["year", "month"], how="left")
        .join(lf_regiao, on="state_abb", how="left")
        .sort("date", "state_abb")
    )

    df_final: pl.DataFrame = executar_com_medicao_e_log(
        etapa="transformacao_cruzamento",
        ferramenta="polars",
        modo=engine,
        formato_entrada=rotulo_entrada,
        formato_saida="-",
        tam_entrada_mb=tam_total_in,
        fn_acao=lambda: lf_final.collect(engine=engine),
        fn_dimensoes=lambda df: (df.height, df.width),
        detalhe=f"anos={anos_alvo}",
    )

    _escrever_saida_cruzada_polars(
        df_final=df_final,
        formato_saida=formato_saida,
        engine=engine,
        rotulo_entrada=rotulo_entrada,
        tam_total_in=tam_total_in,
        saida_sem_ext=saida_sem_ext,
    )
    return df_final


def _sql_limpar_indice_trends(col_sql: str) -> str:
    return (
        f"COALESCE(CASE WHEN TRIM(CAST({col_sql} AS VARCHAR)) = '<1' THEN 0.5 "
        f"ELSE TRY_CAST(TRIM(CAST({col_sql} AS VARCHAR)) AS DOUBLE) END, 0.0)"
    )


def rodar_duckdb(
    formato_entrada: str = "auto",
    formato_saida: str = "parquet",
    anos: list[int] | None = None,
    base_crimes_sem_ext: Path = BASE_CRIMES_SEM_EXT,
    saida_sem_ext: Path = SAIDA_CRUZADA_SEM_EXT,
    pasta_raw: Path | None = None,
) -> tuple[int, int]:
    anos_alvo = normalizar_anos(anos)
    saida_sem_ext.parent.mkdir(parents=True, exist_ok=True)
    raw_dir = pasta_raw or (saida_sem_ext.parent.parent / "raw")

    arq_crimes, fmt_crimes = resolver_base_processada(
        base_crimes_sem_ext, formato_entrada, rotulo_base="Base de crimes"
    )
    arqs_ts, fmt_ts = buscar_arquivos_trends("time_series_US_", formato_entrada, anos=None, pasta_raw=raw_dir)
    arqs_reg, fmt_reg = buscar_arquivos_trends("by_region_US_", formato_entrada, anos=anos_alvo, pasta_raw=raw_dir)

    rotulo_entrada = "+".join(sorted({fmt_crimes, fmt_ts, fmt_reg}))
    tam_total_in = tamanho_arquivo_mb([arq_crimes] + arqs_ts + arqs_reg)

    crimes_expr = sql_leitura_duckdb([arq_crimes])
    ts_expr = sql_leitura_duckdb(arqs_ts)
    anos_sql = ", ".join(str(a) for a in anos_alvo)

    valores_estados_sql = ", ".join(
        f"('{nome}', '{sigla}')" for nome, sigla in sorted(ESTADO_PARA_SIGLA.items())
    )

    unions_reg: list[str] = []
    anos_reg_ordenados = sorted({extrair_ano_arquivo(a) for a in arqs_reg})
    for arq in arqs_reg:
        ano_ref = extrair_ano_arquivo(arq)
        reg_expr = sql_leitura_duckdb([arq])
        unions_reg.append(
            f"""
            SELECT
                m.sigla AS state_abb,
                {int(ano_ref)}::BIGINT AS ano_ref,
                AVG({_sql_limpar_indice_trends('"GTA 5"')})::DOUBLE AS indice_regiao
            FROM {reg_expr} AS r
            JOIN (VALUES {valores_estados_sql}) AS m(nome_estado, sigla)
              ON LOWER(TRIM(CAST(r."Region" AS VARCHAR))) = m.nome_estado
            GROUP BY 1, 2
            """
        )

    cols_pivot_sql = ",\n                    ".join(
        f"MAX(CASE WHEN ano_ref = {ano} THEN indice_regiao END) AS gta5_regiao_indice_{ano}"
        for ano in anos_reg_ordenados
    )

    con = duckdb.connect()
    try:
        def _exec_cruzamento() -> tuple[int, int]:
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE tmp_cruzada AS
                WITH
                crimes_norm AS (
                    SELECT
                        *,
                        TRY_CAST(year AS BIGINT) AS year_norm,
                        LOWER(TRIM(CAST(month AS VARCHAR))) AS month_norm,
                        UPPER(TRIM(CAST(state_abb AS VARCHAR))) AS state_abb_norm
                    FROM {crimes_expr}
                ),
                ts_mensal AS (
                    SELECT
                        EXTRACT(YEAR FROM TRY_CAST("Time" AS DATE))::BIGINT AS year,
                        CASE EXTRACT(MONTH FROM TRY_CAST("Time" AS DATE))
                            WHEN 1 THEN 'january' WHEN 2 THEN 'february' WHEN 3 THEN 'march'
                            WHEN 4 THEN 'april' WHEN 5 THEN 'may' WHEN 6 THEN 'june'
                            WHEN 7 THEN 'july' WHEN 8 THEN 'august' WHEN 9 THEN 'september'
                            WHEN 10 THEN 'october' WHEN 11 THEN 'november' WHEN 12 THEN 'december'
                        END AS month,
                        ROUND(AVG({_sql_limpar_indice_trends('"GTA 5"')}), 2) AS gta5_trends_media_mensal,
                        MAX({_sql_limpar_indice_trends('"GTA 5"')}) AS gta5_trends_max_mensal
                    FROM {ts_expr}
                    WHERE TRY_CAST("Time" AS DATE) IS NOT NULL
                      AND EXTRACT(YEAR FROM TRY_CAST("Time" AS DATE)) IN ({anos_sql})
                    GROUP BY 1, 2
                ),
                reg_longo AS (
                    {" UNION ALL ".join(unions_reg)}
                ),
                reg_pivot AS (
                    SELECT
                        state_abb,
                        {cols_pivot_sql}
                    FROM reg_longo
                    GROUP BY state_abb
                )
                SELECT
                    c.* EXCLUDE (year_norm, month_norm, state_abb_norm),
                    m.gta5_trends_media_mensal,
                    m.gta5_trends_max_mensal,
                    r.* EXCLUDE (state_abb)
                FROM crimes_norm AS c
                LEFT JOIN ts_mensal AS m
                  ON c.year_norm = m.year
                 AND c.month_norm = m.month
                LEFT JOIN reg_pivot AS r
                  ON c.state_abb_norm = r.state_abb
                ORDER BY c.date, c.state_abb_norm;
                """
            )
            linhas = int(con.execute("SELECT COUNT(*) FROM tmp_cruzada").fetchone()[0])
            colunas = int(len(con.execute("SELECT * FROM tmp_cruzada LIMIT 0").description))
            return linhas, colunas

        linhas, colunas = executar_com_medicao_e_log(
            etapa="transformacao_cruzamento",
            ferramenta="duckdb",
            modo="sql",
            formato_entrada=rotulo_entrada,
            formato_saida="-",
            tam_entrada_mb=tam_total_in,
            fn_acao=_exec_cruzamento,
            fn_dimensoes=lambda dims: dims,
            detalhe=f"anos={anos_alvo}",
        )

        fmt_out = formato_saida.lower()
        if fmt_out in ("parquet", "ambos"):
            arq_pq = saida_sem_ext.with_suffix(".parquet")
            arq_pq_sql = str(arq_pq).replace("\\", "/").replace("'", "''")
            executar_com_medicao_e_log(
                etapa="escrita_saida_parquet",
                ferramenta="duckdb",
                modo="sql",
                formato_entrada=rotulo_entrada,
                formato_saida="parquet",
                tam_entrada_mb=tam_total_in,
                fn_acao=lambda: con.execute(f"COPY tmp_cruzada TO '{arq_pq_sql}' (FORMAT PARQUET);"),
                fn_tam_saida=lambda _: tamanho_arquivo_mb(arq_pq),
                fn_dimensoes=lambda _: (linhas, colunas),
                detalhe=f"parquet -> {arq_pq.name}",
            )

        if fmt_out in ("csv", "ambos"):
            arq_csv = saida_sem_ext.with_suffix(".csv")
            arq_csv_sql = str(arq_csv).replace("\\", "/").replace("'", "''")
            executar_com_medicao_e_log(
                etapa="escrita_saida_csv",
                ferramenta="duckdb",
                modo="sql",
                formato_entrada=rotulo_entrada,
                formato_saida="csv",
                tam_entrada_mb=tam_total_in,
                fn_acao=lambda: con.execute(f"COPY tmp_cruzada TO '{arq_csv_sql}' (FORMAT CSV, HEADER TRUE);"),
                fn_tam_saida=lambda _: tamanho_arquivo_mb(arq_csv),
                fn_dimensoes=lambda _: (linhas, colunas),
                detalhe=f"csv -> {arq_csv.name}",
            )

        return linhas, colunas
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Cruza crimes mensais por estado com Google Trends GTA 5.")
    parser.add_argument("modo", choices=["polars", "streaming", "duckdb"])
    parser.add_argument("--entrada", choices=["auto", "parquet", "csv"], default="auto")
    parser.add_argument("--saida", choices=["parquet", "csv", "ambos"], default="parquet")
    parser.add_argument("--anos", type=int, nargs="+", default=ANOS_PADRAO)
    args = parser.parse_args()

    if args.modo == "polars":
        rodar_polars("auto", formato_entrada=args.entrada, formato_saida=args.saida, anos=args.anos)
    elif args.modo == "streaming":
        rodar_polars("streaming", formato_entrada=args.entrada, formato_saida=args.saida, anos=args.anos)
    elif args.modo == "duckdb":
        rodar_duckdb(formato_entrada=args.entrada, formato_saida=args.saida, anos=args.anos)


if __name__ == "__main__":
    main()