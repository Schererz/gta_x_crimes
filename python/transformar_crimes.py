import argparse
from pathlib import Path

import duckdb
import polars as pl

from bench_utils import tamanho_arquivo_mb
from data_common import (
    ANOS_PADRAO,
    COLUNAS_CRIME,
    CSV_SCHEMA_OVERRIDES_CRIMES,
    FORA_ESCOPO_ESTADOS,
    SAIDA_CRIMES_SEM_EXT,
    executar_com_medicao_e_log,
    normalizar_anos,
    resolver_arquivos_crimes,
    scan_lista_polars,
    sql_leitura_duckdb,
)

DUCKDB_SCHEMA_CRIMES_SQL = (
    "{'zip_code': 'VARCHAR', 'state_abb': 'VARCHAR', "
    "'state': 'VARCHAR', 'month': 'VARCHAR', 'date': 'VARCHAR'}"
)


def _plano_transformacao_polars(arquivos: list[Path], anos: list[int]) -> pl.LazyFrame:
    lf = scan_lista_polars(arquivos, schema_overrides=CSV_SCHEMA_OVERRIDES_CRIMES)

    return (
        lf.with_columns(
            pl.col("year").cast(pl.Int64, strict=False).alias("year"),
            pl.col("month").cast(pl.Utf8).str.strip_chars().str.to_lowercase().alias("month"),
            pl.col("date").cast(pl.Utf8).str.strip_chars().alias("date"),
            pl.col("state_abb").cast(pl.Utf8).str.strip_chars().str.to_uppercase().alias("state_abb"),
            pl.col("state").cast(pl.Utf8).str.strip_chars().str.to_lowercase().alias("state_norm"),
        )
        .filter(
            pl.col("year").is_in(anos)
            & pl.col("state_abb").is_not_null()
            & (pl.col("state_abb") != "")
            & (~pl.col("state_abb").is_in(FORA_ESCOPO_ESTADOS))
        )
        .with_columns(
            *[pl.col(c).cast(pl.Int64, strict=False).fill_null(0).alias(c) for c in COLUNAS_CRIME]
        )
        .group_by("date", "year", "month", "state_abb")
        .agg(
            pl.col("state_norm").drop_nulls().first().alias("state"),
            pl.len().cast(pl.Int64).alias("qtd_agencias_linhas"),
            *[pl.col(c).sum().cast(pl.Int64).alias(c) for c in COLUNAS_CRIME],
        )
        .select(
            "date",
            "year",
            "month",
            "state_abb",
            "state",
            "qtd_agencias_linhas",
            *COLUNAS_CRIME,
        )
        .sort("date", "state_abb")
    )


def _escrever_saida_polars(
    df_proc: pl.DataFrame,
    formato_saida: str,
    engine: str,
    fmt_entrada: str,
    tam_entrada_mb: float | None,
    saida_sem_ext: Path,
) -> None:
    fmt_out = formato_saida.lower()
    if fmt_out in ("parquet", "ambos"):
        arq_pq = saida_sem_ext.with_suffix(".parquet")
        executar_com_medicao_e_log(
            etapa="escrita_crimes_parquet",
            ferramenta="polars",
            modo=engine,
            formato_entrada=fmt_entrada,
            formato_saida="parquet",
            tam_entrada_mb=tam_entrada_mb,
            fn_acao=lambda: df_proc.write_parquet(arq_pq),
            fn_tam_saida=lambda _: tamanho_arquivo_mb(arq_pq),
            fn_dimensoes=lambda _: (df_proc.height, df_proc.width),
            detalhe=f"parquet -> {arq_pq.name}",
        )

    if fmt_out in ("csv", "ambos"):
        arq_csv = saida_sem_ext.with_suffix(".csv")
        executar_com_medicao_e_log(
            etapa="escrita_crimes_csv",
            ferramenta="polars",
            modo=engine,
            formato_entrada=fmt_entrada,
            formato_saida="csv",
            tam_entrada_mb=tam_entrada_mb,
            fn_acao=lambda: df_proc.write_csv(arq_csv),
            fn_tam_saida=lambda _: tamanho_arquivo_mb(arq_csv),
            fn_dimensoes=lambda _: (df_proc.height, df_proc.width),
            detalhe=f"csv -> {arq_csv.name}",
        )


def rodar_polars(
    engine: str = "auto",
    formato_entrada: str = "auto",
    formato_saida: str = "parquet",
    anos: list[int] | None = None,
    pasta_raw: Path | None = None,
    saida_sem_ext: Path = SAIDA_CRIMES_SEM_EXT,
) -> pl.DataFrame:
    anos_alvo = normalizar_anos(anos)
    saida_sem_ext.parent.mkdir(parents=True, exist_ok=True)
    arquivos, fmt_entrada = resolver_arquivos_crimes(
        formato_entrada,
        anos=anos_alvo,
        pasta_raw=pasta_raw or (saida_sem_ext.parent.parent / "raw"),
    )
    tam_entrada_mb = tamanho_arquivo_mb(arquivos)

    lf_plano = _plano_transformacao_polars(arquivos, anos_alvo)

    df_proc: pl.DataFrame = executar_com_medicao_e_log(
        etapa="transformacao_agregacao_crimes",
        ferramenta="polars",
        modo=engine,
        formato_entrada=fmt_entrada,
        formato_saida="-",
        tam_entrada_mb=tam_entrada_mb,
        fn_acao=lambda: lf_plano.collect(engine=engine),
        fn_dimensoes=lambda df: (df.height, df.width),
        detalhe=f"anos={anos_alvo}",
    )

    _escrever_saida_polars(
        df_proc=df_proc,
        formato_saida=formato_saida,
        engine=engine,
        fmt_entrada=fmt_entrada,
        tam_entrada_mb=tam_entrada_mb,
        saida_sem_ext=saida_sem_ext,
    )
    return df_proc


def rodar_duckdb(
    formato_entrada: str = "auto",
    formato_saida: str = "parquet",
    anos: list[int] | None = None,
    pasta_raw: Path | None = None,
    saida_sem_ext: Path = SAIDA_CRIMES_SEM_EXT,
) -> tuple[int, int]:
    anos_alvo = normalizar_anos(anos)
    saida_sem_ext.parent.mkdir(parents=True, exist_ok=True)
    arquivos, fmt_entrada = resolver_arquivos_crimes(
        formato_entrada,
        anos=anos_alvo,
        pasta_raw=pasta_raw or (saida_sem_ext.parent.parent / "raw"),
    )
    tam_entrada_mb = tamanho_arquivo_mb(arquivos)
    leitura_sql = sql_leitura_duckdb(arquivos, schema_sql=DUCKDB_SCHEMA_CRIMES_SQL)

    anos_sql = ", ".join(str(a) for a in anos_alvo)
    fora_sql = ", ".join(f"'{s}'" for s in FORA_ESCOPO_ESTADOS)
    somas_sql = ",\n                    ".join(
        f"COALESCE(SUM(TRY_CAST({c} AS BIGINT)), 0)::BIGINT AS {c}" for c in COLUNAS_CRIME
    )
    cols_select_sql = ",\n                        ".join(COLUNAS_CRIME)

    con = duckdb.connect()
    try:
        def _exec_agregacao() -> tuple[int, int]:
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE tmp_agregado AS
                WITH base_limpa AS (
                    SELECT
                        NULLIF(TRIM(CAST(date AS VARCHAR)), '') AS date,
                        TRY_CAST(year AS BIGINT) AS year,
                        LOWER(NULLIF(TRIM(CAST(month AS VARCHAR)), '')) AS month,
                        UPPER(NULLIF(TRIM(CAST(state_abb AS VARCHAR)), '')) AS state_abb,
                        LOWER(NULLIF(TRIM(CAST(state AS VARCHAR)), '')) AS state_norm,
                        {cols_select_sql}
                    FROM {leitura_sql}
                )
                SELECT
                    date,
                    year,
                    month,
                    state_abb,
                    MIN(state_norm) FILTER (WHERE state_norm IS NOT NULL) AS state,
                    COUNT(*)::BIGINT AS qtd_agencias_linhas,
                    {somas_sql}
                FROM base_limpa
                WHERE year IN ({anos_sql})
                  AND state_abb IS NOT NULL
                  AND state_abb NOT IN ({fora_sql})
                GROUP BY date, year, month, state_abb
                ORDER BY date, state_abb;
                """
            )
            linhas = int(con.execute("SELECT COUNT(*) FROM tmp_agregado").fetchone()[0])
            colunas = int(len(con.execute("SELECT * FROM tmp_agregado LIMIT 0").description))
            return linhas, colunas

        linhas, colunas = executar_com_medicao_e_log(
            etapa="transformacao_agregacao_crimes",
            ferramenta="duckdb",
            modo="sql",
            formato_entrada=fmt_entrada,
            formato_saida="-",
            tam_entrada_mb=tam_entrada_mb,
            fn_acao=_exec_agregacao,
            fn_dimensoes=lambda dims: dims,
            detalhe=f"anos={anos_alvo}",
        )

        fmt_out = formato_saida.lower()
        if fmt_out in ("parquet", "ambos"):
            arq_pq = saida_sem_ext.with_suffix(".parquet")
            arq_pq_sql = str(arq_pq).replace("\\", "/").replace("'", "''")
            executar_com_medicao_e_log(
                etapa="escrita_crimes_parquet",
                ferramenta="duckdb",
                modo="sql",
                formato_entrada=fmt_entrada,
                formato_saida="parquet",
                tam_entrada_mb=tam_entrada_mb,
                fn_acao=lambda: con.execute(f"COPY tmp_agregado TO '{arq_pq_sql}' (FORMAT PARQUET);"),
                fn_tam_saida=lambda _: tamanho_arquivo_mb(arq_pq),
                fn_dimensoes=lambda _: (linhas, colunas),
                detalhe=f"parquet -> {arq_pq.name}",
            )

        if fmt_out in ("csv", "ambos"):
            arq_csv = saida_sem_ext.with_suffix(".csv")
            arq_csv_sql = str(arq_csv).replace("\\", "/").replace("'", "''")
            executar_com_medicao_e_log(
                etapa="escrita_crimes_csv",
                ferramenta="duckdb",
                modo="sql",
                formato_entrada=fmt_entrada,
                formato_saida="csv",
                tam_entrada_mb=tam_entrada_mb,
                fn_acao=lambda: con.execute(f"COPY tmp_agregado TO '{arq_csv_sql}' (FORMAT CSV, HEADER TRUE);"),
                fn_tam_saida=lambda _: tamanho_arquivo_mb(arq_csv),
                fn_dimensoes=lambda _: (linhas, colunas),
                detalhe=f"csv -> {arq_csv.name}",
            )

        return linhas, colunas
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Transformação e benchmark de crimes EUA por período e estado."
    )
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