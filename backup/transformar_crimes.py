import argparse
from pathlib import Path

import duckdb
import polars as pl

from bench_utils import medir_bloco, registrar_benchmark, tamanho_arquivo_mb

RAIZ = Path(__file__).resolve().parent.parent
PASTA_RAW = RAIZ / "data" / "raw"
PASTA_PROC = RAIZ / "data" / "processed"

ANOS_PADRAO = [2012, 2013, 2014]
SAIDA_SEM_EXT = PASTA_PROC / "crimes_mensal_estado_2012_2014"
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


def _resolver_arquivos_crimes(formato: str, anos: list[int] | None = None) -> tuple[list[Path], str]:
    anos_alvo = anos or ANOS_PADRAO
    fmt = formato.lower()
    arquivos: list[Path] = []
    formatos_usados: set[str] = set()

    for ano in anos_alvo:
        arq_pq = PASTA_RAW / f"offenses_known_monthly_{ano}.parquet"
        arq_csv = PASTA_RAW / f"offenses_known_monthly_{ano}.csv"

        if fmt == "parquet":
            if not arq_pq.exists():
                raise FileNotFoundError(f"Arquivo Parquet não encontrado: {arq_pq}")
            arquivos.append(arq_pq)
            formatos_usados.add("parquet")
        elif fmt == "csv":
            if not arq_csv.exists():
                raise FileNotFoundError(f"Arquivo CSV não encontrado: {arq_csv}")
            arquivos.append(arq_csv)
            formatos_usados.add("csv")
        elif fmt == "auto":
            if arq_pq.exists():
                arquivos.append(arq_pq)
                formatos_usados.add("parquet")
            elif arq_csv.exists():
                arquivos.append(arq_csv)
                formatos_usados.add("csv")
            else:
                raise FileNotFoundError(
                    f"Nenhum arquivo encontrado para {ano} em '{arq_pq}' ou '{arq_csv}'."
                )
        else:
            raise ValueError(f"Formato de entrada inválido: {formato}")

    rotulo_fmt = "+".join(sorted(formatos_usados)) if formatos_usados else fmt
    return arquivos, rotulo_fmt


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


def _ler_brutos_polars(arquivos: list[Path], engine: str) -> pl.DataFrame:
    frames: list[pl.DataFrame] = []
    for arq in arquivos:
        if arq.suffix.lower() == ".parquet":
            lf = pl.scan_parquet(arq)
        elif arq.suffix.lower() == ".csv":
            lf = pl.scan_csv(
                arq,
                infer_schema_length=10_000,
                null_values=["NA", ""],
                schema_overrides={"zip_code": pl.String},
            )
        else:
            raise ValueError(f"Extensão não suportada: {arq.suffix}")
        frames.append(lf.collect(engine=engine))

    if len(frames) == 1:
        return frames[0]
    return pl.concat(frames, how="diagonal_relaxed")


def rodar_polars(
    engine: str = "auto",
    formato_entrada: str = "auto",
    formato_saida: str = "parquet",
) -> None:
    PASTA_PROC.mkdir(parents=True, exist_ok=True)
    arquivos, fmt_entrada = _resolver_arquivos_crimes(formato_entrada)
    tam_entrada_mb = tamanho_arquivo_mb(arquivos)

    # 1. Leitura
    with medir_bloco() as m_read:
        df_bruto = _ler_brutos_polars(arquivos, engine)
    _log_etapa(
        "leitura_crimes_brutos",
        "polars",
        engine,
        fmt_entrada,
        "-",
        tam_entrada_mb,
        None,
        df_bruto.height,
        df_bruto.width,
        m_read.tempo_s,
        m_read.pico_mem_mb,
        m_read.mem_fim_mb,
        m_read.delta_mem_mb,
        f"{fmt_entrada} {tam_entrada_mb:.2f}MB",
    )

    # 2. Transformação e agregação
    with medir_bloco() as m_proc:
        df_proc = (
            df_bruto.lazy()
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
            .collect(engine=engine)
        )
    _log_etapa(
        "transformacao_agregacao_crimes",
        "polars",
        engine,
        fmt_entrada,
        "-",
        tam_entrada_mb,
        None,
        df_proc.height,
        df_proc.width,
        m_proc.tempo_s,
        m_proc.pico_mem_mb,
        m_proc.mem_fim_mb,
        m_proc.delta_mem_mb,
        f"shape={df_proc.shape}",
    )

    # 3. Escrita por formato escolhido
    fmt_out = formato_saida.lower()
    if fmt_out in ("parquet", "ambos"):
        arq_pq = SAIDA_SEM_EXT.with_suffix(".parquet")
        with medir_bloco() as m_pq:
            df_proc.write_parquet(arq_pq)
        tam_pq = tamanho_arquivo_mb(arq_pq)
        _log_etapa(
            "escrita_crimes_parquet",
            "polars",
            engine,
            fmt_entrada,
            "parquet",
            tam_entrada_mb,
            tam_pq,
            df_proc.height,
            df_proc.width,
            m_pq.tempo_s,
            m_pq.pico_mem_mb,
            m_pq.mem_fim_mb,
            m_pq.delta_mem_mb,
            f"parquet {tam_pq:.2f}MB",
        )

    if fmt_out in ("csv", "ambos"):
        arq_csv = SAIDA_SEM_EXT.with_suffix(".csv")
        with medir_bloco() as m_csv:
            df_proc.write_csv(arq_csv)
        tam_csv = tamanho_arquivo_mb(arq_csv)
        _log_etapa(
            "escrita_crimes_csv",
            "polars",
            engine,
            fmt_entrada,
            "csv",
            tam_entrada_mb,
            tam_csv,
            df_proc.height,
            df_proc.width,
            m_csv.tempo_s,
            m_csv.pico_mem_mb,
            m_csv.mem_fim_mb,
            m_csv.delta_mem_mb,
            f"csv {tam_csv:.2f}MB",
        )


def _sql_leitura_duckdb(arquivos: list[Path]) -> str:
    extensoes = {p.suffix.lower() for p in arquivos}
    lista_sql = [str(p).replace("\\", "/") for p in arquivos]
    if extensoes == {".parquet"}:
        return f"read_parquet('{lista_sql[0]}')" if len(lista_sql) == 1 else f"read_parquet({lista_sql}, union_by_name=true)"
    if extensoes == {".csv"}:
        return f"read_csv('{lista_sql[0]}', auto_detect=true)" if len(lista_sql) == 1 else f"read_csv({lista_sql}, union_by_name=true, auto_detect=true)"
    raise ValueError(f"Mistura de extensões não suportada no DuckDB: {extensoes}")


def rodar_duckdb(
    formato_entrada: str = "auto",
    formato_saida: str = "parquet",
) -> None:
    PASTA_PROC.mkdir(parents=True, exist_ok=True)
    arquivos, fmt_entrada = _resolver_arquivos_crimes(formato_entrada)
    tam_entrada_mb = tamanho_arquivo_mb(arquivos)
    leitura_sql = _sql_leitura_duckdb(arquivos)

    somas_sql = ",\n                ".join(
        f"COALESCE(SUM(CAST({c} AS BIGINT)), 0) AS {c}" for c in COLUNAS_CRIME
    )

    con = duckdb.connect()
    try:
        # 1. Leitura
        with medir_bloco() as m_read:
            con.execute(f"CREATE OR REPLACE TEMP TABLE tmp_bruto AS SELECT * FROM {leitura_sql};")
            n_bruto, m_bruto = con.execute(
                "SELECT COUNT(*), (SELECT COUNT(*) FROM (SELECT * FROM tmp_bruto LIMIT 0)) FROM tmp_bruto"
            ).fetchone()
        _log_etapa(
            "leitura_crimes_brutos",
            "duckdb",
            "sql",
            fmt_entrada,
            "-",
            tam_entrada_mb,
            None,
            int(n_bruto),
            int(m_bruto),
            m_read.tempo_s,
            m_read.pico_mem_mb,
            m_read.mem_fim_mb,
            m_read.delta_mem_mb,
            f"{fmt_entrada} {tam_entrada_mb:.2f}MB",
        )

        # 2. Transformação e agregação
        with medir_bloco() as m_proc:
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE tmp_agregado AS
                SELECT
                    date,
                    year,
                    month,
                    UPPER(TRIM(state_abb)) AS state_abb,
                    LOWER(TRIM(state)) AS state,
                    COUNT(*) AS qtd_agencias_linhas,
                    {somas_sql}
                FROM tmp_bruto
                WHERE year IN (2012, 2013, 2014)
                  AND state_abb IS NOT NULL
                  AND UPPER(TRIM(state_abb)) NOT IN ('CZ', 'DC', 'GU', 'NA', 'PR')
                GROUP BY date, year, month, UPPER(TRIM(state_abb)), LOWER(TRIM(state))
                ORDER BY date, state_abb;
                """
            )
            linhas = int(con.execute("SELECT COUNT(*) FROM tmp_agregado").fetchone()[0])
            colunas = int(len(con.execute("SELECT * FROM tmp_agregado LIMIT 0").description))
        _log_etapa(
            "transformacao_agregacao_crimes",
            "duckdb",
            "sql",
            fmt_entrada,
            "-",
            tam_entrada_mb,
            None,
            linhas,
            colunas,
            m_proc.tempo_s,
            m_proc.pico_mem_mb,
            m_proc.mem_fim_mb,
            m_proc.delta_mem_mb,
            f"shape=({linhas}, {colunas})",
        )

        # 3. Escrita por formato escolhido
        fmt_out = formato_saida.lower()
        if fmt_out in ("parquet", "ambos"):
            arq_pq = SAIDA_SEM_EXT.with_suffix(".parquet")
            arq_pq_sql = str(arq_pq).replace("\\", "/")
            with medir_bloco() as m_pq:
                con.execute(f"COPY tmp_agregado TO '{arq_pq_sql}' (FORMAT PARQUET);")
            tam_pq = tamanho_arquivo_mb(arq_pq)
            _log_etapa(
                "escrita_crimes_parquet",
                "duckdb",
                "sql",
                fmt_entrada,
                "parquet",
                tam_entrada_mb,
                tam_pq,
                linhas,
                colunas,
                m_pq.tempo_s,
                m_pq.pico_mem_mb,
                m_pq.mem_fim_mb,
                m_pq.delta_mem_mb,
                f"parquet {tam_pq:.2f}MB",
            )

        if fmt_out in ("csv", "ambos"):
            arq_csv = SAIDA_SEM_EXT.with_suffix(".csv")
            arq_csv_sql = str(arq_csv).replace("\\", "/")
            with medir_bloco() as m_csv:
                con.execute(f"COPY tmp_agregado TO '{arq_csv_sql}' (FORMAT CSV, HEADER TRUE);")
            tam_csv = tamanho_arquivo_mb(arq_csv)
            _log_etapa(
                "escrita_crimes_csv",
                "duckdb",
                "sql",
                fmt_entrada,
                "csv",
                tam_entrada_mb,
                tam_csv,
                linhas,
                colunas,
                m_csv.tempo_s,
                m_csv.pico_mem_mb,
                m_csv.mem_fim_mb,
                m_csv.delta_mem_mb,
                f"csv {tam_csv:.2f}MB",
            )
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Transformação e benchmark de crimes EUA (2012-2014, 50 estados)."
    )
    parser.add_argument("modo", choices=["polars", "streaming", "duckdb"])
    parser.add_argument(
        "--entrada",
        choices=["auto", "parquet", "csv"],
        default="auto",
        help="Formato de leitura das bases brutas (auto, parquet ou csv).",
    )
    parser.add_argument(
        "--saida",
        choices=["parquet", "csv", "ambos"],
        default="parquet",
        help="Formato de gravação da tabela agregada (parquet, csv ou ambos).",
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