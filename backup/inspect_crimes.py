import argparse
from pathlib import Path

import polars as pl

from bench_utils import medir_bloco, registrar_benchmark, tamanho_arquivo_mb

RAIZ = Path(__file__).resolve().parent.parent
PASTA_RAW = RAIZ / "data" / "raw"

ANOS_PADRAO = [2012, 2013, 2014]


def _resolver_arquivos_crimes(formato: str, anos: list[int]) -> tuple[list[Path], str]:
    fmt = formato.lower()
    encontrados: list[Path] = []
    formatos_usados: set[str] = set()

    for ano in anos:
        arq_pq = PASTA_RAW / f"offenses_known_monthly_{ano}.parquet"
        arq_csv = PASTA_RAW / f"offenses_known_monthly_{ano}.csv"

        if fmt == "parquet":
            if not arq_pq.exists():
                raise FileNotFoundError(f"Arquivo Parquet não encontrado: {arq_pq}")
            encontrados.append(arq_pq)
            formatos_usados.add("parquet")
        elif fmt == "csv":
            if not arq_csv.exists():
                raise FileNotFoundError(f"Arquivo CSV não encontrado: {arq_csv}")
            encontrados.append(arq_csv)
            formatos_usados.add("csv")
        elif fmt == "auto":
            if arq_pq.exists():
                encontrados.append(arq_pq)
                formatos_usados.add("parquet")
            elif arq_csv.exists():
                encontrados.append(arq_csv)
                formatos_usados.add("csv")
            else:
                raise FileNotFoundError(
                    f"Nenhum arquivo encontrado para {ano} em '{arq_pq}' ou '{arq_csv}'."
                )
        else:
            raise ValueError(f"Formato inválido: {formato}")

    rotulo_fmt = "+".join(sorted(formatos_usados)) if formatos_usados else fmt
    return encontrados, rotulo_fmt


def _scan_arquivo(arq: Path) -> pl.LazyFrame:
    if arq.suffix.lower() == ".parquet":
        return pl.scan_parquet(arq)
    if arq.suffix.lower() == ".csv":
        return pl.scan_csv(arq, infer_schema_length=10_000)
    raise ValueError(f"Extensão não suportada: {arq.suffix}")


def _scan_lista(arquivos: list[Path]) -> pl.LazyFrame:
    frames = [_scan_arquivo(arq) for arq in arquivos]
    if len(frames) == 1:
        return frames[0]
    return pl.concat(frames, how="diagonal_relaxed")


def _registrar_etapa(
    etapa: str,
    modo: str,
    formato_entrada: str,
    tam_entrada_mb: float | None,
    linhas: int,
    colunas: int,
    tempo_s: float,
    pico_mem_mb: float,
    mem_fim_mb: float | None = None,
    delta_mem_mb: float | None = None,
) -> None:
    registrar_benchmark(
        etapa=etapa,
        ferramenta="polars",
        modo=modo,
        formato_entrada=formato_entrada,
        formato_saida="-",
        tamanho_entrada_mb=tam_entrada_mb,
        tamanho_saida_mb=None,
        linhas_saida=linhas,
        colunas_saida=colunas,
        tempo_s=tempo_s,
        pico_mem_mb=pico_mem_mb,
        mem_fim_mb=mem_fim_mb,
        delta_mem_mb=delta_mem_mb,
    )
    tam_str = f"{tam_entrada_mb:.2f} MB" if tam_entrada_mb is not None else "n/a"
    delta_str = f" | delta={delta_mem_mb:+.2f}MB" if delta_mem_mb is not None else ""
    print(f"[{etapa}] ({formato_entrada} | {tam_str}) -> {tempo_s:.4f}s | pico={pico_mem_mb:.2f}MB{delta_str}")


def bases(arquivos: list[Path], fmt_rotulo: str) -> None:
    tam_total_mb = tamanho_arquivo_mb(arquivos)
    schemas: dict[str, dict[str, str]] = {}

    with medir_bloco() as m_leitura:
        contagens: list[tuple[str, int, int]] = []
        for arq in arquivos:
            lf = _scan_arquivo(arq)
            schema = lf.collect_schema()
            qtd_linhas = lf.select(pl.len().alias("n")).collect().item()
            schemas[arq.name] = {col: str(dtype) for col, dtype in schema.items()}
            contagens.append((arq.name, int(qtd_linhas), len(schema)))

    total_linhas = sum(x[1] for x in contagens)
    qtd_cols = contagens[0][2] if contagens else 0
    _registrar_etapa(
        "leitura_inspecao_bases", "scan", fmt_rotulo, tam_total_mb, total_linhas, qtd_cols,
        m_leitura.tempo_s, m_leitura.pico_mem_mb, m_leitura.mem_fim_mb, m_leitura.delta_mem_mb
    )

    with medir_bloco() as m_analise:
        for nome, qtd_linhas, ncols in contagens:
            print(f"- {nome}: {qtd_linhas:,} linhas | {ncols} colunas")

        nomes_arquivos = list(schemas.keys())
        base_cols = set(schemas[nomes_arquivos[0]].keys())
        iguais = all(set(schemas[k].keys()) == base_cols for k in nomes_arquivos[1:])
        print(f"Mesmas colunas nos arquivos? {iguais}")

    _registrar_etapa(
        "analise_inspecao_bases", "inspect", fmt_rotulo, tam_total_mb, total_linhas, qtd_cols,
        m_analise.tempo_s, m_analise.pico_mem_mb, m_analise.mem_fim_mb, m_analise.delta_mem_mb
    )


def chaves(arquivos: list[Path], fmt_rotulo: str) -> None:
    tam_total_mb = tamanho_arquivo_mb(arquivos)

    with medir_bloco() as m_leitura:
        df = _scan_lista(arquivos).select("year", "month", "date", "state_abb", "state").collect()

    _registrar_etapa(
        "leitura_inspecao_chaves", "collect", fmt_rotulo, tam_total_mb, df.height, df.width,
        m_leitura.tempo_s, m_leitura.pico_mem_mb, m_leitura.mem_fim_mb, m_leitura.delta_mem_mb
    )

    with medir_bloco() as m_analise:
        print("Anos distintos:")
        print(df.select("year").unique().sort("year"))

        print("\nAmostra de year, month, date, state_abb, state:")
        print(df.select("year", "month", "date", "state_abb", "state").unique().head(15))

        qtd_estados = df.select(pl.col("state_abb").n_unique()).item()
        print("\nEstados distintos (qtd):", qtd_estados)

    _registrar_etapa(
        "analise_inspecao_chaves", "inspect", fmt_rotulo, tam_total_mb, df.height, df.width,
        m_analise.tempo_s, m_analise.pico_mem_mb, m_analise.mem_fim_mb, m_analise.delta_mem_mb
    )


def colunas(arquivos: list[Path], fmt_rotulo: str) -> None:
    tam_total_mb = tamanho_arquivo_mb([arquivos[0]])

    with medir_bloco() as m_leitura:
        schema = _scan_arquivo(arquivos[0]).collect_schema()

    _registrar_etapa(
        "leitura_inspecao_colunas", "schema", fmt_rotulo, tam_total_mb, 0, len(schema),
        m_leitura.tempo_s, m_leitura.pico_mem_mb, m_leitura.mem_fim_mb, m_leitura.delta_mem_mb
    )

    with medir_bloco() as m_analise:
        print(f"Total de colunas ({len(schema)}) em {arquivos[0].name}:")
        for col, tipo in schema.items():
            print(f"  - {col}: {tipo}")

    _registrar_etapa(
        "analise_inspecao_colunas", "inspect", fmt_rotulo, tam_total_mb, 0, len(schema),
        m_analise.tempo_s, m_analise.pico_mem_mb, m_analise.mem_fim_mb, m_analise.delta_mem_mb
    )


def estados(arquivos: list[Path], fmt_rotulo: str) -> None:
    tam_total_mb = tamanho_arquivo_mb(arquivos)

    with medir_bloco() as m_leitura:
        df = _scan_lista(arquivos).select("year", "month", "date", "state_abb", "state", "actual_index_total").collect()

    _registrar_etapa(
        "leitura_inspecao_estados", "collect", fmt_rotulo, tam_total_mb, df.height, df.width,
        m_leitura.tempo_s, m_leitura.pico_mem_mb, m_leitura.mem_fim_mb, m_leitura.delta_mem_mb
    )

    with medir_bloco() as m_analise:
        print("Valores distintos de state_abb e state:")
        print(df.select("state_abb", "state").unique().sort("state_abb"))

        print("\nNulos nas colunas principais:")
        print(
            df.select(
                pl.col("year").null_count().alias("null_year"),
                pl.col("month").null_count().alias("null_month"),
                pl.col("date").null_count().alias("null_date"),
                pl.col("state_abb").null_count().alias("null_state_abb"),
                pl.col("actual_index_total").null_count().alias("null_actual_index_total"),
            )
        )

    _registrar_etapa(
        "analise_inspecao_estados", "inspect", fmt_rotulo, tam_total_mb, df.height, df.width,
        m_analise.tempo_s, m_analise.pico_mem_mb, m_analise.mem_fim_mb, m_analise.delta_mem_mb
    )


def codigos_estados(arquivos: list[Path], fmt_rotulo: str) -> None:
    tam_total_mb = tamanho_arquivo_mb(arquivos)

    with medir_bloco() as m_leitura:
        df = _scan_lista(arquivos).select("state_abb", "state").collect()

    _registrar_etapa(
        "leitura_inspecao_codigos_estados", "collect", fmt_rotulo, tam_total_mb, df.height, df.width,
        m_leitura.tempo_s, m_leitura.pico_mem_mb, m_leitura.mem_fim_mb, m_leitura.delta_mem_mb
    )

    with medir_bloco() as m_analise:
        df_estados = (
            df.group_by("state_abb", "state")
            .agg(pl.len().alias("qtd_linhas"))
            .sort("state_abb")
        )
        with pl.Config(tbl_rows=60):
            print(df_estados)

    _registrar_etapa(
        "analise_inspecao_codigos_estados", "inspect", fmt_rotulo, tam_total_mb, df_estados.height, df_estados.width,
        m_analise.tempo_s, m_analise.pico_mem_mb, m_analise.mem_fim_mb, m_analise.delta_mem_mb
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspeção das bases de crimes (2012-2014).")
    parser.add_argument(
        "acao",
        choices=["bases", "chaves", "colunas", "estados", "codigos_estados", "tudo"],
        help="Qual verificação rodar",
    )
    parser.add_argument(
        "--formato",
        "--entrada",
        dest="formato",
        choices=["auto", "parquet", "csv"],
        default="auto",
        help="Formato de leitura das bases brutas (padrão: auto).",
    )
    parser.add_argument(
        "--anos",
        type=int,
        nargs="+",
        default=ANOS_PADRAO,
        help="Anos a inspecionar (padrão: 2012 2013 2014).",
    )
    args = parser.parse_args()

    arquivos, fmt_rotulo = _resolver_arquivos_crimes(args.formato, args.anos)

    if args.acao == "bases":
        bases(arquivos, fmt_rotulo)
    elif args.acao == "chaves":
        chaves(arquivos, fmt_rotulo)
    elif args.acao == "colunas":
        colunas(arquivos, fmt_rotulo)
    elif args.acao == "estados":
        estados(arquivos, fmt_rotulo)
    elif args.acao == "codigos_estados":
        codigos_estados(arquivos, fmt_rotulo)
    elif args.acao == "tudo":
        bases(arquivos, fmt_rotulo)
        print("\n" + "=" * 50 + "\n")
        chaves(arquivos, fmt_rotulo)


if __name__ == "__main__":
    main()