import argparse
from pathlib import Path

import polars as pl

from bench_utils import tamanho_arquivo_mb
from data_common import (
    ANOS_PADRAO,
    CSV_SCHEMA_OVERRIDES_CRIMES,
    executar_com_medicao_e_log,
    normalizar_anos,
    resolver_arquivos_crimes,
    scan_arquivo_polars,
    scan_lista_polars,
)


def bases(arquivos: list[Path], fmt_rotulo: str) -> None:
    tam_total_mb = tamanho_arquivo_mb(arquivos)
    schemas: dict[str, dict[str, str]] = {}
    contagens: list[tuple[str, int, int]] = []

    def _ler_contagens() -> tuple[int, int]:
        schemas.clear()
        contagens.clear()
        for arq in arquivos:
            lf = scan_arquivo_polars(arq, schema_overrides=CSV_SCHEMA_OVERRIDES_CRIMES)
            schema = lf.collect_schema()
            qtd_linhas = int(lf.select(pl.len().alias("n")).collect().item())
            schemas[arq.name] = {col: str(dtype) for col, dtype in schema.items()}
            contagens.append((arq.name, qtd_linhas, len(schema)))
        total = sum(x[1] for x in contagens)
        ncols = contagens[0][2] if contagens else 0
        return total, ncols

    executar_com_medicao_e_log(
        etapa="leitura_inspecao_bases",
        ferramenta="polars",
        modo="scan",
        formato_entrada=fmt_rotulo,
        formato_saida="-",
        tam_entrada_mb=tam_total_mb,
        fn_acao=_ler_contagens,
        fn_dimensoes=lambda dims: dims,
    )

    for nome, qtd_linhas, ncols in contagens:
        print(f"- {nome}: {qtd_linhas:,} linhas | {ncols} colunas")

    nomes_arquivos = list(schemas.keys())
    base_cols = set(schemas[nomes_arquivos[0]].keys())
    iguais = all(set(schemas[k].keys()) == base_cols for k in nomes_arquivos[1:])
    print(f"Mesmas colunas nos arquivos? {iguais}")


def chaves(arquivos: list[Path], fmt_rotulo: str) -> None:
    tam_total_mb = tamanho_arquivo_mb(arquivos)

    df: pl.DataFrame = executar_com_medicao_e_log(
        etapa="leitura_inspecao_chaves",
        ferramenta="polars",
        modo="collect",
        formato_entrada=fmt_rotulo,
        formato_saida="-",
        tam_entrada_mb=tam_total_mb,
        fn_acao=lambda: scan_lista_polars(arquivos, schema_overrides=CSV_SCHEMA_OVERRIDES_CRIMES)
        .select("year", "month", "date", "state_abb", "state")
        .collect(),
    )

    print("Anos distintos:")
    print(df.select("year").unique().sort("year"))

    print("
Amostra de year, month, date, state_abb, state:")
    print(df.select("year", "month", "date", "state_abb", "state").unique().head(15))

    qtd_estados = df.select(pl.col("state_abb").n_unique()).item()
    print("
Estados distintos (qtd):", qtd_estados)


def colunas(arquivos: list[Path], fmt_rotulo: str) -> None:
    tam_total_mb = tamanho_arquivo_mb([arquivos[0]])
    schema = scan_arquivo_polars(arquivos[0], schema_overrides=CSV_SCHEMA_OVERRIDES_CRIMES).collect_schema()

    executar_com_medicao_e_log(
        etapa="leitura_inspecao_colunas",
        ferramenta="polars",
        modo="schema",
        formato_entrada=fmt_rotulo,
        formato_saida="-",
        tam_entrada_mb=tam_total_mb,
        fn_acao=lambda: schema,
        fn_dimensoes=lambda _: (0, len(schema)),
    )

    print(f"Total de colunas ({len(schema)}) em {arquivos[0].name}:")
    for col, tipo in schema.items():
        print(f"  - {col}: {tipo}")


def estados(arquivos: list[Path], fmt_rotulo: str) -> None:
    tam_total_mb = tamanho_arquivo_mb(arquivos)

    df: pl.DataFrame = executar_com_medicao_e_log(
        etapa="leitura_inspecao_estados",
        ferramenta="polars",
        modo="collect",
        formato_entrada=fmt_rotulo,
        formato_saida="-",
        tam_entrada_mb=tam_total_mb,
        fn_acao=lambda: scan_lista_polars(arquivos, schema_overrides=CSV_SCHEMA_OVERRIDES_CRIMES)
        .select("year", "month", "date", "state_abb", "state", "actual_index_total")
        .collect(),
    )

    print("Valores distintos de state_abb e state:")
    print(df.select("state_abb", "state").unique().sort("state_abb"))

    print("
Nulos nas colunas principais:")
    print(
        df.select(
            pl.col("year").null_count().alias("null_year"),
            pl.col("month").null_count().alias("null_month"),
            pl.col("date").null_count().alias("null_date"),
            pl.col("state_abb").null_count().alias("null_state_abb"),
            pl.col("actual_index_total").null_count().alias("null_actual_index_total"),
        )
    )


def codigos_estados(arquivos: list[Path], fmt_rotulo: str) -> None:
    tam_total_mb = tamanho_arquivo_mb(arquivos)

    df: pl.DataFrame = executar_com_medicao_e_log(
        etapa="leitura_inspecao_codigos_estados",
        ferramenta="polars",
        modo="collect",
        formato_entrada=fmt_rotulo,
        formato_saida="-",
        tam_entrada_mb=tam_total_mb,
        fn_acao=lambda: scan_lista_polars(arquivos, schema_overrides=CSV_SCHEMA_OVERRIDES_CRIMES)
        .select("state_abb", "state")
        .collect(),
    )

    df_estados = df.group_by("state_abb", "state").agg(pl.len().alias("qtd_linhas")).sort("state_abb")
    with pl.Config(tbl_rows=60):
        print(df_estados)


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspeção das bases de crimes.")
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

    anos_alvo = normalizar_anos(args.anos)
    arquivos, fmt_rotulo = resolver_arquivos_crimes(args.formato, anos=anos_alvo)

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
        print("
" + "=" * 50 + "
")
        chaves(arquivos, fmt_rotulo)


if __name__ == "__main__":
    main()
