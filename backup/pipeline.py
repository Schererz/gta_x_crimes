import argparse

import cruzar_crimes_gtav
import gerar_graficos
import graficos_por_crime
import graficos_sazonalidade
import inspect_crimes
import transformar_crimes


def executar_pipeline(
    etapa: str,
    modo: str,
    entrada: str,
    saida: str,
    ano_gta: int,
    acao_inspecao: str,
) -> None:
    etapas_a_rodar = (
        ["transformar", "cruzar", "graficos", "por-crime", "sazonalidade"]
        if etapa == "tudo"
        else [etapa]
    )

    for atual in etapas_a_rodar:
        print(f"\n=== ETAPA: {atual} ===")

        if atual == "transformar":
            if modo == "polars":
                transformar_crimes.rodar_polars("auto", formato_entrada=entrada, formato_saida=saida)
            elif modo == "streaming":
                transformar_crimes.rodar_polars("streaming", formato_entrada=entrada, formato_saida=saida)
            elif modo == "duckdb":
                transformar_crimes.rodar_duckdb(formato_entrada=entrada, formato_saida=saida)

        elif atual == "cruzar":
            if modo == "polars":
                cruzar_crimes_gtav.rodar_polars("auto", formato_entrada=entrada, formato_saida=saida)
            elif modo == "streaming":
                cruzar_crimes_gtav.rodar_polars("streaming", formato_entrada=entrada, formato_saida=saida)
            elif modo == "duckdb":
                cruzar_crimes_gtav.rodar_duckdb(formato_entrada=entrada, formato_saida=saida)

        elif atual == "graficos":
            gerar_graficos.PASTA_FIG.mkdir(parents=True, exist_ok=True)
            gerar_graficos.PASTA_BENCH.mkdir(parents=True, exist_ok=True)
            gerar_graficos.plotar_benchmarks()
            gerar_graficos.plotar_serie_temporal_us(entrada)
            gerar_graficos.resumo_antes_depois(entrada)

        elif atual == "por-crime":
            graficos_por_crime.PASTA_FIG.mkdir(parents=True, exist_ok=True)
            df_base = graficos_por_crime._carregar_base_cruzada(entrada, ano_gta)
            for col_crime, titulo in graficos_por_crime.CRIMES_ESCOLHIDOS.items():
                graficos_por_crime.plotar_crime_4_linhas(df_base, col_crime, titulo, ano_gta)

        elif atual == "sazonalidade":
            graficos_sazonalidade.PASTA_FIG.mkdir(parents=True, exist_ok=True)
            mensal = graficos_sazonalidade.preparar_mensal_us(entrada)
            graficos_sazonalidade.plotar_tres_anos_separados(mensal)
            graficos_sazonalidade.plotar_sobreposto_6_linhas(mensal)

        elif atual == "inspecionar":
            arquivos, fmt_rotulo = inspect_crimes._resolver_arquivos_crimes(entrada, inspect_crimes.ANOS_PADRAO)
            if acao_inspecao == "bases":
                inspect_crimes.bases(arquivos, fmt_rotulo)
            elif acao_inspecao == "chaves":
                inspect_crimes.chaves(arquivos, fmt_rotulo)
            elif acao_inspecao == "colunas":
                inspect_crimes.colunas(arquivos, fmt_rotulo)
            elif acao_inspecao == "estados":
                inspect_crimes.estados(arquivos, fmt_rotulo)
            elif acao_inspecao == "codigos_estados":
                inspect_crimes.codigos_estados(arquivos, fmt_rotulo)
            elif acao_inspecao == "tudo":
                inspect_crimes.bases(arquivos, fmt_rotulo)
                inspect_crimes.chaves(arquivos, fmt_rotulo)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Orquestrador único para rodar etapas, formatos (csv/parquet) e benchmarks."
    )
    parser.add_argument(
        "etapa",
        choices=["tudo", "transformar", "cruzar", "graficos", "por-crime", "sazonalidade", "inspecionar"],
        help="Etapa do pipeline a executar.",
    )
    parser.add_argument(
        "--modo",
        choices=["polars", "streaming", "duckdb"],
        default="polars",
        help="Motor de processamento para etapas tabulares (padrão: polars).",
    )
    parser.add_argument(
        "--entrada",
        choices=["auto", "parquet", "csv"],
        default="auto",
        help="Formato de leitura (padrão: auto).",
    )
    parser.add_argument(
        "--saida",
        choices=["parquet", "csv", "ambos"],
        default="parquet",
        help="Formato de saída (padrão: parquet).",
    )
    parser.add_argument(
        "--ano-gta",
        type=int,
        choices=graficos_por_crime.ANOS_DISPONIVEIS,
        default=graficos_por_crime.ANO_GTA_PADRAO,
        help="Ano do GTA 5 para o gráfico por crime (padrão: 2014).",
    )
    parser.add_argument(
        "--acao-inspecao",
        choices=["bases", "chaves", "colunas", "estados", "codigos_estados", "tudo"],
        default="tudo",
        help="Ação quando etapa=inspecionar (padrão: tudo).",
    )
    args = parser.parse_args()

    executar_pipeline(
        etapa=args.etapa,
        modo=args.modo,
        entrada=args.entrada,
        saida=args.saida,
        ano_gta=args.ano_gta,
        acao_inspecao=args.acao_inspecao,
    )


if __name__ == "__main__":
    main()