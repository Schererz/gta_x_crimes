import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import polars as pl

from data_common import (
    ANOS_PADRAO,
    BASE_CRUZADO_SEM_EXT,
    PASTA_FIG,
    ROTULOS_12_MESES,
    expr_nome_mes_para_numero,
    resolver_base_processada,
    scan_arquivo_polars,
)

ANO_GTA_PADRAO = 2014

CRIMES_ESCOLHIDOS: dict[str, str] = {
    "actual_motor_vehicle_theft_total": "Furto de veículos (actual_motor_vehicle_theft_total)",
    "actual_theft_total": "Furtos em geral (actual_theft_total)",
    "actual_robbery_total": "Roubos (actual_robbery_total)",
    "actual_index_property": "Crimes patrimoniais (actual_index_property)",
    "actual_index_violent": "Crimes violentos (actual_index_violent)",
}


def carregar_base_cruzada(
    formato: str = "auto",
    anos: list[int] | None = None,
    base_sem_ext: Path = BASE_CRUZADO_SEM_EXT,
) -> pl.DataFrame:
    """Carrega e prepara a base cruzada de forma passiva (sem registrar benchmarks)."""
    anos_alvo = anos if anos is not None else ANOS_PADRAO
    arq, _ = resolver_base_processada(base_sem_ext, formato, rotulo_base="Base cruzada")

    return (
        scan_arquivo_polars(arq)
        .with_columns(
            expr_nome_mes_para_numero(pl.col("month")).alias("mes_num"),
            pl.col("year").cast(pl.Int64, strict=False).alias("year"),
        )
        .filter(pl.col("year").is_in(anos_alvo) & pl.col("mes_num").is_between(1, 12))
        .collect()
    )


def plotar_crime_4_linhas(
    df_base: pl.DataFrame,
    col_crime: str,
    titulo_crime: str,
    ano_gta: int,
    anos: list[int] | None = None,
    pasta_fig: Path | None = None,
) -> Path:
    anos_alvo = anos if anos is not None else ANOS_PADRAO
    if ano_gta not in anos_alvo:
        raise ValueError(f"Ano do GTA inválido ({ano_gta}). Use um de: {anos_alvo}")

    destino = pasta_fig or (PASTA_FIG / "por_crime_4_linhas")
    destino.mkdir(parents=True, exist_ok=True)

    mensal = (
        df_base.group_by("year", "mes_num")
        .agg(
            pl.col(col_crime).sum().alias("valor_crime_us"),
            pl.col("gta5_trends_media_mensal").first().alias("gta5_media"),
        )
        .sort("year", "mes_num")
    )

    _, ax1 = plt.subplots(figsize=(12, 5.4))
    ax2 = ax1.twinx()

    paleta_crimes = ["#6baed6", "#2171b5", "#08306b", "#041e42"]
    estilos_linha = ["--", "-", "-.", ":"]

    linhas_crime = []
    for idx, ano in enumerate(sorted(anos_alvo)):
        sub = mensal.filter(pl.col("year") == ano).sort("mes_num")
        cor = paleta_crimes[idx % len(paleta_crimes)]
        estilo = estilos_linha[idx % len(estilos_linha)]
        linhas_crime.extend(
            ax1.plot(
                sub["mes_num"].to_list(),
                sub["valor_crime_us"].to_list(),
                color=cor,
                linestyle=estilo,
                marker="o",
                linewidth=2,
                label=f"{col_crime} {ano}",
            )
        )

    sub_gta = mensal.filter(pl.col("year") == ano_gta).sort("mes_num")
    linha_gta = ax2.plot(
        sub_gta["mes_num"].to_list(),
        sub_gta["gta5_media"].to_list(),
        color="#ff7f0e",
        linestyle="-",
        marker="s",
        linewidth=2.4,
        label=f"Trends GTA 5 {ano_gta}",
    )

    ax1.set_xticks(range(1, 13))
    ax1.set_xticklabels(ROTULOS_12_MESES)
    ax1.set_ylabel(f"Soma US: {col_crime}", color="#08306b")
    ax1.tick_params(axis="y", labelcolor="#08306b")

    ax2.set_ylabel(f"Índice Google Trends {ano_gta} (0–100)", color="#ff7f0e")
    ax2.tick_params(axis="y", labelcolor="#ff7f0e")

    todas = linhas_crime + linha_gta
    ax1.legend(todas, [h.get_label() for h in todas], loc="upper left")
    plt.title(f"{titulo_crime} ({min(anos_alvo)}–{max(anos_alvo)}) vs. Trends GTA 5 ({ano_gta})")
    plt.tight_layout()
    arq_fig = destino / f"{col_crime}_gta_{ano_gta}.png"
    plt.savefig(arq_fig, dpi=150)
    plt.close()
    return arq_fig


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Gera gráficos de 4 linhas por crime escolhendo o ano da curva do GTA 5 e o formato de entrada."
    )
    parser.add_argument("--ano-gta", type=int, choices=ANOS_PADRAO, default=ANO_GTA_PADRAO)
    parser.add_argument("--formato", "--entrada", dest="formato", choices=["auto", "parquet", "csv"], default="auto")
    parser.add_argument("--anos", type=int, nargs="+", default=ANOS_PADRAO)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    destino = PASTA_FIG / "por_crime_4_linhas"
    destino.mkdir(parents=True, exist_ok=True)
    df_base = carregar_base_cruzada(args.formato, anos=args.anos)
    for col_crime, titulo in CRIMES_ESCOLHIDOS.items():
        plotar_crime_4_linhas(df_base, col_crime, titulo, args.ano_gta, anos=args.anos, pasta_fig=destino)
    print(f"Gráficos (GTA {args.ano_gta}) salvos em: {destino}")


if __name__ == "__main__":
    main()
