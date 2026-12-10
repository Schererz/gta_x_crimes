import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import polars as pl

RAIZ = Path(__file__).resolve().parent.parent
PASTA_PROC = RAIZ / "data" / "processed"
PASTA_FIG = RAIZ / "outputs" / "graficos" / "por_crime_4_linhas"

ARQ_CRUZADO = PASTA_PROC / "crimes_gtav_mensal_estado_2012_2014.parquet"

# Escolha qual ano do Google Trends GTA 5 aparece no gráfico (2012, 2013 ou 2014)
ANO_GTA_PADRAO = 2014
ANOS_DISPONIVEIS = [2012, 2013, 2014]

CRIMES_ESCOLHIDOS = {
    "actual_motor_vehicle_theft_total": "Furto de veículos (actual_motor_vehicle_theft_total)",
    "actual_theft_total": "Furtos em geral (actual_theft_total)",
    "actual_robbery_total": "Roubos (actual_robbery_total)",
    "actual_index_property": "Crimes patrimoniais (actual_index_property)",
    "actual_index_violent": "Crimes violentos (actual_index_violent)",
}

ORDEM_MESES = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}

ROTULOS_12_MESES = ["Jan", "Fev", "Mar", "Abr", "Mai", "Jun", "Jul", "Ago", "Set", "Out", "Nov", "Dez"]


def plotar_crime_4_linhas(df_base: pl.DataFrame, col_crime: str, titulo_crime: str, ano_gta: int) -> None:
    if ano_gta not in ANOS_DISPONIVEIS:
        raise ValueError(f"Ano do GTA inválido ({ano_gta}). Use um de: {ANOS_DISPONIVEIS}")

    mensal = (
        df_base.group_by("year", "mes_num")
        .agg(
            pl.col(col_crime).sum().alias("valor_crime_us"),
            pl.col("gta5_trends_media_mensal").first().alias("gta5_media"),
        )
        .sort("year", "mes_num")
    )

    fig, ax1 = plt.subplots(figsize=(12, 5.4))
    ax2 = ax1.twinx()

    estilos_crimes = {
        2012: ("#6baed6", "--", "o"),
        2013: ("#2171b5", "-", "o"),
        2014: ("#08306b", "-.", "o"),
    }

    linhas_crime = []
    for ano in ANOS_DISPONIVEIS:
        sub = mensal.filter(pl.col("year") == ano).sort("mes_num")
        cor, estilo, marc = estilos_crimes[ano]
        linhas_crime.extend(
            ax1.plot(
                sub["mes_num"].to_list(),
                sub["valor_crime_us"].to_list(),
                color=cor,
                linestyle=estilo,
                marker=marc,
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
    plt.title(f"{titulo_crime} (2012–2014) vs. Trends GTA 5 ({ano_gta})")
    plt.tight_layout()
    plt.savefig(PASTA_FIG / f"{col_crime}_gta_{ano_gta}.png", dpi=150)
    plt.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Gera gráficos de 4 linhas por crime escolhendo o ano da curva do GTA 5."
    )
    parser.add_argument(
        "--ano-gta",
        type=int,
        choices=ANOS_DISPONIVEIS,
        default=ANO_GTA_PADRAO,
        help="Ano do Google Trends GTA 5 a exibir (2012, 2013 ou 2014).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    PASTA_FIG.mkdir(parents=True, exist_ok=True)

    df_base = (
        pl.read_parquet(ARQ_CRUZADO)
        .with_columns(
            pl.col("month")
            .cast(pl.Utf8)
            .str.strip_chars()
            .str.to_lowercase()
            .replace(ORDEM_MESES)
            .cast(pl.Int64)
            .alias("mes_num"),
            pl.col("year").cast(pl.Int64),
        )
        .filter(pl.col("year").is_in(ANOS_DISPONIVEIS) & pl.col("mes_num").is_between(1, 12))
    )

    for col_crime, titulo in CRIMES_ESCOLHIDOS.items():
        plotar_crime_4_linhas(df_base, col_crime, titulo, args.ano_gta)

    print(f"Gráficos (GTA {args.ano_gta}) salvos em: {PASTA_FIG}")


if __name__ == "__main__":
    main()