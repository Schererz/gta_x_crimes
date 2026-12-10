from pathlib import Path

import matplotlib.pyplot as plt
import polars as pl

RAIZ = Path(__file__).resolve().parent.parent
PASTA_PROC = RAIZ / "data" / "processed"
PASTA_FIG = RAIZ / "outputs" / "graficos"

ARQ_CRUZADO = PASTA_PROC / "crimes_gtav_mensal_estado_2012_2014.parquet"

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


def preparar_mensal_us() -> pl.DataFrame:
    df = (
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
        .filter(pl.col("year").is_in([2012, 2013, 2014]) & pl.col("mes_num").is_between(1, 12))
    )

    return (
        df.group_by("year", "mes_num")
        .agg(
            pl.col("actual_index_total").sum().alias("crimes_total_us"),
            pl.col("gta5_trends_media_mensal").first().alias("gta5_media"),
        )
        .sort("year", "mes_num")
    )


def plotar_tres_anos_separados(mensal: pl.DataFrame) -> None:
    anos = [2012, 2013, 2014]
    for indice_arq, ano in enumerate(anos, start=3):
        sub = mensal.filter(pl.col("year") == ano).sort("mes_num")
        x = sub["mes_num"].to_list()
        crimes = sub["crimes_total_us"].to_list()
        trends = sub["gta5_media"].to_list()

        fig, ax1 = plt.subplots(figsize=(11, 4.8))
        l1 = ax1.plot(x, crimes, marker="o", linewidth=2, color="#1f77b4", label=f"Crimes US ({ano})")
        ax1.set_ylabel("Soma do índice de crimes (50 estados)", color="#1f77b4")
        ax1.tick_params(axis="y", labelcolor="#1f77b4")
        ax1.set_xticks(range(1, 13))
        ax1.set_xticklabels(ROTULOS_12_MESES)

        if ano == 2013:
            lanc = ax1.axvline(9, color="red", linestyle="--", linewidth=1.5, label="Lançamento GTA V (Set)")
            handles_extra = [lanc]
        else:
            handles_extra = []

        ax2 = ax1.twinx()
        l2 = ax2.plot(
            x,
            trends,
            marker="s",
            linewidth=2,
            color="#ff7f0e",
            label=f"Trends GTA 5 ({ano})",
        )
        ax2.set_ylabel("Índice Google Trends (0–100)", color="#ff7f0e")
        ax2.tick_params(axis="y", labelcolor="#ff7f0e")

        linhas = l1 + l2 + handles_extra
        labels = [h.get_label() for h in linhas]
        ax1.legend(linhas, labels, loc="upper left")

        plt.title(f"Crimes vs. Google Trends GTA 5 — {ano} (mês a mês)")
        plt.tight_layout()
        plt.savefig(PASTA_FIG / f"{indice_arq:02d}_ano_{ano}.png", dpi=150)
        plt.close()


def plotar_sobreposto_6_linhas(mensal: pl.DataFrame) -> None:
    fig, ax1 = plt.subplots(figsize=(13, 5.8))

    estilos_crimes = {
        2012: ("#6baed6", "--", "o"),
        2013: ("#2171b5", "-", "o"),
        2014: ("#08306b", "-.", "o"),
    }
    estilos_trends = {
        2012: ("#fdbe85", "--", "s"),
        2013: ("#fd8d3c", "-", "s"),
        2014: ("#a63603", "-.", "s"),
    }

    linhas_crimes = []
    linhas_trends = []

    ax2 = ax1.twinx()

    for ano in [2012, 2013, 2014]:
        sub = mensal.filter(pl.col("year") == ano).sort("mes_num")
        x = sub["mes_num"].to_list()

        cor_c, estilo_c, marc_c = estilos_crimes[ano]
        lc = ax1.plot(
            x,
            sub["crimes_total_us"].to_list(),
            color=cor_c,
            linestyle=estilo_c,
            marker=marc_c,
            linewidth=2,
            label=f"Crimes {ano}",
        )
        linhas_crimes.extend(lc)

        cor_t, estilo_t, marc_t = estilos_trends[ano]
        lt = ax2.plot(
            x,
            sub["gta5_media"].to_list(),
            color=cor_t,
            linestyle=estilo_t,
            marker=marc_t,
            linewidth=2,
            label=f"Trends GTA 5 {ano}",
        )
        linhas_trends.extend(lt)

    ax1.set_xticks(range(1, 13))
    ax1.set_xticklabels(ROTULOS_12_MESES)
    ax1.set_ylabel("Soma do índice de crimes (50 estados)", color="#08306b")
    ax1.tick_params(axis="y", labelcolor="#08306b")

    ax2.set_ylabel("Índice Google Trends (0–100)", color="#a63603")
    ax2.tick_params(axis="y", labelcolor="#a63603")

    todas_linhas = linhas_crimes + linhas_trends
    todos_rotulos = [l.get_label() for l in todas_linhas]
    ax1.legend(todas_linhas, todos_rotulos, loc="upper left", ncol=2)

    plt.title("Comparação sazonal (Jan–Dez): 3 anos de Crimes + 3 anos de Trends GTA 5")
    plt.tight_layout()
    plt.savefig(PASTA_FIG / "06_sobreposto_12_meses_6_linhas.png", dpi=150)
    plt.close()


def main() -> None:
    PASTA_FIG.mkdir(parents=True, exist_ok=True)
    mensal = preparar_mensal_us()
    plotar_tres_anos_separados(mensal)
    plotar_sobreposto_6_linhas(mensal)
    print(f"Gráficos salvos em: {PASTA_FIG}")


if __name__ == "__main__":
    main()