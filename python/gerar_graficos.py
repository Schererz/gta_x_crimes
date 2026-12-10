from pathlib import Path

import matplotlib.pyplot as plt
import polars as pl

RAIZ = Path(__file__).resolve().parent.parent
PASTA_PROC = RAIZ / "data" / "processed"
PASTA_FIG = RAIZ / "outputs" / "graficos"

ARQ_CRUZADO = PASTA_PROC / "crimes_gtav_mensal_estado_2012_2014.parquet"
ARQ_BENCH = PASTA_PROC / "historico_benchmarks.csv"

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


def plotar_benchmarks() -> None:
    if not ARQ_BENCH.exists():
        print("historico_benchmarks.csv não encontrado.")
        return

    df = pl.read_csv(ARQ_BENCH).with_columns(
        (pl.col("ferramenta") + " (" + pl.col("modo") + ")").alias("config")
    )

    resumo = (
        df.group_by("etapa", "config")
        .agg(
            pl.col("tempo_s").mean().alias("tempo_medio_s"),
            pl.col("pico_mem_mb").mean().alias("mem_media_mb"),
        )
        .sort("etapa", "config")
    )
    print("\n=== RESUMO BENCHMARKS (MÉDIA) ===")
    print(resumo)

    etapas = resumo["etapa"].unique().to_list()
    fig, axes = plt.subplots(1, 2, figsize=(13, 5))

    for etapa in etapas:
        sub = resumo.filter(pl.col("etapa") == etapa)
        axes[0].bar(sub["config"].to_list(), sub["tempo_medio_s"].to_list(), alpha=0.8, label=etapa)
        axes[1].bar(sub["config"].to_list(), sub["mem_media_mb"].to_list(), alpha=0.8, label=etapa)

    axes[0].set_title("Tempo médio de execução (s)")
    axes[0].set_ylabel("Segundos")
    axes[0].tick_params(axis="x", rotation=25)
    axes[0].legend()

    axes[1].set_title("Pico médio de memória (MB)")
    axes[1].set_ylabel("MB")
    axes[1].tick_params(axis="x", rotation=25)
    axes[1].legend()

    plt.tight_layout()
    plt.savefig(PASTA_FIG / "01_benchmarks_tempo_memoria.png", dpi=150)
    plt.close()


def plotar_serie_temporal_us() -> None:
    df = (
        pl.read_parquet(ARQ_CRUZADO)
        .with_columns(pl.col("month").str.to_lowercase().replace(ORDEM_MESES).cast(pl.Int64).alias("mes_num"))
        .sort("year", "mes_num", "state_abb")
    )

    mensal_us = (
        df.group_by("year", "mes_num", "month")
        .agg(
            pl.col("actual_index_total").sum().alias("crimes_index_total_us"),
            pl.col("actual_index_violent").sum().alias("crimes_violentos_us"),
            pl.col("actual_index_property").sum().alias("crimes_patrimonio_us"),
            pl.col("gta5_trends_media_mensal").first().alias("gta5_media"),
            pl.col("gta5_trends_max_mensal").first().alias("gta5_max"),
        )
        .sort("year", "mes_num")
        .with_row_index("idx_mes")
    )

    # Marca setembro de 2013 (lançamento do GTA V)
    lancamento_idx = mensal_us.filter((pl.col("year") == 2013) & (pl.col("mes_num") == 9))["idx_mes"].to_list()
    rotulos = [f"{r['year']}-{r['mes_num']:02d}" for r in mensal_us.iter_rows(named=True)]
    x = mensal_us["idx_mes"].to_list()
    crimes_tot = mensal_us["crimes_index_total_us"].to_list()
    gta5_med = mensal_us["gta5_media"].to_list()

    fig, ax1 = plt.subplots(figsize=(14, 5.5))
    ax1.plot(x, crimes_tot, marker="o", linewidth=2, label="Crimes (actual_index_total US)")
    ax1.set_ylabel("Soma do índice de crimes (50 estados)")
    ax1.tick_params(axis="x", rotation=45)
    ax1.set_xticks(x[::2])
    ax1.set_xticklabels(rotulos[::2])

    if lancamento_idx:
        ax1.axvline(lancamento_idx[0], color="red", linestyle="--", linewidth=1.5, label="Lançamento GTA V (set/2013)")

    ax2 = ax1.twinx()
    ax2.plot(x, gta5_med, color="orange", marker="s", linewidth=2, label="Google Trends GTA 5 (média mensal)")
    ax2.set_ylabel("Índice Google Trends (0–100)")

    linhas1, rot1 = ax1.get_legend_handles_labels()
    linhas2, rot2 = ax2.get_legend_handles_labels()
    ax1.legend(linhas1 + linhas2, rot1 + rot2, loc="upper left")
    plt.title("Evolução mensal nos EUA (2012–2014): Crimes vs. Interesse no GTA 5")
    plt.tight_layout()
    plt.savefig(PASTA_FIG / "02_serie_crimes_vs_gtav.png", dpi=150)
    plt.close()


def resumo_antes_depois() -> None:
    df = (
        pl.read_parquet(ARQ_CRUZADO)
        .with_columns(pl.col("month").str.to_lowercase().replace(ORDEM_MESES).cast(pl.Int64).alias("mes_num"))
        .with_columns(
            pl.when((pl.col("year") < 2013) | ((pl.col("year") == 2013) & (pl.col("mes_num") < 9)))
            .then(pl.lit("pre_lancamento (<2013-09)"))
            .otherwise(pl.lit("pos_lancamento (>=2013-09)"))
            .alias("periodo")
        )
    )

    comparativo = df.group_by("periodo").agg(
        pl.col("actual_index_total").mean().round(1).alias("media_crimes_total_estado_mes"),
        pl.col("actual_index_violent").mean().round(1).alias("media_violentos_estado_mes"),
        pl.col("actual_index_property").mean().round(1).alias("media_patrimonio_estado_mes"),
        pl.col("gta5_trends_media_mensal").mean().round(2).alias("media_trends_gta5"),
    )
    print("\n=== PRÉ vs PÓS LANÇAMENTO DO GTA V (SET/2013) ===")
    print(comparativo)

    mensal_us = (
        df.group_by("year", "mes_num")
        .agg(
            pl.col("actual_index_total").sum().alias("crimes_total_us"),
            pl.col("gta5_trends_media_mensal").first().alias("gta5_media"),
        )
        .drop_nulls()
    )
    corr = mensal_us.select(pl.corr("crimes_total_us", "gta5_media").alias("corr_pearson"))["corr_pearson"][0]
    print(f"\nCorrelação linear mensal (US, n={mensal_us.height}): {corr:.4f}")


def main() -> None:
    PASTA_FIG.mkdir(parents=True, exist_ok=True)
    plotar_benchmarks()
    plotar_serie_temporal_us()
    resumo_antes_depois()
    print(f"\nGráficos salvos em: {PASTA_FIG}")


if __name__ == "__main__":
    main()