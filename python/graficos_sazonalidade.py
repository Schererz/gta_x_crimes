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


def preparar_mensal_us(
    formato: str = "auto",
    anos: list[int] | None = None,
    base_sem_ext: Path = BASE_CRUZADO_SEM_EXT,
) -> pl.DataFrame:
    """Agrega base cruzada por ano e mês para análise de sazonalidade (sem escrever benchmarks)."""
    anos_alvo = anos if anos is not None else ANOS_PADRAO
    arq, _ = resolver_base_processada(base_sem_ext, formato, rotulo_base="Base cruzada")

    return (
        scan_arquivo_polars(arq)
        .with_columns(
            expr_nome_mes_para_numero(pl.col("month")).alias("mes_num"),
            pl.col("year").cast(pl.Int64, strict=False).alias("year"),
        )
        .filter(pl.col("year").is_in(anos_alvo) & pl.col("mes_num").is_between(1, 12))
        .group_by("year", "mes_num")
        .agg(
            pl.col("actual_index_total").sum().alias("crimes_total_us"),
            pl.col("gta5_trends_media_mensal").first().alias("gta5_media"),
        )
        .sort("year", "mes_num")
        .collect()
    )


def plotar_anos_separados(
    mensal: pl.DataFrame,
    anos: list[int] | None = None,
    pasta_fig: Path = PASTA_FIG,
) -> list[Path]:
    anos_alvo = sorted(anos if anos is not None else ANOS_PADRAO)
    pasta_fig.mkdir(parents=True, exist_ok=True)
    salvos: list[Path] = []

    for indice_arq, ano in enumerate(anos_alvo, start=3):
        sub = mensal.filter(pl.col("year") == ano).sort("mes_num")
        x = sub["mes_num"].to_list()
        crimes = sub["crimes_total_us"].to_list()
        trends = sub["gta5_media"].to_list()

        _, ax1 = plt.subplots(figsize=(11, 4.8))
        l1 = ax1.plot(x, crimes, marker="o", linewidth=2, color="#1f77b4", label=f"Crimes US ({ano})")
        ax1.set_ylabel("Soma do índice de crimes (50 estados)", color="#1f77b4")
        ax1.tick_params(axis="y", labelcolor="#1f77b4")
        ax1.set_xticks(range(1, 13))
        ax1.set_xticklabels(ROTULOS_12_MESES)

        handles_extra = []
        if ano == 2013:
            handles_extra.append(
                ax1.axvline(9, color="red", linestyle="--", linewidth=1.5, label="Lançamento GTA V (Set)")
            )

        ax2 = ax1.twinx()
        l2 = ax2.plot(x, trends, marker="s", linewidth=2, color="#ff7f0e", label=f"Trends GTA 5 ({ano})")
        ax2.set_ylabel("Índice Google Trends (0–100)", color="#ff7f0e")
        ax2.tick_params(axis="y", labelcolor="#ff7f0e")

        linhas = l1 + l2 + handles_extra
        ax1.legend(linhas, [h.get_label() for h in linhas], loc="upper left")

        plt.title(f"Crimes vs. Google Trends GTA 5 — {ano} (mês a mês)")
        plt.tight_layout()
        arq_fig = pasta_fig / f"{indice_arq:02d}_ano_{ano}.png"
        plt.savefig(arq_fig, dpi=150)
        plt.close()
        salvos.append(arq_fig)

    return salvos


def plotar_sobreposto_12_meses(
    mensal: pl.DataFrame,
    anos: list[int] | None = None,
    pasta_fig: Path = PASTA_FIG,
) -> Path:
    anos_alvo = sorted(anos if anos is not None else ANOS_PADRAO)
    pasta_fig.mkdir(parents=True, exist_ok=True)
    _, ax1 = plt.subplots(figsize=(13, 5.8))
    ax2 = ax1.twinx()

    paleta_crimes = ["#6baed6", "#2171b5", "#08306b", "#041e42"]
    paleta_trends = ["#fdbe85", "#fd8d3c", "#a63603", "#7f2704"]
    estilos_linha = ["--", "-", "-.", ":"]

    linhas_crimes = []
    linhas_trends = []

    for idx, ano in enumerate(anos_alvo):
        sub = mensal.filter(pl.col("year") == ano).sort("mes_num")
        x = sub["mes_num"].to_list()
        estilo = estilos_linha[idx % len(estilos_linha)]

        lc = ax1.plot(
            x,
            sub["crimes_total_us"].to_list(),
            color=paleta_crimes[idx % len(paleta_crimes)],
            linestyle=estilo,
            marker="o",
            linewidth=2,
            label=f"Crimes {ano}",
        )
        linhas_crimes.extend(lc)

        lt = ax2.plot(
            x,
            sub["gta5_media"].to_list(),
            color=paleta_trends[idx % len(paleta_trends)],
            linestyle=estilo,
            marker="s",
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
    ax1.legend(todas_linhas, [h.get_label() for h in todas_linhas], loc="upper left", ncol=2)

    plt.title(f"Comparação sazonal (Jan–Dez): {len(anos_alvo)} anos de Crimes + Trends GTA 5")
    plt.tight_layout()
    arq_fig = pasta_fig / "06_sobreposto_12_meses_6_linhas.png"
    plt.savefig(arq_fig, dpi=150)
    plt.close()
    return arq_fig


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Gera gráficos de sazonalidade escolhendo o formato da base cruzada (parquet/csv)."
    )
    parser.add_argument("--formato", "--entrada", dest="formato", choices=["auto", "parquet", "csv"], default="auto")
    parser.add_argument("--anos", type=int, nargs="+", default=ANOS_PADRAO)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    PASTA_FIG.mkdir(parents=True, exist_ok=True)
    mensal = preparar_mensal_us(args.formato, anos=args.anos)
    plotar_anos_separados(mensal, anos=args.anos)
    plotar_sobreposto_12_meses(mensal, anos=args.anos)
    print(f"Gráficos salvos em: {PASTA_FIG}")


if __name__ == "__main__":
    main()
