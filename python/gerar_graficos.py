import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import polars as pl

from bench_utils import carregar_historico_benchmarks, tamanho_arquivo_mb
from data_common import (
    ARQ_BENCH_HIST,
    BASE_CRUZADO_SEM_EXT,
    PASTA_FIG,
    PASTA_PROC,
    expr_nome_mes_para_numero,
    resolver_base_processada,
    scan_arquivo_polars,
)


def _proximo_caminho_grafico_exec(pasta: Path, prefixo: str = "grafico_exec", ext: str = ".png") -> Path:
    existente: list[int] = []
    for arq in pasta.glob(f"{prefixo}*{ext}"):
        suporte = arq.stem.removeprefix(prefixo)
        if suporte.isdigit():
            existente.append(int(suporte))
    proximo_num = (max(existente) + 1) if existente else 1
    return pasta / f"{prefixo}{proximo_num}{ext}"


def ler_base_cruzada(
    formato: str = "auto",
    base_sem_ext: Path = BASE_CRUZADO_SEM_EXT,
) -> pl.DataFrame:
    arq, _ = resolver_base_processada(base_sem_ext, formato, rotulo_base="Base cruzada")
    return scan_arquivo_polars(arq).collect()


def plotar_benchmarks(
    caminho_log: Path = ARQ_BENCH_HIST,
    pasta_saida: Path = PASTA_PROC,
) -> Path | None:
    df_raw = carregar_historico_benchmarks(caminho_log)
    if df_raw.height == 0:
        print(f"Histórico de benchmarks vazio ou inexistente em: {caminho_log}")
        return None

    pasta_saida.mkdir(parents=True, exist_ok=True)
    tam_bench_mb = tamanho_arquivo_mb(caminho_log)
    print(f"[leitura_benchmarks_somente_leitura] ({caminho_log.name} | {tam_bench_mb} MB | {df_raw.height} linhas)")

    df = df_raw.with_columns(
        (pl.col("ferramenta") + " (" + pl.col("modo") + ")").alias("config"),
        pl.coalesce([pl.col("delta_mem_mb"), pl.col("pico_mem_mb")]).alias("mem_etapa_mb"),
    )

    resumo = (
        df.group_by("etapa", "config")
        .agg(
            pl.col("tempo_s").mean().alias("tempo_medio_s"),
            pl.col("mem_etapa_mb").mean().alias("delta_mem_media_mb"),
            pl.col("pico_mem_mb").max().alias("pico_max_mb"),
            pl.col("mem_fim_mb").mean().alias("mem_fim_media_mb"),
            pl.col("tamanho_entrada_mb").mean().alias("tam_entrada_medio_mb"),
            pl.col("tamanho_saida_mb").mean().alias("tam_saida_medio_mb"),
        )
        .sort("etapa", "config")
    )

    print("\n=== RESUMO BENCHMARKS (MÉDIA) ===")
    print(resumo)

    resumo_plot = (
        resumo.with_columns((pl.col("etapa") + " [" + pl.col("config") + "]").alias("rotulo"))
        .sort("tempo_medio_s", descending=False)
    )

    rotulos = resumo_plot["rotulo"].to_list()
    tempos = resumo_plot["tempo_medio_s"].to_list()
    deltas = resumo_plot["delta_mem_media_mb"].to_list()
    pos = list(range(len(rotulos)))

    altura_fig = max(6.0, len(rotulos) * 0.52)
    _, axes = plt.subplots(1, 2, figsize=(16, altura_fig))

    barras_t = axes[0].barh(pos, tempos, color="#2b6cb0")
    axes[0].set_yticks(pos)
    axes[0].set_yticklabels(rotulos)
    axes[0].set_xlabel("Tempo médio (s)")
    axes[0].set_title("Tempo médio por etapa")
    max_t = max(tempos) if tempos else 1.0
    axes[0].set_xlim(0.0, max(1.0, max_t * 1.25))
    axes[0].bar_label(barras_t, fmt="%.3fs", padding=4)

    barras_m = axes[1].barh(pos, deltas, color="#d97706")
    axes[1].axvline(0.0, color="#4a5568", linewidth=0.9, linestyle="--")
    axes[1].set_yticks(pos)
    axes[1].set_yticklabels(rotulos)
    axes[1].set_xlabel("Variação média de memória na etapa (Δ MB)")
    axes[1].set_title("Variação média de memória por etapa (Δ RSS)")

    min_d = min(deltas) if deltas else 0.0
    max_d = max(deltas) if deltas else 0.0
    span_d = max(10.0, max_d - min_d)
    axes[1].set_xlim(min(0.0, min_d) - span_d * 0.18, max(0.0, max_d) + span_d * 0.28)
    axes[1].bar_label(barras_m, fmt="%+.1f MB", padding=4)

    plt.tight_layout()
    arq_saida = _proximo_caminho_grafico_exec(pasta_saida)
    plt.savefig(arq_saida, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"Gráfico de benchmark salvo em: {arq_saida}")
    return arq_saida


def plotar_serie_temporal_us(
    formato: str = "auto",
    base_sem_ext: Path = BASE_CRUZADO_SEM_EXT,
    pasta_fig: Path = PASTA_FIG,
    df_cruzado: pl.DataFrame | None = None,
) -> Path:
    pasta_fig.mkdir(parents=True, exist_ok=True)
    df_lido = df_cruzado if df_cruzado is not None else ler_base_cruzada(formato, base_sem_ext)

    df = df_lido.with_columns(
        expr_nome_mes_para_numero(pl.col("month")).alias("mes_num"),
        pl.col("year").cast(pl.Int64, strict=False).alias("year"),
    ).sort("year", "mes_num", "state_abb")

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

    lancamento_idx = mensal_us.filter((pl.col("year") == 2013) & (pl.col("mes_num") == 9))["idx_mes"].to_list()
    rotulos = [f"{r['year']}-{int(r['mes_num']):02d}" for r in mensal_us.iter_rows(named=True)]
    x = mensal_us["idx_mes"].to_list()
    crimes_tot = mensal_us["crimes_index_total_us"].to_list()
    gta5_med = mensal_us["gta5_media"].to_list()

    _, ax1 = plt.subplots(figsize=(14, 5.5))
    ax1.plot(x, crimes_tot, marker="o", linewidth=2, label="Crimes (actual_index_total US)")
    ax1.set_ylabel("Soma do índice de crimes (50 estados)")
    ax1.tick_params(axis="x", rotation=45)
    ax1.set_xticks(x[::2])
    ax1.set_xticklabels(rotulos[::2])

    if lancamento_idx:
        ax1.axvline(
            lancamento_idx[0],
            color="red",
            linestyle="--",
            linewidth=1.5,
            label="Lançamento GTA V (set/2013)",
        )

    ax2 = ax1.twinx()
    ax2.plot(x, gta5_med, color="orange", marker="s", linewidth=2, label="Google Trends GTA 5 (média mensal)")
    ax2.set_ylabel("Índice Google Trends (0–100)")

    linhas1, rot1 = ax1.get_legend_handles_labels()
    linhas2, rot2 = ax2.get_legend_handles_labels()
    ax1.legend(linhas1 + linhas2, rot1 + rot2, loc="upper left")
    plt.title("Evolução mensal nos EUA (2012–2014): Crimes vs. Interesse no GTA 5")
    plt.tight_layout()
    arq_fig = pasta_fig / "02_serie_crimes_vs_gtav.png"
    plt.savefig(arq_fig, dpi=150, bbox_inches="tight")
    plt.close()
    return arq_fig


def resumo_antes_depois(
    formato: str = "auto",
    base_sem_ext: Path = BASE_CRUZADO_SEM_EXT,
    df_cruzado: pl.DataFrame | None = None,
) -> tuple[pl.DataFrame, float | None]:
    df_lido = df_cruzado if df_cruzado is not None else ler_base_cruzada(formato, base_sem_ext)

    df = (
        df_lido.with_columns(
            expr_nome_mes_para_numero(pl.col("month")).alias("mes_num"),
            pl.col("year").cast(pl.Int64, strict=False).alias("year"),
        )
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

    mensal_us = (
        df.group_by("year", "mes_num")
        .agg(
            pl.col("actual_index_total").sum().alias("crimes_total_us"),
            pl.col("gta5_trends_media_mensal").first().alias("gta5_media"),
        )
        .drop_nulls()
    )

    corr_val = (
        mensal_us.select(pl.corr("crimes_total_us", "gta5_media").alias("corr_pearson"))["corr_pearson"][0]
        if mensal_us.height >= 2
        else None
    )

    print("\n=== PRÉ vs PÓS LANÇAMENTO DO GTA V (SET/2013) ===")
    print(comparativo)
    if corr_val is not None:
        print(f"\nCorrelação linear mensal (US, n={mensal_us.height}): {corr_val:.4f}")
    else:
        print("\nCorrelação linear mensal indisponível (amostra insuficiente).")

    return comparativo, corr_val


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Gera gráficos e resumos escolhendo o formato da base cruzada (parquet/csv)."
    )
    parser.add_argument(
        "--formato",
        "--entrada",
        dest="formato",
        choices=["auto", "parquet", "csv"],
        default="auto",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    PASTA_FIG.mkdir(parents=True, exist_ok=True)
    PASTA_PROC.mkdir(parents=True, exist_ok=True)
    plotar_benchmarks()
    df_cruzado = ler_base_cruzada(args.formato)
    plotar_serie_temporal_us(args.formato, df_cruzado=df_cruzado)
    resumo_antes_depois(args.formato, df_cruzado=df_cruzado)
    print(f"\nGráficos salvos em: {PASTA_FIG}")


if __name__ == "__main__":
    main()