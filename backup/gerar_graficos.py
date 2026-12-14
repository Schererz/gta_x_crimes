import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import polars as pl

from bench_utils import medir_bloco, registrar_benchmark, tamanho_arquivo_mb

RAIZ = Path(__file__).resolve().parent.parent
PASTA_PROC = RAIZ / "data" / "processed"
PASTA_FIG = RAIZ / "outputs" / "graficos"
PASTA_BENCH = RAIZ / "outputs" / "benchmark"

BASE_CRUZADO_SEM_EXT = PASTA_PROC / "crimes_gtav_mensal_estado_2012_2014"
ARQ_BENCH = PASTA_BENCH / "historico_benchmarks.csv"

ORDEM_MESES = {
    "january": 1, "february": 2, "march": 3, "april": 4,
    "may": 5, "june": 6, "july": 7, "august": 8,
    "september": 9, "october": 10, "november": 11, "december": 12,
}


def _resolver_base_cruzada(formato: str) -> tuple[Path, str]:
    fmt = formato.lower()
    arq_pq = BASE_CRUZADO_SEM_EXT.with_suffix(".parquet")
    arq_csv = BASE_CRUZADO_SEM_EXT.with_suffix(".csv")

    if fmt == "parquet":
        if not arq_pq.exists():
            raise FileNotFoundError(f"Arquivo Parquet não encontrado: {arq_pq}")
        return arq_pq, "parquet"
    if fmt == "csv":
        if not arq_csv.exists():
            raise FileNotFoundError(f"Arquivo CSV não encontrado: {arq_csv}")
        return arq_csv, "csv"
    if fmt == "auto":
        if arq_pq.exists():
            return arq_pq, "parquet"
        if arq_csv.exists():
            return arq_csv, "csv"
        raise FileNotFoundError(f"Base cruzada não encontrada em '{arq_pq}' nem em '{arq_csv}'.")
    raise ValueError(f"Formato inválido: {formato}")


def _ler_base_cruzada(formato: str, etapa_leitura: str) -> pl.DataFrame:
    arq, fmt_real = _resolver_base_cruzada(formato)
    tam_mb = tamanho_arquivo_mb(arq)

    with medir_bloco() as m_read:
        df = pl.read_parquet(arq) if fmt_real == "parquet" else pl.read_csv(arq, infer_schema_length=10_000)

    registrar_benchmark(
        etapa=etapa_leitura,
        ferramenta="polars",
        modo="read",
        formato_entrada=fmt_real,
        formato_saida="-",
        tamanho_entrada_mb=tam_mb,
        tamanho_saida_mb=None,
        linhas_saida=df.height,
        colunas_saida=df.width,
        tempo_s=m_read.tempo_s,
        pico_mem_mb=m_read.pico_mem_mb,
        mem_fim_mb=m_read.mem_fim_mb,
        delta_mem_mb=m_read.delta_mem_mb,
    )
    print(
        f"[{etapa_leitura}] ({fmt_real} | {tam_mb:.2f} MB) -> "
        f"{m_read.tempo_s:.4f}s | pico={m_read.pico_mem_mb:.2f}MB | delta={m_read.delta_mem_mb:+.2f}MB"
    )
    return df


def plotar_benchmarks() -> None:
    if not ARQ_BENCH.exists():
        print(f"historico_benchmarks.csv não encontrado em: {ARQ_BENCH}")
        return

    PASTA_BENCH.mkdir(parents=True, exist_ok=True)
    tam_bench_mb = tamanho_arquivo_mb(ARQ_BENCH)

    with medir_bloco() as m_read:
        df = pl.read_csv(ARQ_BENCH).with_columns(
            (pl.col("ferramenta") + " (" + pl.col("modo") + ")").alias("config")
        )
        if "delta_mem_mb" not in df.columns:
            df = df.with_columns(pl.lit(None, dtype=pl.Float64).alias("delta_mem_mb"))
        if "mem_fim_mb" not in df.columns:
            df = df.with_columns(pl.lit(None, dtype=pl.Float64).alias("mem_fim_mb"))

        df = df.with_columns(
            pl.coalesce([pl.col("delta_mem_mb"), pl.col("pico_mem_mb")]).alias("mem_etapa_mb")
        )

    registrar_benchmark(
        etapa="leitura_historico_benchmarks",
        ferramenta="polars",
        modo="read_csv",
        formato_entrada="csv",
        formato_saida="-",
        tamanho_entrada_mb=tam_bench_mb,
        tamanho_saida_mb=None,
        linhas_saida=df.height,
        colunas_saida=df.width,
        tempo_s=m_read.tempo_s,
        pico_mem_mb=m_read.pico_mem_mb,
        mem_fim_mb=m_read.mem_fim_mb,
        delta_mem_mb=m_read.delta_mem_mb,
    )
    print(
        f"[leitura_historico_benchmarks] (csv | {tam_bench_mb:.2f} MB) -> "
        f"{m_read.tempo_s:.4f}s | pico={m_read.pico_mem_mb:.2f}MB | delta={m_read.delta_mem_mb:+.2f}MB"
    )

    with medir_bloco() as m_proc:
        aggs = [
            pl.col("tempo_s").mean().alias("tempo_medio_s"),
            pl.col("mem_etapa_mb").mean().alias("delta_mem_media_mb"),
            pl.col("pico_mem_mb").max().alias("pico_max_mb"),
        ]
        if "mem_fim_mb" in df.columns:
            aggs.append(pl.col("mem_fim_mb").mean().alias("mem_fim_media_mb"))
        if "tamanho_entrada_mb" in df.columns:
            aggs.append(pl.col("tamanho_entrada_mb").mean().alias("tam_entrada_medio_mb"))
        if "tamanho_saida_mb" in df.columns:
            aggs.append(pl.col("tamanho_saida_mb").mean().alias("tam_saida_medio_mb"))

        resumo = df.group_by("etapa", "config").agg(aggs).sort("etapa", "config")

    registrar_benchmark(
        etapa="processamento_resumo_benchmarks",
        ferramenta="polars",
        modo="agg",
        formato_entrada="csv",
        formato_saida="-",
        tamanho_entrada_mb=tam_bench_mb,
        tamanho_saida_mb=None,
        linhas_saida=resumo.height,
        colunas_saida=resumo.width,
        tempo_s=m_proc.tempo_s,
        pico_mem_mb=m_proc.pico_mem_mb,
        mem_fim_mb=m_proc.mem_fim_mb,
        delta_mem_mb=m_proc.delta_mem_mb,
    )
    print(
        f"[processamento_resumo_benchmarks] -> {m_proc.tempo_s:.4f}s | "
        f"pico={m_proc.pico_mem_mb:.2f}MB | delta={m_proc.delta_mem_mb:+.2f}MB"
    )

    print("\n=== RESUMO BENCHMARKS (MÉDIA) ===")
    print(resumo)

    resumo_plot = (
        resumo.with_columns(
            (pl.col("etapa") + " [" + pl.col("config") + "]").alias("rotulo")
        )
        .sort("tempo_medio_s", descending=False)
    )

    rotulos = resumo_plot["rotulo"].to_list()
    tempos = resumo_plot["tempo_medio_s"].to_list()
    deltas = resumo_plot["delta_mem_media_mb"].to_list()
    pos = list(range(len(rotulos)))

    altura_fig = max(6.0, len(rotulos) * 0.52)
    fig, axes = plt.subplots(1, 2, figsize=(16, altura_fig))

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
    margem_esq = min(0.0, min_d) - span_d * 0.18
    margem_dir = max(0.0, max_d) + span_d * 0.28
    axes[1].set_xlim(margem_esq, margem_dir)
    axes[1].bar_label(barras_m, fmt="%+.1f MB", padding=4)

    fig.subplots_adjust(wspace=0.42, right=0.97)
    plt.tight_layout()
    plt.savefig(PASTA_BENCH / "01_benchmarks_tempo_memoria.png", dpi=150, bbox_inches="tight")
    plt.close()


def plotar_serie_temporal_us(formato: str) -> None:
    df_lido = _ler_base_cruzada(formato, "leitura_serie_temporal_us")

    with medir_bloco() as m_proc:
        df = df_lido.with_columns(
            pl.col("month").cast(pl.Utf8).str.strip_chars().str.to_lowercase().replace(ORDEM_MESES).cast(pl.Int64).alias("mes_num")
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

    registrar_benchmark(
        etapa="processamento_serie_temporal_us",
        ferramenta="polars",
        modo="agg",
        formato_entrada="-",
        formato_saida="-",
        tamanho_entrada_mb=None,
        tamanho_saida_mb=None,
        linhas_saida=mensal_us.height,
        colunas_saida=mensal_us.width,
        tempo_s=m_proc.tempo_s,
        pico_mem_mb=m_proc.pico_mem_mb,
        mem_fim_mb=m_proc.mem_fim_mb,
        delta_mem_mb=m_proc.delta_mem_mb,
    )
    print(
        f"[processamento_serie_temporal_us] -> {m_proc.tempo_s:.4f}s | "
        f"pico={m_proc.pico_mem_mb:.2f}MB | delta={m_proc.delta_mem_mb:+.2f}MB"
    )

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
    plt.savefig(PASTA_FIG / "02_serie_crimes_vs_gtav.png", dpi=150, bbox_inches="tight")
    plt.close()


def resumo_antes_depois(formato: str) -> None:
    df_lido = _ler_base_cruzada(formato, "leitura_resumo_antes_depois")

    with medir_bloco() as m_proc:
        df = (
            df_lido.with_columns(
                pl.col("month").cast(pl.Utf8).str.strip_chars().str.to_lowercase().replace(ORDEM_MESES).cast(pl.Int64).alias("mes_num")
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
        corr = mensal_us.select(pl.corr("crimes_total_us", "gta5_media").alias("corr_pearson"))["corr_pearson"][0]

    registrar_benchmark(
        etapa="processamento_resumo_antes_depois",
        ferramenta="polars",
        modo="agg",
        formato_entrada="-",
        formato_saida="-",
        tamanho_entrada_mb=None,
        tamanho_saida_mb=None,
        linhas_saida=comparativo.height,
        colunas_saida=comparativo.width,
        tempo_s=m_proc.tempo_s,
        pico_mem_mb=m_proc.pico_mem_mb,
        mem_fim_mb=m_proc.mem_fim_mb,
        delta_mem_mb=m_proc.delta_mem_mb,
    )
    print(
        f"[processamento_resumo_antes_depois] -> {m_proc.tempo_s:.4f}s | "
        f"pico={m_proc.pico_mem_mb:.2f}MB | delta={m_proc.delta_mem_mb:+.2f}MB"
    )

    print("\n=== PRÉ vs PÓS LANÇAMENTO DO GTA V (SET/2013) ===")
    print(comparativo)
    print(f"\nCorrelação linear mensal (US, n={mensal_us.height}): {corr:.4f}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Gera gráficos e resumos escolhendo o formato da base cruzada (parquet/csv).")
    parser.add_argument("--formato", "--entrada", dest="formato", choices=["auto", "parquet", "csv"], default="auto")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    PASTA_FIG.mkdir(parents=True, exist_ok=True)
    PASTA_BENCH.mkdir(parents=True, exist_ok=True)
    plotar_benchmarks()
    plotar_serie_temporal_us(args.formato)
    resumo_antes_depois(args.formato)
    print(f"\nGráficos salvos em: {PASTA_FIG}")
    print(f"Gráfico de benchmark salvo em: {PASTA_BENCH / '01_benchmarks_tempo_memoria.png'}")


if __name__ == "__main__":
    main()