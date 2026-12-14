"""Graficos: desempenho (tempo, pico, razao) e crimes x interesse em GTA V."""

from datetime import date
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # sem janela: funciona igual no terminal do Windows e no Linux

import matplotlib.pyplot as plt

# Cor fixa por motor (paleta validada para daltonismo); o rotulo de valor complementa a cor.
CORES_MOTOR = {
    "polars_memoria": "#257de0",
    "polars_streaming": "#f47230",
    "duckdb": "#00b894",
    "duckdb_sem_ordem": "#8e5bd9",
}
TINTA, TINTA_SUAVE, GRADE = "#191919", "#666666", "#e4e4e4"
LANCAMENTO_GTA_V = date(2013, 9, 1)  # lancado em 17/09/2013; os dados sao mensais

METRICAS = (
    (
        "tempo_s",
        "tempo.png",
        "Tempo, mediana em segundos (barras finas: min-max)",
        "{:.2f}",
    ),
    ("pico_mb", "memoria.png", "Pico de memoria do processo, mediana em MiB", "{:.0f}"),
    (
        "proporcao_tempo",
        "razao_tempo.png",
        "Razao de tempo contra a referencia (1 = igual)",
        "{:.2f}",
    ),
    (
        "proporcao_memoria",
        "razao_pico.png",
        "Razao de pico de memoria contra a referencia",
        "{:.2f}",
    ),
)


def _estilizar(eixo) -> None:
    eixo.spines[["top", "right", "left"]].set_visible(False)
    eixo.spines["bottom"].set_color(GRADE)
    eixo.grid(axis="y", color=GRADE, linewidth=0.8)
    eixo.set_axisbelow(True)
    eixo.tick_params(colors=TINTA_SUAVE, length=0)


def _painel(eixo, linhas: list[dict], metrica: str, formato: str) -> None:
    """Barras agrupadas por caminho entrada->saida, uma cor por motor."""
    rotas = list(dict.fromkeys((x["entrada"], x["saida"]) for x in linhas))
    motores = [m for m in CORES_MOTOR if any(x["motor"] == m for x in linhas)]
    largura = 0.8 / len(motores)
    topo = max((x.get("tempo_s_max" if "tempo_s" in metrica else metrica) or 0) for x in linhas)
    for x in linhas:
        posicao = rotas.index((x["entrada"], x["saida"]))
        posicao += (motores.index(x["motor"]) - (len(motores) - 1) / 2) * largura
        valor = x[metrica]
        if valor is None or x["conferencia"] not in ("ok", "referencia"):
            eixo.annotate(
                x["conferencia"] if x["conferencia"] not in ("ok", "referencia") else "sem razao",
                (posicao, 0),
                xytext=(0, 3),
                textcoords="offset points",
                rotation=90,
                ha="center",
                va="bottom",
                fontsize=8,
                color=TINTA,
            )
            continue
        eixo.bar(posicao, valor, largura * 0.9, color=CORES_MOTOR[x["motor"]])
        alto = valor
        if metrica == "tempo_s":
            alto = x["tempo_s_max"]
            eixo.vlines(posicao, x["tempo_s_min"], alto, color=TINTA, linewidth=1)
        eixo.annotate(
            formato.format(valor),
            (posicao, alto),
            xytext=(0, 2),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=8,
            color=TINTA,
        )
    eixo.set_xticks(range(len(rotas)), [f"{a} -> {b}" for a, b in rotas])
    eixo.set_ylim(0, (topo or 1) * 1.18)
    eixo.set_xlim(-0.6, len(rotas) - 0.4)
    _estilizar(eixo)


def desempenho(tabela, destino: Path) -> list[Path]:
    resumo = tabela.to_dicts()
    destino.mkdir(parents=True, exist_ok=True)
    cenarios = list(dict.fromkeys(x["cenario"] for x in resumo))
    motores = [m for m in CORES_MOTOR if any(x["motor"] == m for x in resumo)]
    arquivos = []
    for metrica, nome, titulo, formato in METRICAS:
        figura, eixos = plt.subplots(
            len(cenarios),
            1,
            figsize=(10, 3 * len(cenarios) + 1),
            squeeze=False,
            layout="constrained",
        )
        for eixo, cenario in zip(eixos[:, 0], cenarios, strict=True):
            _painel(eixo, [x for x in resumo if x["cenario"] == cenario], metrica, formato)
            eixo.set_title(f"{cenario} (escala propria)", loc="left", color=TINTA, fontsize=10)
            if metrica.startswith("proporcao"):
                eixo.axhline(1, color=TINTA_SUAVE, linewidth=1, linestyle="--")
        legenda = [plt.Rectangle((0, 0), 1, 1, color=CORES_MOTOR[m]) for m in motores]
        figura.legend(
            legenda, motores, loc="outside lower center", ncols=len(motores), frameon=False
        )
        figura.suptitle(titulo, x=0.01, ha="left", color=TINTA)
        figura.savefig(destino / nome, dpi=130)
        plt.close(figura)
        arquivos.append(destino / nome)
    return arquivos


def serie_mensal(saida_cruzamento: Path, fora: tuple[str, ...]):
    """Totais nacionais por mes a partir do Parquet verificado do cruzamento.

    Os estados em `fora` saem da soma de todos os meses.
    """
    import polars as pl

    df = pl.read_parquet(saida_cruzamento, glob=False)
    return (
        df.group_by("date")
        .agg(
            pl.col("actual_index_total").filter(~pl.col("state_abb").is_in(list(fora))).sum(),
            pl.col("interesse_mes").first(),
        )
        .sort("date")
        .with_columns(pl.col("date").str.to_date("%Y-%m-%d"))
    )


def _nota(fora: tuple[str, ...]) -> str:
    linhas = ["Coincidencia no tempo nao indica causa."]
    if fora:
        linhas.append(
            f"Fora deste grafico, em todos os meses: {', '.join(fora)} "
            "(a agregacao do benchmark nao muda)."
        )
    if "FL" in fora:
        linhas.append(
            "A Florida (FL) informa quase tudo em dezembro: cerca de 40% do total nacional do mes."
        )
    linhas.append(
        "Agencias que informam o ano de uma vez inflam dezembro; nao sao necessariamente "
        "mais crimes."
    )
    return "\n".join(linhas)


def crimes_e_gta(saida_cruzamento: Path, destino: Path, fora: tuple[str, ...]) -> Path:
    """Dois paineis com o mesmo eixo de tempo (nunca dois eixos Y sobrepostos)."""
    destino.mkdir(parents=True, exist_ok=True)
    mensal = serie_mensal(saida_cruzamento, fora)
    sem = f", sem {', '.join(fora)}" if fora else ""
    datas = mensal["date"].to_list()
    figura, (crimes, interesse) = plt.subplots(
        2, 1, figsize=(11, 7), sharex=True, layout="constrained"
    )
    series = (
        (
            crimes,
            [v / 1000 for v in mensal["actual_index_total"]],
            f"Crimes de indice reportados (mil por mes, soma dos estados{sem})",
        ),
        (
            interesse,
            mensal["interesse_mes"].to_list(),
            'Interesse de busca por "GTA V" (Google Trends EUA, mensal, 0-100 no periodo)',
        ),
    )
    lancamento_visivel = datas[0] <= LANCAMENTO_GTA_V <= datas[-1]
    for eixo, valores, titulo in series:
        eixo.plot(datas, valores, color="#257de0", linewidth=2, marker="o", markersize=4)
        eixo.set_title(titulo, loc="left", fontsize=10, color=TINTA)
        eixo.set_ylim(0, 105 if eixo is interesse else None)
        _estilizar(eixo)
        if lancamento_visivel:
            eixo.axvline(LANCAMENTO_GTA_V, color=TINTA, linewidth=1, linestyle="--")
    if lancamento_visivel:
        crimes.annotate(
            "GTA V (set/2013)",
            (LANCAMENTO_GTA_V, 0),
            xytext=(4, 6),
            textcoords="offset points",
            fontsize=9,
            color=TINTA,
        )
    figura.supxlabel(_nota(fora), x=0.01, ha="left", fontsize=9, color=TINTA)
    arquivo = destino / "crimes_x_interesse_gta.png"
    figura.savefig(arquivo, dpi=130)
    plt.close(figura)
    return arquivo
