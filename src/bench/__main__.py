"""Ponto de entrada: python -m bench [config.yaml] [--rapido]"""

import argparse
import random
import shutil
from itertools import product
from pathlib import Path

import polars as pl
import yaml

from bench import conferencia, graficos
from bench.cenarios import CENARIOS
from bench.medicao import medir

EIXOS = ["cenario", "entrada", "saida", "motor"]


def carregar(arquivo: Path, rapido: bool) -> dict:
    config = yaml.safe_load(arquivo.read_text(encoding="utf-8"))
    if rapido:
        config.update(anos=config["anos"][:1], repeticoes=1, pasta_saida="outputs/rapido")
    if config["referencia"] not in config["motores"]:
        raise SystemExit("'referencia' precisa estar na lista de motores.")
    return config


def montar_trabalhos(config: dict, raiz: Path) -> list[dict]:
    """Uma entrada para cada combinacao de cenario, formato e motor."""
    dados = config["dados"]

    def crimes(formato):
        caminhos = [raiz / dados["crimes"].format(ano=a, formato=formato) for a in config["anos"]]
        for caminho in caminhos:
            if not caminho.is_file():
                raise SystemExit(f"Arquivo nao encontrado: {caminho}")
        return [c.as_posix() for c in caminhos]

    esquema = pl.read_parquet_schema(crimes("parquet")[0])
    pasta = raiz / config["pasta_saida"] / "temporario"
    fixo = {
        "esquema": {coluna: str(tipo) for coluna, tipo in esquema.items()},
        "anos": config["anos"],
        "estados_excluidos": config["estados_excluidos"],
        "threads": config["threads"],
        "trends_mensal": (raiz / dados["trends_mensal"]).as_posix(),
        "trends_estados": (raiz / dados["trends_estados"]).as_posix(),
    }
    combinacoes = product(
        config["cenarios"], config["entradas"], config["saidas"], config["motores"]
    )
    return [
        {
            **fixo,
            **dict(zip(EIXOS, c, strict=True)),
            "crimes": crimes(c[1]),
            "destino": (pasta / f"{'__'.join((c[0], c[1], c[3]))}.{c[2]}").as_posix(),
        }
        for c in combinacoes
    ]


def conferir(trabalhos: list[dict], referencia: str) -> list[dict]:
    """Compara cada saida com a do motor de referencia (mesma entrada e formato)."""
    saidas = {tuple(t[e] for e in EIXOS): Path(t["destino"]) for t in trabalhos}
    linhas = []
    for chave, arquivo in saidas.items():
        cenario, entrada, formato, motor = chave
        base = saidas[cenario, entrada, formato, referencia]
        if not arquivo.is_file() or not base.is_file():
            status = "falhou"
        elif motor == referencia:
            status = "referencia"
        else:
            base = conferencia.como_parquet(base)
            chaves = CENARIOS[cenario].chaves
            status = "ok" if conferencia.iguais(base, arquivo, chaves) else "DIFERENTE"
        linhas.append({**dict(zip(EIXOS, chave, strict=True)), "conferencia": status})
    return linhas


def resumir(medicoes: list[dict], status: list[dict], referencia: str) -> pl.DataFrame:
    """Mediana por combinacao e proporcao em relacao ao motor de referencia."""
    medianas = (
        pl.DataFrame(medicoes, infer_schema_length=None)
        .group_by(EIXOS, maintain_order=True)
        .agg(
            pl.col("tempo_s", "pico_mb").median(),
            tempo_s_min=pl.col("tempo_s").min(),
            tempo_s_max=pl.col("tempo_s").max(),
        )
    )
    medianas = pl.DataFrame(status).join(medianas, on=EIXOS, how="left")  # mantem as falhas
    base = medianas.filter(pl.col("motor") == referencia).select(*EIXOS[:3], "tempo_s", "pico_mb")
    return (
        medianas.join(base, on=EIXOS[:3], how="left", suffix="_ref")
        .with_columns(
            proporcao_tempo=(pl.col("tempo_s") / pl.col("tempo_s_ref")).round(2),
            proporcao_memoria=(pl.col("pico_mb") / pl.col("pico_mb_ref")).round(2),
        )
        .drop("tempo_s_ref", "pico_mb_ref")
        .sort(EIXOS)
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", nargs="?", default="config.yaml", type=Path)
    parser.add_argument("--rapido", action="store_true", help="1 ano e 1 repeticao")
    args = parser.parse_args()

    config = carregar(args.config, args.rapido)
    raiz = args.config.resolve().parent
    pasta = raiz / config["pasta_saida"]
    trabalhos = montar_trabalhos(config, raiz)
    temporario = pasta / "temporario"
    shutil.rmtree(temporario, ignore_errors=True)
    temporario.mkdir(parents=True, exist_ok=True)

    fila = trabalhos * config["repeticoes"]
    random.shuffle(fila)  # evita que um motor sempre rode depois do mesmo
    medicoes = []
    for numero, trabalho in enumerate(fila, start=1):
        resultado = medir(trabalho)
        identificacao = {e: trabalho[e] for e in EIXOS}
        print(f"[{numero}/{len(fila)}] {' '.join(identificacao.values())}", flush=True)
        if "erro" in resultado:
            print("   FALHOU:", resultado["erro"])
            Path(trabalho["destino"]).unlink(missing_ok=True)
        else:
            medicoes.append({**identificacao, **resultado})
    if not medicoes:
        raise SystemExit("Nenhuma medicao funcionou.")

    print("Conferindo os resultados...")
    status = conferir(trabalhos, config["referencia"])
    resumo = resumir(medicoes, status, config["referencia"])
    pl.DataFrame(medicoes).write_csv(pasta / "medicoes.csv")
    resumo.write_csv(pasta / "resumo.csv")
    graficos.desempenho(resumo, pasta)
    for trabalho in trabalhos:
        cruzamento = Path(trabalho["destino"])
        if trabalho["cenario"] == "cruzamento" and cruzamento.is_file():
            graficos.crimes_e_gta(
                conferencia.como_parquet(cruzamento), pasta, tuple(config["fora_do_grafico"])
            )
            break
    shutil.rmtree(temporario, ignore_errors=True)
    with pl.Config(tbl_rows=-1, tbl_cols=-1, tbl_width_chars=140):
        print(resumo)
    print(f"Resultados em: {pasta}")


if __name__ == "__main__":
    main()
