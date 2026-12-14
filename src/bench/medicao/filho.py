"""Processo filho: executa UMA medicao e devolve uma linha JSON na saida padrao.

Recebe o trabalho em JSON pela entrada padrao. O cronometro cobre apenas
`Motor.executar` (ler, transformar, gravar); imports ficam de fora.
"""

import json
import sys
import time
from pathlib import Path

from bench.medicao.memoria import pico_memoria_mb

MARCA = "@@medicao "


def executar(trabalho: dict) -> dict:
    from bench.config import carregar_config
    from bench.motores import MOTORES

    config = carregar_config(Path(trabalho["config"]))
    motor = MOTORES[trabalho["motor"]](config.execucao.threads, config.parquet)
    motor.preparar()
    cenario = config.projeto.cenarios()[trabalho["cenario"]]
    fontes = config.projeto.fontes(trabalho["formato_entrada"])
    destino = Path(trabalho["destino"])
    base_mb = pico_memoria_mb()

    inicio = time.perf_counter()
    motor.executar(cenario, fontes, destino, trabalho["formato_saida"])
    tempo_s = time.perf_counter() - inicio

    return {
        "tempo_s": tempo_s,
        "pico_mb": pico_memoria_mb(),
        "base_mb": base_mb,
        "threads": motor.threads_efetivas(),
    }


def main() -> int:
    try:
        resposta = executar(json.loads(sys.stdin.read()))
        codigo = 0
    except BaseException as erro:  # panics do Polars nao herdam de Exception
        resposta = {"erro": f"{type(erro).__name__}: {erro}"[:2000]}
        codigo = 1
    print(MARCA + json.dumps(resposta), flush=True)
    return codigo


if __name__ == "__main__":
    sys.exit(main())
