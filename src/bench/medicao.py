"""Mede UMA execucao em um processo novo, para a memoria nao contaminar a proxima."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path


def pico_memoria_mb() -> float:
    """Maior memoria usada pelo processo desde que comecou."""
    if sys.platform == "win32":
        import psutil

        return psutil.Process().memory_info().peak_wset / 2**20
    for linha in Path("/proc/self/status").read_text().splitlines():  # Linux
        if linha.startswith("VmHWM:"):
            return int(linha.split()[1]) / 1024
    raise RuntimeError("Medicao de memoria disponivel apenas em Windows e Linux.")


def medir(trabalho: dict) -> dict:
    """Devolve {"tempo_s", "pico_mb"} ou {"erro"}."""
    processo = subprocess.run(
        [sys.executable, "-m", "bench.medicao"],
        input=json.dumps(trabalho),
        check=False,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        env={**os.environ, "POLARS_MAX_THREADS": str(trabalho["threads"])},
    )
    if processo.returncode != 0:
        return {"erro": processo.stderr.strip()[-500:] or f"codigo {processo.returncode}"}
    return json.loads(processo.stdout.splitlines()[-1])


def _filho() -> None:
    from bench.cenarios import CENARIOS
    from bench.motores import MOTORES

    trabalho = json.loads(sys.stdin.read())
    motor = MOTORES[trabalho["motor"]]()
    motor.preparar(trabalho["threads"])
    inicio = time.perf_counter()
    motor.executar(CENARIOS[trabalho["cenario"]], trabalho)
    tempo = time.perf_counter() - inicio
    print(json.dumps({"tempo_s": tempo, "pico_mb": pico_memoria_mb()}))


if __name__ == "__main__":
    _filho()
