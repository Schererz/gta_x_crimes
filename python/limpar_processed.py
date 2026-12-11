from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
PASTAS_LIMPAR = [
    RAIZ / "data" / "processed",
    RAIZ / "outputs" / "graficos",
]
ARQUIVOS_MANTER = {
    "historico_benchmarks.csv",
}

for pasta in PASTAS_LIMPAR:
    if pasta.exists():
        for arq in pasta.rglob("*"):
            if arq.is_file() and arq.name not in ARQUIVOS_MANTER:
                arq.unlink()
        print(f"Limpo: {pasta}")