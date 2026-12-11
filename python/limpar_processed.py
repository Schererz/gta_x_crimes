from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
PASTAS_LIMPAR = [
    RAIZ / "data" / "processed",
    RAIZ / "outputs" / "graficos",
]
PASTAS_PROTEGIDAS = [
    (RAIZ / "outputs" / "benchmark").resolve(),
]
ARQUIVOS_MANTER = {
    "historico_benchmarks.csv",
}


def _esta_protegido(caminho: Path) -> bool:
    resolvido = caminho.resolve()
    return any(
        resolvido == protegida or protegida in resolvido.parents
        for protegida in PASTAS_PROTEGIDAS
    )


for pasta in PASTAS_LIMPAR:
    if pasta.exists():
        for arq in pasta.rglob("*"):
            if arq.is_file() and not _esta_protegido(arq) and arq.name not in ARQUIVOS_MANTER:
                arq.unlink()
        print(f"Limpo: {pasta}")