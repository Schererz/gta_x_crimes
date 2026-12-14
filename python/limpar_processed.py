import argparse
from pathlib import Path

from data_common import ARQ_BENCH_HIST, PASTA_FIG, PASTA_PROC

PASTAS_LIMPAR_PADRAO: list[Path] = [
    PASTA_PROC,
    PASTA_FIG,
]
PASTAS_PROTEGIDAS_PADRAO: list[Path] = []
ARQUIVOS_MANTER_PADRAO: set[str] = {
    ARQ_BENCH_HIST.name,
}


def _esta_protegido(caminho: Path, pastas_protegidas: list[Path]) -> bool:
    resolvido = caminho.resolve()
    return any(
        resolvido == protegida or protegida in resolvido.parents
        for protegida in pastas_protegidas
    )


def limpar_arquivos_processados(
    pastas_limpar: list[Path] | None = None,
    pastas_protegidas: list[Path] | None = None,
    arquivos_manter: set[str] | None = None,
    dry_run: bool = False,
) -> list[Path]:
    alvos = pastas_limpar if pastas_limpar is not None else PASTAS_LIMPAR_PADRAO
    protegidas = (
        [p.resolve() for p in pastas_protegidas]
        if pastas_protegidas is not None
        else PASTAS_PROTEGIDAS_PADRAO
    )
    manter = arquivos_manter if arquivos_manter is not None else ARQUIVOS_MANTER_PADRAO

    removidos: list[Path] = []
    for pasta in alvos:
        if not pasta.exists():
            continue
        antes_pasta = len(removidos)
        for arq in pasta.rglob("*"):
            if arq.is_file() and not _esta_protegido(arq, protegidas) and arq.name not in manter:
                if not dry_run:
                    arq.unlink()
                removidos.append(arq)
        qtd_pasta = len(removidos) - antes_pasta
        print(f"{'[DRY-RUN] ' if dry_run else ''}Limpo: {pasta} ({qtd_pasta} arquivo(s) alvo)")

    return removidos


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Limpa arquivos processados e gráficos preservando o histórico de benchmarks."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Simula a limpeza sem apagar arquivos.",
    )
    args = parser.parse_args()
    limpar_arquivos_processados(dry_run=args.dry_run)


if __name__ == "__main__":
    main()