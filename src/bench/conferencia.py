"""Confere se duas saidas tem o mesmo conteudo. Roda fora da medicao."""

from pathlib import Path

import polars as pl


def como_parquet(saida: Path, esquema: pl.Schema | None = None) -> Path:
    """CSV nao guarda tipos: converte para Parquet usando o esquema informado."""
    if saida.suffix == ".parquet":
        return saida
    destino = saida.with_name(saida.stem + "__csv.parquet")
    if esquema is None:
        pl.scan_csv(saida, infer_schema_length=None).sink_parquet(destino)
    else:
        pl.scan_csv(saida, schema=esquema).sink_parquet(destino)
    return destino


def iguais(referencia: Path, outra: Path, chaves: list[str]) -> bool:
    """Compara uma coluna por vez, para nao estourar a memoria."""
    esquema = pl.scan_parquet(referencia).collect_schema()
    outra = como_parquet(outra, esquema)
    if pl.scan_parquet(outra).collect_schema() != esquema:
        return False

    def ordem(arquivo):
        colunas = pl.read_parquet(arquivo, columns=chaves)
        return colunas.with_row_index("linha").sort(chaves)["linha"]

    ordem_a, ordem_b = ordem(referencia), ordem(outra)
    if len(ordem_a) != len(ordem_b):
        return False
    return all(
        pl.read_parquet(referencia, columns=[c])[c]
        .gather(ordem_a)
        .equals(pl.read_parquet(outra, columns=[c])[c].gather(ordem_b))
        for c in esquema.names()
    )
