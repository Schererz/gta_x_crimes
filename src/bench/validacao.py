"""Equivalencia entre saidas. Roda no processo pai, depois de todas as medicoes.

As saidas podem ter o tamanho da base inteira, entao nunca se carregam duas tabelas
completas: CSV vira um Parquet temporario em streaming e a comparacao le uma coluna por vez.
"""

import csv
from pathlib import Path

from bench.tipos import Esquema, esquema_polars

TOLERANCIA_RELATIVA = 1e-9
"""So para colunas decimais: somas e medias podem diferir no ultimo bit entre motores."""


class Divergencia(Exception):
    """A saida nao corresponde ao esperado."""


def preparar_saida(arquivo: Path, formato: str, esquema: Esquema, temporario: Path) -> Path:
    """Confere colunas e tipos e devolve um Parquet com o conteudo da saida.

    Parquet: o esquema gravado deve ser identico; devolve o proprio arquivo. CSV nao
    guarda tipos, entao o cabecalho deve ser identico e todo valor deve ser lido
    estritamente no tipo declarado; o resultado vai para `temporario`.
    """
    import polars as pl

    esperado = esquema_polars(esquema)
    if not arquivo.is_file():
        raise Divergencia("arquivo de saida nao foi criado")
    if formato == "parquet":
        achado = pl.scan_parquet(arquivo, glob=False).collect_schema()
        if list(achado.items()) != list(esperado.items()):
            diferentes = [c for c, t in achado.items() if esperado.get(c) != t]
            motivo = diferentes[:8] or "ordem ou quantidade"
            raise Divergencia(f"colunas ou tipos diferentes: {motivo}")
        return arquivo
    with arquivo.open(encoding="utf-8", newline="") as f:
        cabecalho = next(csv.reader(f), [])
    if cabecalho != list(esperado):
        raise Divergencia("cabecalho CSV diferente do esperado")
    try:
        pl.scan_csv(arquivo, schema=esperado, glob=False).sink_parquet(
            temporario, engine="streaming"
        )
    except pl.exceptions.PolarsError as erro:
        raise Divergencia(f"CSV nao pode ser lido nos tipos declarados: {erro}"[:400]) from erro
    return temporario


def contar_linhas(arquivo: Path) -> int:
    import polars as pl

    return pl.scan_parquet(arquivo, glob=False).select(pl.len()).collect().item()


def _coluna(arquivo: Path, nome: str):
    import polars as pl

    return pl.read_parquet(arquivo, columns=[nome], glob=False).to_series()


def ordem_por_chaves(arquivo: Path, chaves: tuple[str, ...]):
    """Indices que ordenam o arquivo pelas chaves; exige que elas identifiquem cada linha."""
    import polars as pl

    df = pl.read_parquet(arquivo, columns=list(chaves), glob=False)
    if df.is_duplicated().any():
        raise Divergencia(f"chaves {list(chaves)} nao sao unicas")
    return df.with_row_index("__linha__").sort(list(chaves))["__linha__"]


def _iguais(a, b):
    """Mascara booleana; nulo so e igual a nulo."""
    import polars as pl

    if a.dtype != pl.Float64:
        return a.eq_missing(b)
    x, y = pl.col("a"), pl.col("b")
    folga = pl.max_horizontal(x.abs(), y.abs()) * TOLERANCIA_RELATIVA
    proximos = ((x - y).abs() <= folga).fill_null(False)
    return pl.DataFrame({"a": a, "b": b}).select(proximos | x.eq_missing(y)).to_series()


def comparar(referencia: Path, candidata: Path, chaves: tuple[str, ...]) -> None:
    """Compara dois Parquets coluna a coluna, ordenados pelas chaves."""
    import polars as pl

    esquema = pl.scan_parquet(referencia, glob=False).collect_schema()
    if esquema != pl.scan_parquet(candidata, glob=False).collect_schema():
        raise Divergencia("esquemas diferentes")
    linhas, linhas_ref = contar_linhas(candidata), contar_linhas(referencia)
    if linhas != linhas_ref:
        raise Divergencia(f"{linhas} linhas; referencia tem {linhas_ref}")
    ordem_ref = ordem_por_chaves(referencia, chaves)
    ordem_cand = ordem_por_chaves(candidata, chaves)
    for nome in esquema.names():
        a = _coluna(referencia, nome).gather(ordem_ref)
        b = _coluna(candidata, nome).gather(ordem_cand)
        iguais = _iguais(a, b)
        if not iguais.all():
            linha = (~iguais).arg_true()[0]
            raise Divergencia(
                f"coluna {nome}: {(~iguais).sum()} valores diferentes "
                f"(ex.: {a[linha]!r} x {b[linha]!r})"
            )
