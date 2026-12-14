"""Leitura de CSV com o mesmo dialeto e o mesmo esquema nos dois motores."""

import csv
from dataclasses import dataclass
from pathlib import Path

from bench.fontes.base import Fonte
from bench.tipos import esquema_duckdb, esquema_polars, literal_sql


@dataclass(frozen=True)
class FonteCSV(Fonte):
    nulos: tuple[str, ...] = ("NA", "")

    def ler_polars(self):
        import polars as pl

        return pl.scan_csv(
            list(self.arquivos),
            schema=esquema_polars(self.esquema),
            null_values=list(self.nulos),
            has_header=True,
            separator=",",
            quote_char='"',
            glob=False,
        )

    def sql_duckdb(self) -> str:
        arquivos = ", ".join(literal_sql(a.as_posix()) for a in self.arquivos)
        colunas = ", ".join(
            f"{literal_sql(c)}: {literal_sql(t)}" for c, t in esquema_duckdb(self.esquema).items()
        )
        nulos = ", ".join(literal_sql(n) for n in self.nulos)
        return (
            f"read_csv([{arquivos}], auto_detect=false, header=true, delim=',', quote='\"', "
            f"escape='\"', nullstr=[{nulos}], columns={{{colunas}}})"
        )

    def colunas_do_arquivo(self, arquivo: Path) -> list[str]:
        with arquivo.open(encoding="utf-8-sig", newline="") as f:
            return next(csv.reader(f), [])
