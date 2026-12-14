from dataclasses import dataclass
from pathlib import Path

from bench.fontes.base import Fonte
from bench.tipos import literal_sql


@dataclass(frozen=True)
class FonteParquet(Fonte):
    def ler_polars(self):
        import polars as pl

        return pl.scan_parquet(list(self.arquivos), glob=False)

    def sql_duckdb(self) -> str:
        arquivos = ", ".join(literal_sql(a.as_posix()) for a in self.arquivos)
        return f"read_parquet([{arquivos}])"

    def colunas_do_arquivo(self, arquivo: Path) -> list[str]:
        import polars as pl

        return pl.scan_parquet(arquivo, glob=False).collect_schema().names()

    def conferir(self) -> None:
        import polars as pl

        from bench.erros import ErroConfig
        from bench.tipos import esquema_polars

        super().conferir()
        esperado = esquema_polars(self.esquema)
        for arquivo in self.arquivos:
            achado = dict(pl.scan_parquet(arquivo, glob=False).collect_schema())
            errados = [c for c, t in esperado.items() if achado[c] != t]
            if errados:
                raise ErroConfig(f"Tipos de {arquivo.name} diferem do esquema: {errados[:8]}")
