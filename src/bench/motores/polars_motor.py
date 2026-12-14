"""Polars lazy: em memoria (collect + write_*) e streaming (sink_*)."""

import os
from collections.abc import Mapping
from pathlib import Path

from bench.cenarios.base import Cenario
from bench.fontes.base import Fonte
from bench.motores.base import Motor


class MotorPolars(Motor):
    def preparar(self) -> None:
        os.environ["POLARS_MAX_THREADS"] = str(self.threads)  # precisa vir antes do import
        import polars  # noqa: F401

    def threads_efetivas(self) -> int:
        import polars as pl

        return pl.thread_pool_size()

    def _opcoes_parquet(self) -> dict:
        return {
            "compression": self.parquet.compressao,
            "compression_level": self.parquet.nivel,
            "row_group_size": self.parquet.linhas_por_grupo,
        }


class MotorPolarsMemoria(MotorPolars):
    nome = "polars_memoria"

    def executar(
        self, cenario: Cenario, fontes: Mapping[str, Fonte], destino: Path, formato: str
    ) -> None:
        df = cenario.plano_polars(fontes).collect(engine="in-memory")
        if formato == "parquet":
            df.write_parquet(destino, **self._opcoes_parquet())
        else:
            df.write_csv(destino)


class MotorPolarsStreaming(MotorPolars):
    nome = "polars_streaming"

    def executar(
        self, cenario: Cenario, fontes: Mapping[str, Fonte], destino: Path, formato: str
    ) -> None:
        plano = cenario.plano_polars(fontes)
        if formato == "parquet":
            plano.sink_parquet(destino, engine="streaming", **self._opcoes_parquet())
        else:
            plano.sink_csv(destino, engine="streaming")
