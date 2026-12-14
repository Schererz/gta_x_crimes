"""DuckDB: COPY (consulta) TO arquivo, sem tabela intermediaria."""

from collections.abc import Mapping
from pathlib import Path

from bench.cenarios.base import Cenario
from bench.fontes.base import Fonte
from bench.motores.base import Motor
from bench.tipos import literal_sql


class MotorDuckDB(Motor):
    nome = "duckdb"

    def preparar(self) -> None:
        import duckdb

        self._conexao = duckdb.connect()
        self._conexao.execute(f"PRAGMA threads={int(self.threads)}")

    def threads_efetivas(self) -> int:
        consulta = "SELECT current_setting('threads')"
        return int(self._conexao.execute(consulta).fetchone()[0])

    def executar(
        self, cenario: Cenario, fontes: Mapping[str, Fonte], destino: Path, formato: str
    ) -> None:
        if formato == "parquet":
            opcoes = (
                f"FORMAT parquet, COMPRESSION {self.parquet.compressao}, "
                f"ROW_GROUP_SIZE {int(self.parquet.linhas_por_grupo)}"
            )
            if self.parquet.compressao == "zstd":  # o DuckDB recusa nivel nos outros
                opcoes += f", COMPRESSION_LEVEL {int(self.parquet.nivel)}"
        else:
            opcoes = "FORMAT csv, HEADER true"
        consulta = cenario.consulta_duckdb(fontes)
        self._conexao.execute(f"COPY ({consulta}) TO {literal_sql(destino.as_posix())} ({opcoes})")
