"""COMO executar um cenario. Todos os motores leem, transformam e gravam."""

from abc import ABC, abstractmethod

from bench.cenarios import Cenario, texto_sql

PARQUET = {"compression": "zstd", "compression_level": 3, "row_group_size": 122_880}


class Motor(ABC):
    @abstractmethod
    def preparar(self, threads: int) -> None:
        """Importa a biblioteca. Fica fora do tempo medido."""

    @abstractmethod
    def executar(self, cenario: Cenario, trabalho: dict) -> None:
        """Trecho cronometrado."""


class PolarsMemoria(Motor):
    def preparar(self, threads):
        import polars  # noqa: F401  (as threads vem de POLARS_MAX_THREADS)

    def executar(self, cenario, trabalho):
        tabela = cenario.polars(trabalho).collect(engine="in-memory")
        if trabalho["saida"] == "parquet":
            tabela.write_parquet(trabalho["destino"], **PARQUET)
        else:
            tabela.write_csv(trabalho["destino"])


class PolarsStreaming(PolarsMemoria):
    def executar(self, cenario, trabalho):
        plano = cenario.polars(trabalho)
        if trabalho["saida"] == "parquet":
            plano.sink_parquet(trabalho["destino"], engine="streaming", **PARQUET)
        else:
            plano.sink_csv(trabalho["destino"], engine="streaming")


class DuckDB(Motor):
    def preparar(self, threads):
        import duckdb

        self.conexao = duckdb.connect()
        self.conexao.execute(f"PRAGMA threads={int(threads)}")

    def executar(self, cenario, trabalho):
        opcoes = "FORMAT csv, HEADER true"
        if trabalho["saida"] == "parquet":
            opcoes = "FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 3, ROW_GROUP_SIZE 122880"
        destino = texto_sql(trabalho["destino"])
        self.conexao.execute(f"COPY ({cenario.sql(trabalho)}) TO {destino} ({opcoes})")


class DuckDBSemOrdem(DuckDB):
    """DuckDB sem a obrigacao de gravar as linhas na ordem original: gasta menos memoria."""

    def preparar(self, threads):
        super().preparar(threads)
        self.conexao.execute("SET preserve_insertion_order=false")


MOTORES = {
    "duckdb_sem_ordem": DuckDBSemOrdem,
    "polars_memoria": PolarsMemoria,
    "polars_streaming": PolarsStreaming,
    "duckdb": DuckDB,
}
