"""Registro dos motores disponiveis."""

from bench.motores.base import Motor, OpcoesParquet
from bench.motores.duckdb_motor import MotorDuckDB
from bench.motores.polars_motor import MotorPolarsMemoria, MotorPolarsStreaming

MOTORES: dict[str, type[Motor]] = {
    classe.nome: classe for classe in (MotorPolarsMemoria, MotorPolarsStreaming, MotorDuckDB)
}

__all__ = ["MOTORES", "Motor", "OpcoesParquet"]
