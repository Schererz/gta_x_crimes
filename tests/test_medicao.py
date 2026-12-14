"""A medicao roda em processo novo, com threads fixadas e pico proprio."""

import pytest

from bench.medicao.executor import Trabalho, medir
from bench.medicao.memoria import pico_memoria_mb


def _trabalho(projeto, motor, entrada="parquet"):
    return Trabalho(
        config=str(projeto.gravar()),
        cenario="agregacao",
        motor=motor,
        formato_entrada=entrada,
        formato_saida="parquet",
        destino=str(projeto.raiz / f"saida_{motor}.parquet"),
    )


@pytest.mark.parametrize("motor", ["polars_memoria", "polars_streaming", "duckdb"])
def test_pico_do_filho_nao_herda_o_do_pai(projeto, motor):
    lastro = bytearray(600 * 2**20)
    lastro[::4096] = b"x" * len(lastro[::4096])  # toca as paginas
    assert pico_memoria_mb() > 600
    medicao = medir(_trabalho(projeto, motor), threads=1, timeout_s=120)
    assert medicao.sucesso, medicao.erro
    assert 0 < medicao.base_mb <= medicao.pico_mb < 400
    assert medicao.tempo_s > 0
    assert medicao.threads == 1
    del lastro


@pytest.mark.parametrize("motor", ["polars_memoria", "polars_streaming", "duckdb"])
def test_falha_do_motor_vira_resultado(projeto, motor):
    (projeto.raiz / "data/crimes_2012.parquet").write_bytes(b"isto nao e parquet")
    medicao = medir(_trabalho(projeto, motor), threads=1, timeout_s=120)
    assert not medicao.sucesso
    assert medicao.erro.startswith("codigo 1")


def test_saida_antiga_e_apagada_antes_de_medir(projeto):
    trabalho = _trabalho(projeto, "duckdb")
    destino = projeto.raiz / "saida_duckdb.parquet"
    destino.write_bytes(b"velho")
    (projeto.raiz / "data/crimes_2012.parquet").unlink()
    assert not medir(trabalho, threads=1, timeout_s=120).sucesso
    assert not destino.exists()


def test_tempo_limite(projeto):
    medicao = medir(_trabalho(projeto, "duckdb"), threads=1, timeout_s=0.01)
    assert not medicao.sucesso
    assert "tempo limite" in medicao.erro
