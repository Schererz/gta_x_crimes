"""Falha e divergencia de um motor nao derrubam o resto e anulam a razao."""

from pathlib import Path

import polars as pl
import pytest

from bench.config import carregar_config
from bench.medicao.executor import Medicao, medir
from bench.orquestrador import rodar
from bench.tipos import Tipo
from bench.validacao import Divergencia, comparar, preparar_saida

ESQUEMA = {"k": Tipo.INTEIRO, "v": Tipo.DECIMAL}


def _df(k, v):
    return pl.DataFrame({"k": k, "v": v}, schema={"k": pl.Int64, "v": pl.Float64})


def _par(tmp_path, a, b):
    caminhos = tmp_path / "a.parquet", tmp_path / "b.parquet"
    for df, caminho in zip((a, b), caminhos, strict=True):
        df.write_parquet(caminho)
    return caminhos


def test_compara_ignorando_ordem_e_ultimo_bit(tmp_path):
    par = _par(tmp_path, _df([1, 2], [0.1 + 0.2, None]), _df([2, 1], [None, 0.3]))
    comparar(*par, ("k",))


@pytest.mark.parametrize(
    "candidata",
    [_df([1, 2], [1.0, 2.5]), _df([1, 2], [1.0, None]), _df([1], [1.0]), _df([1, 1], [1.0, 2.0])],
)
def test_detecta_divergencia(tmp_path, candidata):
    with pytest.raises(Divergencia):
        comparar(*_par(tmp_path, _df([1, 2], [1.0, 2.0]), candidata), ("k",))


def test_tipo_errado_na_saida(tmp_path):
    temporario = tmp_path / "t.parquet"
    parquet = tmp_path / "a.parquet"
    pl.DataFrame({"k": [1.0], "v": [1.0]}).write_parquet(parquet)
    with pytest.raises(Divergencia, match="tipos"):
        preparar_saida(parquet, "parquet", ESQUEMA, temporario)
    arquivo = tmp_path / "a.csv"
    arquivo.write_text("k,v\n1.5,2\n", encoding="utf-8")
    with pytest.raises(Divergencia, match="tipos declarados"):
        preparar_saida(arquivo, "csv", ESQUEMA, temporario)


def _reduzir(projeto):
    projeto.dados["execucao"].update(
        cenarios=["agregacao"],
        formatos_entrada=["parquet"],
        formatos_saida=["parquet"],
        repeticoes=2,
    )
    return carregar_config(projeto.gravar())


def _status(resumo):
    return {x["motor"]: (x["status"], x["razao_tempo"] is not None) for x in resumo}


def test_falha_de_um_motor(projeto):
    def medidor(trabalho, threads, timeout_s):
        if trabalho.motor == "duckdb":
            return Medicao(sucesso=False, erro="estourou")
        return medir(trabalho, threads, timeout_s)

    resumo = rodar(_reduzir(projeto), medidor, avisar=lambda _: None)
    assert _status(resumo) == {
        "polars_memoria": ("ok", True),
        "polars_streaming": ("ok", True),
        "duckdb": ("falhou", False),
    }


def test_divergencia_anula_a_razao(projeto):
    def medidor(trabalho, threads, timeout_s):
        medicao = medir(trabalho, threads, timeout_s)
        if trabalho.motor == "duckdb":
            destino = Path(trabalho.destino)
            df = pl.read_parquet(destino)
            df.with_columns(pl.col("actual_murder") + 1).write_parquet(destino)
        return medicao

    resumo = rodar(_reduzir(projeto), medidor, avisar=lambda _: None)
    assert _status(resumo)["duckdb"] == ("divergente", False)
    assert _status(resumo)["polars_streaming"] == ("ok", True)
