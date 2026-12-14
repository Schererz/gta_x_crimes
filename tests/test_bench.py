"""Testes com dados inventados: os tres motores precisam dar o mesmo resultado."""

from pathlib import Path

import polars as pl
import pytest

from bench import __main__ as principal
from bench.cenarios import CRIMES
from bench.medicao import medir

MOTORES = ["polars_memoria", "polars_streaming", "duckdb", "duckdb_sem_ordem"]


@pytest.fixture
def projeto(tmp_path: Path) -> tuple[dict, Path]:
    raiz = tmp_path
    linhas = {
        "ori": ["a", "b", "c", "d"],
        "date": ["2012-01-01"] * 4,
        "year": [2012.0] * 4,
        "state_abb": ["CA", "CA", "TX", "DC"],
        "state": ["California", "California", "Texas", "District of Columbia"],
    }
    for coluna in CRIMES:
        linhas[coluna] = [1.0, 2.0, None, 4.0]
    crimes = pl.DataFrame(linhas)
    crimes.write_csv(raiz / "crimes_2012.csv")
    crimes.write_parquet(raiz / "crimes_2012.parquet")
    (raiz / "mensal.csv").write_text('"Time","GTA V"\n"2012-01-01","<1"\n', encoding="utf-8")
    (raiz / "estados.csv").write_text('"Region","GTA V"\n"California",67\n', encoding="utf-8")
    config = {
        "anos": [2012],
        "estados_excluidos": ["DC"],
        "dados": {
            "crimes": "crimes_{ano}.{formato}",
            "trends_mensal": "mensal.csv",
            "trends_estados": "estados.csv",
        },
        "cenarios": ["agregacao", "conversao", "cruzamento"],
        "motores": MOTORES,
        "entradas": ["csv", "parquet"],
        "saidas": ["csv", "parquet"],
        "threads": 2,
        "pasta_saida": "outputs",
    }
    (raiz / "outputs" / "temporario").mkdir(parents=True)
    return config, raiz


def test_motores_dao_o_mesmo_resultado(projeto):
    config, raiz = projeto
    trabalhos = principal.montar_trabalhos(config, raiz)
    for trabalho in trabalhos:
        resultado = medir(trabalho)
        assert "erro" not in resultado, resultado
        assert resultado["tempo_s"] > 0 and resultado["pico_mb"] > 0

    status = principal.conferir(trabalhos, "polars_memoria")

    assert {linha["conferencia"] for linha in status} == {"ok", "referencia"}


def test_soma_e_cruzamento(projeto):
    config, raiz = projeto
    trabalho = principal.montar_trabalhos(
        {**config, "cenarios": ["cruzamento"], "entradas": ["csv"], "saidas": ["parquet"]}, raiz
    )[0]
    medir(trabalho)

    saida = pl.read_parquet(trabalho["destino"]).sort("state_abb")

    assert saida["state_abb"].to_list() == ["CA", "TX"]
    assert saida["actual_index_total"].to_list() == [3, 0]
    assert saida["interesse_mes"].to_list() == [0.5, 0.5]
    assert saida["interesse_estado"].to_list() == [67.0, None]
