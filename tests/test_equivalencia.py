"""Ponta a ponta, com processos reais: 3 motores x 3 cenarios x CSV/Parquet."""

import polars as pl
import pytest

from bench.config import carregar_config
from bench.orquestrador import rodar


@pytest.fixture(scope="module")
def execucao(projeto_compartilhado):
    config = carregar_config(projeto_compartilhado.gravar())
    resumo = rodar(config, avisar=lambda _: None)
    return config, resumo


def test_todas_as_combinacoes_sao_equivalentes(execucao):
    _, resumo = execucao
    assert len(resumo) == 3 * 2 * 2 * 3
    assert {(x["status"], x["detalhe"]) for x in resumo} == {("ok", "")}
    assert all(x["razao_tempo"] > 0 and x["razao_pico"] > 0 for x in resumo)


def test_csv_e_parquet_de_crimes_dao_a_mesma_saida(execucao):
    config, _ = execucao
    for cenario, chaves in (("agregacao", ["date", "state_abb"]), ("conversao", ["ori", "date"])):
        lidas = [
            pl.read_parquet(config.saida / f"saidas/{cenario}__{f}__duckdb.parquet").sort(chaves)
            for f in ("csv", "parquet")
        ]
        assert lidas[0].equals(lidas[1])


@pytest.mark.parametrize("motor", ["polars_memoria", "polars_streaming", "duckdb"])
def test_valores_da_agregacao_e_do_cruzamento(execucao, motor):
    config, _ = execucao
    df = pl.read_parquet(config.saida / f"saidas/cruzamento__csv__{motor}.parquet")
    assert sorted(df["state_abb"].unique()) == ["AL", "OH"]  # DC e sem sigla ficam de fora
    assert df.height == 2 * 3 * 2  # anos x meses x estados
    primeira = df.filter((pl.col("date") == "2012-01-01") & (pl.col("state_abb") == "AL"))
    assert primeira["qtd_linhas"].item() == 2
    assert primeira["actual_index_total"].item() == 2  # nulo + 2
    assert primeira["actual_murder"].item() == 3  # 1 + 2
    assert primeira["gta_interesse_mes"].item() == 0.5  # "<1"
    fevereiro = df.filter(pl.col("date") == "2012-02-01")["gta_interesse_mes"]
    assert fevereiro.null_count() == fevereiro.len()  # ausente fica nulo, nao zero
    por_estado = dict(df.select("state_abb", "gta_interesse_estado").unique().iter_rows())
    assert por_estado == {"AL": 69.0, "OH": 0.5}


def test_arquivos_de_resultado(execucao):
    config, _ = execucao
    for nome in ("relatorio.md", "resumo.csv", "execucoes.csv", "ambiente.json"):
        assert (config.saida / nome).stat().st_size > 0
    assert "AVISO" in (config.saida / "relatorio.md").read_text(encoding="utf-8")
    assert len(list((config.saida / "graficos").glob("*.png"))) == 5
