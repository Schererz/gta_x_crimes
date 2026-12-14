"""Regressoes: cada teste reproduz um defeito corrigido."""

import csv
import os
import shutil
from datetime import date

import matplotlib.pyplot as plt
import polars as pl
import pytest

from bench import orquestrador
from bench.config import carregar_config
from bench.erros import ErroConfig
from bench.medicao.executor import Medicao, medir
from bench.orquestrador import rodar
from projetos.gta_crimes import graficos

MOTORES = ["polars_memoria", "polars_streaming", "duckdb"]


def _calar(_):
    pass


def _reduzir(projeto, **execucao):
    projeto.dados["execucao"].update(
        cenarios=["agregacao"], formatos_entrada=["parquet"], formatos_saida=["parquet"]
    )
    projeto.dados["execucao"].update(execucao)
    return carregar_config(projeto.gravar())


def _agregado(config, motor, formato="parquet"):
    return pl.read_parquet(config.saida / f"saidas/agregacao__{formato}__{motor}.parquet")


def _rapido(trabalho, threads, timeout_s):
    """Medidor sem processo filho: nao grava saida."""
    return Medicao(sucesso=True, tempo_s=1.0, pico_mb=10.0, base_mb=5.0, threads=1)


# 1. Grafico nacional sem a Florida


def _cruzado(tmp_path):
    arquivo = tmp_path / "cruzado.parquet"
    pl.DataFrame(
        {
            "date": ["2012-01-01", "2012-01-01", "2012-12-01", "2012-12-01"],
            "state_abb": ["AL", "FL", "AL", "FL"],
            "actual_index_total": [1000, 5000, 2000, 9000],
            "gta_interesse_mes": [1.0, 1.0, 2.0, 2.0],
        }
    ).write_parquet(arquivo)
    return arquivo


def _desenhar(projeto, monkeypatch, tmp_path):
    figuras = []
    monkeypatch.setattr(plt, "close", figuras.append)
    config = carregar_config(projeto.gravar())
    saidas = {"cruzamento": _cruzado(tmp_path)}
    monkeypatch.setattr(graficos, "desempenho", lambda resumo, destino: [])
    config.projeto.graficos([], saidas, tmp_path / "g")
    crimes = figuras[0].axes[0]
    valores = list(crimes.lines[0].get_ydata())
    titulo = crimes.get_title(loc="left")
    nota = figuras[0].get_supxlabel()
    monkeypatch.undo()
    plt.close(figuras[0])
    return valores, titulo, nota


def test_grafico_exclui_florida_de_todos_os_meses_por_padrao(projeto, monkeypatch, tmp_path):
    valores, titulo, nota = _desenhar(projeto, monkeypatch, tmp_path)
    assert valores == [1.0, 2.0]
    assert "sem FL" in titulo
    assert "FL" in nota and "dezembro" in nota


def test_grafico_com_todos_os_estados_por_opcao(projeto, monkeypatch, tmp_path):
    projeto.dados["dados"]["estados_fora_do_grafico"] = []
    valores, titulo, _ = _desenhar(projeto, monkeypatch, tmp_path)
    assert valores == [6.0, 11.0]
    assert "sem " not in titulo


def test_opcao_do_grafico_nao_muda_a_agregacao(projeto):
    projeto.dados["dados"]["estados_fora_do_grafico"] = ["AL"]
    config = _reduzir(projeto)
    rodar(config, avisar=_calar)
    assert "AL" in _agregado(config, "duckdb")["state_abb"]


def test_opcao_do_grafico_invalida(projeto):
    projeto.dados["dados"]["estados_fora_do_grafico"] = "FL"
    with pytest.raises(ErroConfig, match="estados_fora_do_grafico"):
        carregar_config(projeto.gravar())


# 2. Orquestrador


def _linhas_csv(arquivo):
    with arquivo.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def test_medicoes_ficam_no_csv_se_a_rodada_for_interrompida(projeto):
    chamadas = []

    def medidor(*args):
        if len(chamadas) == 2:
            raise KeyboardInterrupt
        chamadas.append(1)
        return _rapido(*args)

    config = _reduzir(projeto)
    with pytest.raises(KeyboardInterrupt):
        rodar(config, medidor, avisar=_calar)
    assert len(_linhas_csv(config.saida / "execucoes.csv")) == 2


@pytest.mark.parametrize("nome", ["execucoes.csv", "resumo.csv", "relatorio.md"])
def test_arquivo_bloqueado_e_avisado_antes_de_medir(projeto, nome):
    config = _reduzir(projeto)
    (config.saida / nome).mkdir(parents=True)  # nao pode ser aberto para escrita

    def medidor(*args):
        pytest.fail("mediu antes de testar a escrita")

    with pytest.raises(ErroConfig, match=f"{nome}.*Excel"):
        rodar(config, medidor, avisar=_calar)


def test_csv_bloqueado_no_meio_da_rodada_nao_a_derruba(projeto, monkeypatch):
    original, falhas, mensagens = os.replace, [], []

    def replace(origem, destino):
        if not falhas:
            falhas.append(1)
            raise PermissionError("aberto")
        original(origem, destino)

    monkeypatch.setattr(os, "replace", replace)
    config = _reduzir(projeto)
    rodar(config, _rapido, avisar=mensagens.append)
    assert any("Excel" in m for m in mensagens)
    assert len(_linhas_csv(config.saida / "execucoes.csv")) == 3


def test_erro_inesperado_na_verificacao_ainda_gera_relatorio(projeto, monkeypatch):
    original = orquestrador.contar_linhas

    def contar(arquivo):
        if arquivo.name == "candidata.parquet" or "duckdb" in arquivo.name:
            raise RuntimeError("estouro\nna leitura")
        return original(arquivo)

    monkeypatch.setattr(orquestrador, "contar_linhas", contar)
    config = _reduzir(projeto)
    resumo = rodar(config, avisar=_calar)
    duck = next(x for x in resumo if x["motor"] == "duckdb")
    assert duck["status"] == "nao_verificado"
    assert "RuntimeError: estouro na leitura" in duck["detalhe"]
    assert (config.saida / "resumo.csv").is_file()
    assert (config.saida / "relatorio.md").is_file()


def test_pasta_de_saidas_que_sobrou_nao_derruba(projeto, monkeypatch):
    config = _reduzir(projeto)
    (config.saida / "saidas").mkdir(parents=True)
    monkeypatch.setattr(shutil, "rmtree", lambda *a, **k: None)  # Windows com arquivo preso
    rodar(config, _rapido, avisar=_calar)


def test_saida_antiga_presa_vira_falha(projeto):
    config = _reduzir(projeto)
    trabalho = orquestrador._trabalho(config, orquestrador.combinacoes(config)[0])
    os.makedirs(trabalho.destino)  # unlink falha, como num arquivo aberto no Windows
    medicao = medir(trabalho, threads=1, timeout_s=60)
    assert not medicao.sucesso and "saida antiga" in medicao.erro


# 3, 4, 5. Motores


@pytest.mark.parametrize("motor", MOTORES)
def test_sem_estados_excluidos(projeto, motor):
    projeto.dados["dados"]["estados_excluidos"] = []
    config = _reduzir(projeto, motores=[motor], referencia=motor)
    rodar(config, avisar=_calar)
    assert sorted(_agregado(config, motor)["state_abb"].unique()) == ["AL", "DC", "OH"]


def test_parquet_snappy_em_todos_os_motores(projeto):
    projeto.dados["parquet"] = {"compressao": "snappy"}
    resumo = rodar(_reduzir(projeto), avisar=_calar)
    assert {(x["status"], x["detalhe"]) for x in resumo} == {("ok", "")}


@pytest.mark.parametrize("entrada", ["csv", "parquet"])
def test_contagem_de_agencias_sem_mes_faltante(projeto, entrada):
    config = _reduzir(projeto, formatos_entrada=[entrada])
    rodar(config, avisar=_calar)
    for motor in MOTORES:
        df = _agregado(config, motor, entrada)
        assert set(df["qtd_linhas"]) == {2}
        assert set(df["qtd_agencias_month_missing_0"]) == {1}


# 6. Relatorio


def test_relatorio_tem_memoria_base_e_ressalvas(projeto):
    config = _reduzir(projeto)
    rodar(config, _rapido, avisar=_calar)
    texto = (config.saida / "relatorio.md").read_text(encoding="utf-8")
    assert "base (MiB)" in texto
    assert "| 5 | 10 [10-10] |" in texto
    assert "layout" in texto
    assert "ultima repeticao" in texto


# 7. Referencia


def test_referencia_continua_ok_se_as_outras_divergem(projeto):
    def medidor(trabalho, threads, timeout_s):
        medicao = medir(trabalho, threads, timeout_s)
        if trabalho.motor != "polars_memoria":
            df = pl.read_parquet(trabalho.destino)
            df.with_columns(pl.col("actual_murder") + 1).write_parquet(trabalho.destino)
        return medicao

    resumo = rodar(_reduzir(projeto), medidor, avisar=_calar)
    status = {x["motor"]: x["status"] for x in resumo}
    assert status == {
        "polars_memoria": "ok",
        "polars_streaming": "divergente",
        "duckdb": "divergente",
    }


# 8. manter_saidas


@pytest.mark.parametrize("valor", ["false", 0, None])
def test_manter_saidas_exige_booleano(projeto, valor):
    projeto.dados["execucao"]["manter_saidas"] = valor
    with pytest.raises(ErroConfig, match="manter_saidas"):
        carregar_config(projeto.gravar())


def test_datas_do_grafico_continuam_completas(tmp_path):
    mensal = graficos.serie_mensal(_cruzado(tmp_path), ("FL", "AL"))
    assert mensal["date"].to_list() == [date(2012, 1, 1), date(2012, 12, 1)]
