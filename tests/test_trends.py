import pytest

from bench.erros import ErroConfig
from projetos.gta_crimes import trends
from projetos.gta_crimes.cruzamento import ColunasTrends

MENSAL = ColunasTrends("Time", "GTA V")
ESTADOS = ColunasTrends("Region", "GTA V")


def _serie(tmp_path, datas, valor="1"):
    arquivo = tmp_path / "serie.csv"
    linhas = ['"Time","GTA V"', *(f'"{d}",{valor}' for d in datas)]
    arquivo.write_text("\n".join(linhas), encoding="utf-8")
    return arquivo


def _meses(ano):
    return [f"{ano}-{m:02d}-01" for m in range(1, 13)]


def test_serie_completa_passa(tmp_path):
    trends.conferir_mensal(_serie(tmp_path, _meses(2012) + _meses(2013)), MENSAL, (2012, 2013))


def test_ano_pedido_ausente(tmp_path):
    with pytest.raises(ErroConfig, match="meses ausentes"):
        trends.conferir_mensal(_serie(tmp_path, _meses(2012)), MENSAL, (2012, 2014))


def test_serie_semanal_e_recusada(tmp_path):
    arquivo = _serie(tmp_path, [*_meses(2012), "2012-01-08"])
    with pytest.raises(ErroConfig, match="repetidos"):
        trends.conferir_mensal(arquivo, MENSAL, (2012,))


@pytest.mark.parametrize("valor", ["abc", "101", "-1"])
def test_indice_invalido(tmp_path, valor):
    with pytest.raises(ErroConfig, match="indice invalido"):
        trends.conferir_mensal(_serie(tmp_path, _meses(2012), valor), MENSAL, (2012,))


def test_estado_repetido(tmp_path):
    arquivo = tmp_path / "estados.csv"
    arquivo.write_text('"Region","GTA V"\n"Ohio",1\n"ohio",2\n', encoding="utf-8")
    with pytest.raises(ErroConfig, match="repetidas"):
        trends.conferir_estados(arquivo, ESTADOS)
