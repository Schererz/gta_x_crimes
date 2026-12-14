import pytest

from bench.cli import main
from bench.config import carregar_config
from bench.erros import ErroConfig


@pytest.mark.parametrize(
    ("chave", "valor", "mensagem"),
    [
        ("motores", ["spark"], "motores"),
        ("cenarios", ["outro"], "cenarios"),
        ("formatos_entrada", [], "formatos_entrada"),
        ("referencia", "pandas", "referencia"),
        ("repeticoes", 0, "repeticoes"),
        ("threads", "duas", "threads"),
        ("timeout_s", -1, "timeout_s"),
        ("repeticao", 5, "desconhecidas"),
    ],
)
def test_execucao_invalida(projeto, chave, valor, mensagem):
    projeto.dados["execucao"][chave] = valor
    with pytest.raises(ErroConfig, match=mensagem):
        carregar_config(projeto.gravar())


@pytest.mark.parametrize("chave", ["dados", "execucao", "projeto", "saida"])
def test_chave_obrigatoria(projeto, chave):
    del projeto.dados[chave]
    with pytest.raises(ErroConfig, match=chave):
        carregar_config(projeto.gravar())


def test_yaml_quebrado_e_heranca_circular(tmp_path):
    arquivo = tmp_path / "c.yaml"
    arquivo.write_text("a: [1,\n", encoding="utf-8")
    with pytest.raises(ErroConfig, match="YAML invalido"):
        carregar_config(arquivo)
    arquivo.write_text("estende: c.yaml\n", encoding="utf-8")
    with pytest.raises(ErroConfig, match="circular"):
        carregar_config(arquivo)


def test_heranca_mescla_mapeamentos(projeto):
    base = projeto.gravar()
    filho = base.with_name("rapido.yaml")
    filho.write_text("estende: config.yaml\nexecucao:\n  repeticoes: 3\n", encoding="utf-8")
    config = carregar_config(filho)
    assert config.execucao.repeticoes == 3
    assert config.execucao.threads == 1


def test_arquivo_de_entrada_ausente(projeto):
    (projeto.raiz / "data/crimes_2013.csv").unlink()
    config = carregar_config(projeto.gravar())
    with pytest.raises(ErroConfig, match="nao encontrado"):
        config.projeto.conferir(("csv",))


def test_cabecalho_csv_diferente_do_esquema(projeto):
    arquivo = projeto.raiz / "data/crimes_2012.csv"
    texto = arquivo.read_text(encoding="utf-8")
    arquivo.write_text(texto.replace("agency_name", "nome", 1), encoding="utf-8")
    config = carregar_config(projeto.gravar())
    with pytest.raises(ErroConfig, match="diferem do esquema"):
        config.projeto.conferir(("csv",))


def test_cli_devolve_codigo_2(projeto, capsys):
    projeto.dados["execucao"]["motores"] = ["spark"]
    assert main(["--config", str(projeto.gravar())]) == 2
    assert "Erro de configuracao" in capsys.readouterr().out
