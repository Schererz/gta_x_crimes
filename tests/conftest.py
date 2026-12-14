"""Projeto sintetico minusculo, com as armadilhas que importam."""

from pathlib import Path

import polars as pl
import pytest
import yaml

from projetos.gta_crimes.agregacao import COLUNAS_CRIME

ANOS = [2012, 2013]
MESES = ["january", "february", "march"]
ESTADOS = [("alabama", "AL"), ("ohio", "OH"), ("district of columbia", "DC"), ("guam", None)]
ESQUEMA = {
    "ori": "texto",
    "agency_name": "texto",
    "state": "texto",
    "state_abb": "texto",
    "year": "decimal",
    "month": "texto",
    "date": "texto",
    "month_missing": "decimal",
    **{c: "decimal" for c in COLUNAS_CRIME},
}
NOMES_MESES = [
    *MESES,
    "april",
    "may",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
]


def _linhas_crimes(ano: int) -> list[dict]:
    linhas = []
    for numero_mes, mes in enumerate(MESES, start=1):
        for i, (estado, sigla) in enumerate(ESTADOS):
            for agencia in range(2):
                linhas.append(
                    {
                        "ori": f"{i}{agencia}",
                        "agency_name": 'policia, "central"' if agencia else "xerife",
                        "state": estado,
                        "state_abb": sigla,
                        "year": float(ano),
                        "month": mes,
                        "date": f"{ano}-{numero_mes:02d}-01",
                        "month_missing": float(agencia),
                        **{c: float(numero_mes + agencia) for c in COLUNAS_CRIME},
                    }
                )
    linhas[0][COLUNAS_CRIME[0]] = None  # ausente entra como zero na soma
    return linhas


def _escrever(caminho: Path, texto: str, codificacao: str = "utf-8") -> None:
    caminho.parent.mkdir(parents=True, exist_ok=True)
    caminho.write_bytes(texto.encode(codificacao))


class ProjetoFalso:
    """Pasta temporaria com dados e YAML; os testes alteram `dados` e regravam."""

    def __init__(self, raiz: Path) -> None:
        self.raiz = raiz
        (raiz / "data").mkdir()
        for ano in ANOS:
            df = pl.DataFrame(
                _linhas_crimes(ano),
                schema={c: pl.String if t == "texto" else pl.Float64 for c, t in ESQUEMA.items()},
            )
            df.write_parquet(raiz / f"data/crimes_{ano}.parquet")
            df.write_csv(raiz / f"data/crimes_{ano}.csv", null_value="NA")
        _escrever(raiz / "esquema.yaml", yaml.safe_dump(ESQUEMA, sort_keys=False))
        linhas = ['"Time","GTA V"']
        for ano in ANOS:
            for mes in range(1, 13):
                valor = {(2012, 1): "<1", (2012, 2): "", (2012, 3): "7"}.get((ano, mes), "50")
                linhas.append(f'"{ano}-{mes:02d}-01",{valor}')
        # BOM e CRLF: como o arquivo pode ficar depois de editado no Windows
        _escrever(raiz / "data/mensal.csv", "\r\n".join(linhas) + "\r\n", "utf-8-sig")
        _escrever(raiz / "data/estados.csv", '"Region","GTA V"\n"Alabama",69\n"Ohio","<1"\n')
        self.dados = {
            "raiz": ".",
            "projeto": "projetos.gta_crimes.projeto",
            "saida": "outputs",
            "dados": {
                "anos": ANOS,
                "estados_excluidos": ["CZ", "DC", "GU", "NA", "PR"],
                "crimes": {
                    "csv": "data/crimes_{ano}.csv",
                    "parquet": "data/crimes_{ano}.parquet",
                    "esquema": "esquema.yaml",
                },
                "trends": {
                    "mensal": {
                        "arquivo": "data/mensal.csv",
                        "coluna_data": "Time",
                        "coluna_valor": "GTA V",
                    },
                    "estados": {
                        "arquivo": "data/estados.csv",
                        "coluna_regiao": "Region",
                        "coluna_valor": "GTA V",
                    },
                },
            },
            "execucao": {
                "cenarios": ["agregacao", "conversao", "cruzamento"],
                "motores": ["polars_memoria", "polars_streaming", "duckdb"],
                "formatos_entrada": ["csv", "parquet"],
                "formatos_saida": ["csv", "parquet"],
                "referencia": "polars_memoria",
                "aquecimento": 0,
                "repeticoes": 1,
                "threads": 1,
                "manter_saidas": True,
            },
        }

    def gravar(self) -> Path:
        arquivo = self.raiz / "config.yaml"
        _escrever(arquivo, yaml.safe_dump(self.dados, sort_keys=False))
        return arquivo


@pytest.fixture
def projeto(tmp_path: Path) -> ProjetoFalso:
    return ProjetoFalso(tmp_path)


@pytest.fixture(scope="module")
def projeto_compartilhado(tmp_path_factory: pytest.TempPathFactory) -> ProjetoFalso:
    return ProjetoFalso(tmp_path_factory.mktemp("projeto"))
