"""Projeto GTA x crimes: monta fontes, cenarios, avisos e graficos a partir do YAML."""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from bench.cenarios import Cenario, Conversao
from bench.config import ler_yaml
from bench.erros import ErroConfig
from bench.fontes import Fonte, FonteCSV, FonteParquet
from bench.projeto import Projeto
from bench.tipos import Esquema, Tipo
from projetos.gta_crimes import trends
from projetos.gta_crimes.agregacao import COLUNAS_CRIME, Agregacao
from projetos.gta_crimes.cruzamento import ColunasTrends, Cruzamento

AVISO_ESTADOS = (
    "Interesse por estado: um unico valor por estado, assumido como o periodo 2012-2014 inteiro. "
    "Nao permite comparar antes e depois do lancamento dentro de um estado."
)


@dataclass(frozen=True)
class ArquivoTrends:
    arquivo: Path
    colunas: ColunasTrends

    @property
    def fonte(self) -> FonteCSV:
        esquema = {self.colunas.chave: Tipo.TEXTO, self.colunas.valor: Tipo.TEXTO}
        return FonteCSV((self.arquivo,), esquema)


def _exigir(mapa: object, chave: str, onde: str):
    if not isinstance(mapa, dict) or chave not in mapa:
        raise ErroConfig(f"Falta '{chave}' em {onde}.")
    return mapa[chave]


def _ler_trends(dados: dict, nome: str, chave: str, raiz: Path) -> ArquivoTrends:
    onde = f"dados.trends.{nome}"
    mapa = _exigir(_exigir(dados, "trends", "dados"), nome, "dados.trends")
    colunas = ColunasTrends(
        str(_exigir(mapa, chave, onde)), str(_exigir(mapa, "coluna_valor", onde))
    )
    return ArquivoTrends(raiz / str(_exigir(mapa, "arquivo", onde)), colunas)


def _ler_siglas(valor: object, chave: str) -> tuple[str, ...]:
    if not isinstance(valor, list) or not all(isinstance(s, str) for s in valor):
        raise ErroConfig(f"dados.{chave} deve ser uma lista de siglas entre aspas.")
    return tuple(valor)


def _ler_anos(dados: dict) -> tuple[int, ...]:
    anos = _exigir(dados, "anos", "dados")
    if not isinstance(anos, list) or not anos or not all(isinstance(a, int) for a in anos):
        raise ErroConfig("dados.anos deve ser uma lista de anos inteiros.")
    if len(set(anos)) != len(anos):
        raise ErroConfig("dados.anos tem anos repetidos.")
    return tuple(sorted(anos))


def _ler_esquema(arquivo: Path) -> Esquema:
    try:
        esquema = {str(c): Tipo(t) for c, t in ler_yaml(arquivo).items()}
    except ValueError as erro:
        raise ErroConfig(f"Tipo desconhecido em {arquivo.name}: {erro}") from erro
    identificacao = ("ori", "date", "year", "month", "state", "state_abb", "month_missing")
    necessarias = {*identificacao, *COLUNAS_CRIME}
    faltando = sorted(necessarias - set(esquema))
    if faltando:
        raise ErroConfig(f"Colunas ausentes em {arquivo.name}: {faltando}")
    return esquema


class ProjetoGtaCrimes(Projeto):
    def __init__(self, dados: dict, raiz: Path) -> None:
        self.anos = _ler_anos(dados)
        excluidos = _exigir(dados, "estados_excluidos", "dados")
        self.estados_excluidos = _ler_siglas(excluidos, "estados_excluidos")
        fora = dados.get("estados_fora_do_grafico", ["FL"])
        self.estados_fora_do_grafico = tuple(
            s.strip().upper() for s in _ler_siglas(fora, "estados_fora_do_grafico")
        )

        crimes = _exigir(dados, "crimes", "dados")
        self.esquema_crimes = _ler_esquema(raiz / _exigir(crimes, "esquema", "dados.crimes"))
        self.arquivos_crimes = {
            formato: tuple(
                raiz / str(_exigir(crimes, formato, "dados.crimes")).format(ano=ano)
                for ano in self.anos
            )
            for formato in ("csv", "parquet")
        }

        self.mensal = _ler_trends(dados, "mensal", "coluna_data", raiz)
        self.estados = _ler_trends(dados, "estados", "coluna_regiao", raiz)

    def fontes(self, formato_entrada: str) -> Mapping[str, Fonte]:
        classe = FonteCSV if formato_entrada == "csv" else FonteParquet
        return {
            "crimes": classe(self.arquivos_crimes[formato_entrada], self.esquema_crimes),
            "trends_mensal": self.mensal.fonte,
            "trends_estados": self.estados.fonte,
        }

    def cenarios(self) -> dict[str, Cenario]:
        agregacao = Agregacao(self.anos, self.estados_excluidos)
        cruzamento = Cruzamento(agregacao, self.mensal.colunas, self.estados.colunas)
        conversao = Conversao("crimes", self.esquema_crimes, chaves=("ori", "date"))
        return {c.nome: c for c in (agregacao, conversao, cruzamento)}

    def conferir(self, formatos_entrada: tuple[str, ...]) -> None:
        for formato in formatos_entrada:
            for fonte in self.fontes(formato).values():
                fonte.conferir()
        trends.conferir_mensal(self.mensal.arquivo, self.mensal.colunas, self.anos)
        trends.conferir_estados(self.estados.arquivo, self.estados.colunas)

    def avisos(self) -> list[str]:
        return [AVISO_ESTADOS]

    def graficos(self, resumo: list[dict], saidas: Mapping[str, Path], destino: Path) -> list[Path]:
        from projetos.gta_crimes import graficos

        gerados = graficos.desempenho(resumo, destino)
        if "cruzamento" in saidas:
            gerados.append(
                graficos.crimes_e_interesse(
                    saidas["cruzamento"], destino, self.estados_fora_do_grafico
                )
            )
        return gerados


def criar_projeto(dados: dict, raiz: Path) -> ProjetoGtaCrimes:
    if not isinstance(dados, dict):
        raise ErroConfig("'dados' deve ser um mapeamento.")
    return ProjetoGtaCrimes(dados, raiz)
