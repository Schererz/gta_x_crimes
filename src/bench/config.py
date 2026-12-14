"""Leitura e validacao do YAML de configuracao."""

import os
from dataclasses import dataclass
from pathlib import Path

import yaml

from bench.erros import ErroConfig
from bench.motores import MOTORES, OpcoesParquet
from bench.projeto import Projeto, carregar_projeto

FORMATOS = ("csv", "parquet")
_CHAVES_RAIZ = {"estende", "raiz", "projeto", "saida", "dados", "execucao", "parquet"}
_CHAVES_EXECUCAO = {
    "cenarios",
    "motores",
    "formatos_entrada",
    "formatos_saida",
    "referencia",
    "aquecimento",
    "repeticoes",
    "threads",
    "semente",
    "timeout_s",
    "manter_saidas",
}


@dataclass(frozen=True)
class Execucao:
    cenarios: tuple[str, ...]
    motores: tuple[str, ...]
    formatos_entrada: tuple[str, ...]
    formatos_saida: tuple[str, ...]
    referencia: str
    aquecimento: int
    repeticoes: int
    threads: int
    semente: int
    timeout_s: float
    manter_saidas: bool


@dataclass(frozen=True)
class Config:
    arquivo: Path
    saida: Path
    execucao: Execucao
    parquet: OpcoesParquet
    projeto: Projeto


def ler_yaml(caminho: Path) -> dict:
    try:
        conteudo = yaml.safe_load(caminho.read_text(encoding="utf-8-sig"))
    except OSError as erro:
        raise ErroConfig(f"Nao foi possivel ler {caminho}: {erro}") from erro
    except (yaml.YAMLError, UnicodeDecodeError) as erro:
        raise ErroConfig(f"YAML invalido em {caminho} (use UTF-8): {erro}") from erro
    if not isinstance(conteudo, dict):
        raise ErroConfig(f"{caminho} deve conter um mapeamento no nivel principal.")
    return conteudo


def _mesclar(base: dict, extra: dict) -> dict:
    """Sobrepoe `extra` a `base`; mapeamentos sao mesclados, o resto e substituido."""
    resultado = dict(base)
    for chave, valor in extra.items():
        if isinstance(valor, dict) and isinstance(resultado.get(chave), dict):
            resultado[chave] = _mesclar(resultado[chave], valor)
        else:
            resultado[chave] = valor
    return resultado


def _ler_com_heranca(caminho: Path, visitados: frozenset[Path] = frozenset()) -> dict:
    if caminho in visitados:
        raise ErroConfig(f"'estende' circular em {caminho}")
    dados = ler_yaml(caminho)
    if "estende" not in dados:
        return dados
    base = _ler_com_heranca(
        (caminho.parent / str(dados.pop("estende"))).resolve(), visitados | {caminho}
    )
    return _mesclar(base, dados)


def _conferir_chaves(mapa: object, permitidas: set[str], onde: str) -> dict:
    if not isinstance(mapa, dict):
        raise ErroConfig(f"'{onde}' deve ser um mapeamento.")
    desconhecidas = sorted(set(map(str, mapa)) - permitidas)
    if desconhecidas:
        raise ErroConfig(f"Chaves desconhecidas em '{onde}': {desconhecidas}")
    return mapa


def _inteiro(mapa: dict, chave: str, padrao: int, minimo: int) -> int:
    valor = mapa.get(chave, padrao)
    if isinstance(valor, bool) or not isinstance(valor, int) or valor < minimo:
        raise ErroConfig(f"execucao.{chave} deve ser um inteiro >= {minimo}, veio {valor!r}")
    return valor


def _lista(mapa: dict, chave: str, validos: tuple[str, ...]) -> tuple[str, ...]:
    valor = mapa.get(chave)
    if not isinstance(valor, list) or not valor:
        raise ErroConfig(f"execucao.{chave} deve ser uma lista nao vazia.")
    invalidos = [v for v in valor if v not in validos]
    if invalidos or len(set(valor)) != len(valor):
        raise ErroConfig(f"execucao.{chave} invalido {valor}; opcoes sem repetir: {list(validos)}")
    return tuple(valor)


def _ler_execucao(dados: object, cenarios: tuple[str, ...]) -> Execucao:
    mapa = _conferir_chaves(dados, _CHAVES_EXECUCAO, "execucao")
    motores = _lista(mapa, "motores", tuple(MOTORES))
    referencia = mapa.get("referencia", motores[0])
    if referencia not in motores:
        raise ErroConfig(f"execucao.referencia '{referencia}' nao esta em execucao.motores.")
    threads = mapa.get("threads", "auto")
    if threads == "auto":
        mapa = {**mapa, "threads": os.cpu_count() or 1}
    timeout = mapa.get("timeout_s", 900)
    if not isinstance(timeout, int | float) or timeout <= 0:
        raise ErroConfig("execucao.timeout_s deve ser um numero positivo.")
    manter_saidas = mapa.get("manter_saidas", False)
    if not isinstance(manter_saidas, bool):
        raise ErroConfig(f"execucao.manter_saidas deve ser true ou false, veio {manter_saidas!r}")
    return Execucao(
        cenarios=_lista(mapa, "cenarios", cenarios),
        motores=motores,
        formatos_entrada=_lista(mapa, "formatos_entrada", FORMATOS),
        formatos_saida=_lista(mapa, "formatos_saida", FORMATOS),
        referencia=referencia,
        aquecimento=_inteiro(mapa, "aquecimento", 1, 0),
        repeticoes=_inteiro(mapa, "repeticoes", 5, 1),
        threads=_inteiro(mapa, "threads", 1, 1),
        semente=_inteiro(mapa, "semente", 42, 0),
        timeout_s=float(timeout),
        manter_saidas=manter_saidas,
    )


def _ler_parquet(dados: object) -> OpcoesParquet:
    mapa = _conferir_chaves(dados, {"compressao", "nivel", "linhas_por_grupo"}, "parquet")
    opcoes = OpcoesParquet(**mapa)
    if opcoes.compressao not in ("zstd", "snappy"):
        raise ErroConfig("parquet.compressao deve ser zstd ou snappy.")
    if not isinstance(opcoes.nivel, int) or not isinstance(opcoes.linhas_por_grupo, int):
        raise ErroConfig("parquet.nivel e parquet.linhas_por_grupo devem ser inteiros.")
    return opcoes


def carregar_config(arquivo: Path) -> Config:
    arquivo = Path(arquivo).resolve()
    dados = _conferir_chaves(_ler_com_heranca(arquivo), _CHAVES_RAIZ, str(arquivo.name))
    faltando = sorted({"projeto", "saida", "dados", "execucao"} - set(dados))
    if faltando:
        raise ErroConfig(f"Chaves obrigatorias ausentes em {arquivo.name}: {faltando}")
    raiz = (arquivo.parent / str(dados.get("raiz", "."))).resolve()
    projeto = carregar_projeto(str(dados["projeto"]), dados["dados"], raiz)
    return Config(
        arquivo=arquivo,
        saida=(raiz / str(dados["saida"])).resolve(),
        execucao=_ler_execucao(dados["execucao"], tuple(projeto.cenarios())),
        parquet=_ler_parquet(dados.get("parquet", {})),
        projeto=projeto,
    )
