"""Planeja as execucoes, mede, verifica equivalencia e grava o relatorio."""

import random
import shutil
from collections.abc import Callable
from itertools import product
from pathlib import Path

from bench import relatorio
from bench.config import Config
from bench.medicao.executor import Medicao, Trabalho, medir
from bench.relatorio import DIVERGENTE, FALHOU, NAO_VERIFICADO, OK, Combinacao, Resultado
from bench.validacao import (
    Divergencia,
    comparar,
    contar_linhas,
    ordem_por_chaves,
    preparar_saida,
)

Medidor = Callable[[Trabalho, int, float], Medicao]


def combinacoes(config: Config) -> list[Combinacao]:
    e = config.execucao
    eixos = product(e.cenarios, e.formatos_entrada, e.formatos_saida, e.motores)
    return [Combinacao(*eixo) for eixo in eixos]


def _destino(config: Config, c: Combinacao) -> Path:
    nome = f"{c.cenario}__{c.formato_entrada}__{c.motor}.{c.formato_saida}"
    return config.saida / "saidas" / nome


def _trabalho(config: Config, c: Combinacao) -> Trabalho:
    return Trabalho(
        config=str(config.arquivo),
        cenario=c.cenario,
        motor=c.motor,
        formato_entrada=c.formato_entrada,
        formato_saida=c.formato_saida,
        destino=str(_destino(config, c)),
    )


def executar_medicoes(
    config: Config, medidor: Medidor = medir, avisar: Callable[[str], None] = print
) -> list[Resultado]:
    """Aquecimentos descartados primeiro; depois as repeticoes em ordem embaralhada."""
    e = config.execucao
    lista = combinacoes(config)
    resultados = {c: Resultado(c) for c in lista}
    fila = [(c, False) for c in lista for _ in range(e.aquecimento)]
    medidas = [(c, True) for c in lista for _ in range(e.repeticoes)]
    random.Random(e.semente).shuffle(medidas)
    fila += medidas

    for numero, (c, contar) in enumerate(fila, start=1):
        m = medidor(_trabalho(config, c), e.threads, e.timeout_s)
        texto = f"{m.tempo_s:.3f}s {m.pico_mb:.0f}MiB" if m.sucesso else f"FALHOU ({m.erro[:200]})"
        etapa = "medicao" if contar else "aquecimento"
        avisar(f"[{numero}/{len(fila)}] {etapa} {c.rotulo}: {texto}")
        if contar:
            resultados[c].medicoes.append(m)
            try:
                relatorio.gravar_execucoes(config.saida, list(resultados.values()))
            except OSError as erro:  # aberto no Excel: a proxima gravacao leva tudo
                avisar(f"AVISO: execucoes.csv nao foi gravado; feche-o no Excel ({erro})")

    for r in resultados.values():
        falhas = [m for m in r.medicoes if not m.sucesso]
        if falhas:
            r.status, r.detalhe = FALHOU, falhas[0].erro
    return list(resultados.values())


def _ordem_de_referencia(config: Config, grupo: list[Resultado]) -> list[Resultado]:
    """A saida do motor de referencia vem primeiro e serve de base de comparacao."""
    return sorted(grupo, key=lambda r: r.combinacao.motor != config.execucao.referencia)


def verificar(config: Config, resultados: list[Resultado]) -> dict[str, Path]:
    """Compara todas as saidas de cada cenario (todos os motores, entradas e formatos).

    Devolve, por cenario, um Parquet com a saida usada como base de comparacao.
    """
    import polars as pl

    cenarios = config.projeto.cenarios()
    pasta = config.saida / "saidas"
    bases: dict[str, Path] = {}
    for nome in config.execucao.cenarios:
        cenario = cenarios[nome]
        base = None
        comparou = False
        grupo = [r for r in resultados if r.combinacao.cenario == nome]
        for r in _ordem_de_referencia(config, grupo):
            if r.status == FALHOU:
                continue
            arquivo = _destino(config, r.combinacao)
            temporario = pasta / (f"{nome}__base.parquet" if base is None else "candidata.parquet")
            try:
                canonico = preparar_saida(
                    arquivo, r.combinacao.formato_saida, cenario.esquema_saida, temporario
                )
                if base is None:
                    ordem_por_chaves(canonico, cenario.chaves)
                    base = bases[nome] = canonico
                else:
                    comparar(base, canonico, cenario.chaves)
                    comparou = True
                r.linhas = contar_linhas(canonico)
                r.tamanho_saida_mb = arquivo.stat().st_size / 2**20
            except Divergencia as erro:
                r.status, r.detalhe = DIVERGENTE, str(erro)
                comparou = comparou or base is not None
            # Qualquer outro erro fica nesta combinacao; o resumo e o relatorio saem assim mesmo.
            # O panic do Polars nao herda de Exception.
            except (Exception, pl.exceptions.PanicException) as erro:
                texto = " ".join(f"{type(erro).__name__}: {erro}".split())[:400]
                r.status, r.detalhe = NAO_VERIFICADO, f"erro na verificacao: {texto}"
        if not comparou:  # nada com que comparar
            for r in grupo:
                if r.status == OK:
                    r.status = NAO_VERIFICADO
                    r.detalhe = "nenhuma outra saida para comparar"
    return bases


def rodar(config: Config, medidor: Medidor = medir, avisar: Callable[[str], None] = print) -> list:
    """Executa o benchmark inteiro e devolve o resumo."""
    e = config.execucao
    config.projeto.conferir(e.formatos_entrada)
    relatorio.conferir_escrita(config.saida)
    pasta_saidas = config.saida / "saidas"
    shutil.rmtree(pasta_saidas, ignore_errors=True)
    pasta_saidas.mkdir(parents=True, exist_ok=True)  # no Windows o rmtree pode deixar restos
    avisos = config.projeto.avisos()
    for aviso in avisos:
        avisar(f"AVISO: {aviso}")

    resultados = executar_medicoes(config, medidor, avisar)
    avisar("Verificando equivalencia das saidas...")
    bases = verificar(config, resultados)
    resumo = relatorio.resumir(resultados, e.referencia)
    info = relatorio.ambiente(e.threads)
    relatorio.gravar(config.saida, resultados, resumo, info, avisos, e.referencia)
    try:
        for grafico in config.projeto.graficos(resumo, bases, config.saida / "graficos"):
            avisar(f"Grafico: {grafico}")
    finally:
        if not e.manter_saidas:
            shutil.rmtree(pasta_saidas, ignore_errors=True)
    avisar(f"Relatorio: {config.saida / 'relatorio.md'}")
    return resumo
