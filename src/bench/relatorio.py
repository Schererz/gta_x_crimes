"""Resumo estatistico, razoes e arquivos de resultado."""

import csv
import json
import os
import platform
import statistics
from dataclasses import asdict, dataclass, field
from pathlib import Path

from bench.erros import ErroConfig
from bench.medicao.executor import Medicao

OK, FALHOU, DIVERGENTE, NAO_VERIFICADO = "ok", "falhou", "divergente", "nao_verificado"


@dataclass(frozen=True, order=True)
class Combinacao:
    cenario: str
    formato_entrada: str
    formato_saida: str
    motor: str

    @property
    def rotulo(self) -> str:
        return f"{self.cenario} {self.formato_entrada}->{self.formato_saida} {self.motor}"


@dataclass
class Resultado:
    combinacao: Combinacao
    medicoes: list[Medicao] = field(default_factory=list)
    status: str = OK
    detalhe: str = ""
    linhas: int | None = None
    tamanho_saida_mb: float | None = None


def _estatisticas(prefixo: str, valores: list[float]) -> dict:
    if not valores:
        return {f"{prefixo}_{n}": None for n in ("mediana", "min", "max")}
    return {
        f"{prefixo}_mediana": statistics.median(valores),
        f"{prefixo}_min": min(valores),
        f"{prefixo}_max": max(valores),
    }


def resumir(resultados: list[Resultado], referencia: str) -> list[dict]:
    """Uma linha por combinacao. A razao so existe quando os dois lados estao `ok`."""
    linhas = []
    for r in resultados:
        boas = [m for m in r.medicoes if m.sucesso]
        linhas.append(
            {
                **asdict(r.combinacao),
                "status": r.status,
                "repeticoes_ok": len(boas),
                "repeticoes": len(r.medicoes),
                **_estatisticas("tempo_s", [m.tempo_s for m in boas]),
                **_estatisticas("pico_mb", [m.pico_mb for m in boas]),
                "base_mb_mediana": _estatisticas("b", [m.base_mb for m in boas])["b_mediana"],
                "razao_tempo": None,
                "razao_pico": None,
                "linhas_saida": r.linhas,
                "tamanho_saida_mb": r.tamanho_saida_mb,
                "threads": boas[0].threads if boas else None,
                "detalhe": r.detalhe,
            }
        )
    bases = {
        (x["cenario"], x["formato_entrada"], x["formato_saida"]): x
        for x in linhas
        if x["motor"] == referencia and x["status"] == OK
    }
    for x in linhas:
        base = bases.get((x["cenario"], x["formato_entrada"], x["formato_saida"]))
        if base and x["status"] == OK:
            x["razao_tempo"] = x["tempo_s_mediana"] / base["tempo_s_mediana"]
            x["razao_pico"] = x["pico_mb_mediana"] / base["pico_mb_mediana"]
    return linhas


def ambiente(threads: int) -> dict:
    from importlib.metadata import version

    import psutil

    return {
        "sistema": platform.platform(),
        "processador": platform.processor() or platform.machine(),
        "cpus_logicas": os.cpu_count(),
        "ram_gb": round(psutil.virtual_memory().total / 2**30, 1),
        "python": platform.python_version(),
        "polars": version("polars"),
        "duckdb": version("duckdb"),
        "threads_configuradas": threads,
    }


ARQUIVOS = ("execucoes.csv", "resumo.csv", "relatorio.md", "ambiente.json")


def conferir_escrita(destino: Path) -> None:
    """Falha antes de medir se algum arquivo de resultado nao puder ser gravado."""
    destino.mkdir(parents=True, exist_ok=True)
    for nome in ARQUIVOS:
        arquivo = destino / nome
        existia = arquivo.exists()
        try:
            with arquivo.open("a", encoding="utf-8"):
                pass
        except OSError as erro:
            raise ErroConfig(
                f"Nao foi possivel gravar {arquivo}. Se estiver aberto no Excel ou em outro "
                f"programa, feche e rode de novo. ({erro})"
            ) from erro
        if not existia:
            arquivo.unlink()


def _gravar_csv(arquivo: Path, linhas: list[dict]) -> None:
    """Grava ao lado e troca de uma vez: uma interrupcao nao deixa o CSV pela metade."""
    temporario = arquivo.with_name(arquivo.name + ".tmp")
    with temporario.open("w", encoding="utf-8", newline="") as f:
        escritor = csv.DictWriter(f, fieldnames=list(linhas[0]) if linhas else [])
        escritor.writeheader()
        escritor.writerows(linhas)
    try:
        os.replace(temporario, arquivo)
    finally:
        temporario.unlink(missing_ok=True)


def _num(valor: float | None, casas: int = 2) -> str:
    return "-" if valor is None else f"{valor:.{casas}f}"


def markdown(resumo: list[dict], info: dict, avisos: list[str], referencia: str) -> str:
    partes = ["# Resultado do benchmark", ""]
    partes += [f"> **AVISO:** {aviso}" + "\n" for aviso in avisos]
    partes += ["## Maquina e versoes", ""]
    partes += [f"- {chave}: {valor}" for chave, valor in info.items()]
    partes += [
        "",
        f"## Medicoes (mediana [min-max]; razao contra {referencia})",
        "",
        "Pico = memoria residente maxima do processo filho, incluindo interpretador e bibliotecas.",
        "Razao < 1 significa mais rapido ou menos memoria que a referencia.",
        "Base = memoria do processo antes de medir (mediana); ja esta incluida no pico.",
        "",
        "Ressalvas:",
        "",
        "- Parquet: as opcoes sao as mesmas, mas o layout (row groups, codificacoes) difere "
        "entre motores, o que afeta tamanho e tempo.",
        "- So a saida da ultima repeticao de cada combinacao e verificada.",
        "",
        "| cenario | entrada->saida | motor | status | tempo (s) | razao tempo | base (MiB) "
        "| pico (MiB) | razao pico | linhas | saida (MiB) |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for x in resumo:
        tempo = (
            f"{_num(x['tempo_s_mediana'], 3)} [{_num(x['tempo_s_min'], 3)}-"
            f"{_num(x['tempo_s_max'], 3)}]"
        )
        pico = (
            f"{_num(x['pico_mb_mediana'], 0)} [{_num(x['pico_mb_min'], 0)}-"
            f"{_num(x['pico_mb_max'], 0)}]"
        )
        partes.append(
            f"| {x['cenario']} | {x['formato_entrada']}->{x['formato_saida']} | {x['motor']} "
            f"| {x['status']} | {tempo} | {_num(x['razao_tempo'])} "
            f"| {_num(x['base_mb_mediana'], 0)} | {pico} "
            f"| {_num(x['razao_pico'])} | {x['linhas_saida'] or '-'} "
            f"| {_num(x['tamanho_saida_mb'])} |"
        )
    problemas = [x for x in resumo if x["status"] != OK]
    if problemas:
        partes += ["", "## Falhas e divergencias", ""]
        partes += [
            f"- {x['cenario']} {x['formato_entrada']}->{x['formato_saida']} {x['motor']}: "
            f"**{x['status']}** - {x['detalhe']}"
            for x in problemas
        ]
    return "\n".join(partes) + "\n"


def gravar_execucoes(destino: Path, resultados: list[Resultado]) -> None:
    """Uma linha por processo medido."""
    destino.mkdir(parents=True, exist_ok=True)
    execucoes = [
        {**asdict(r.combinacao), "repeticao": i + 1, **asdict(m)}
        for r in resultados
        for i, m in enumerate(r.medicoes)
    ]
    _gravar_csv(destino / "execucoes.csv", execucoes)


def gravar(
    destino: Path,
    resultados: list[Resultado],
    resumo: list[dict],
    info: dict,
    avisos: list[str],
    referencia: str,
) -> None:
    _gravar_csv(destino / "resumo.csv", resumo)
    (destino / "ambiente.json").write_text(
        json.dumps({**info, "avisos": avisos}, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (destino / "relatorio.md").write_text(
        markdown(resumo, info, avisos, referencia), encoding="utf-8"
    )
    # Por ultimo: ja foi gravado durante a rodada, e um bloqueio aqui nao custa o relatorio.
    gravar_execucoes(destino, resultados)
