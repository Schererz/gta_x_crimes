from pathlib import Path
import re

import polars as pl

from bench_utils import LOG_BENCH_CSV, medir_bloco, registrar_benchmark

RAIZ = Path(__file__).resolve().parent.parent
PASTA_RAW = RAIZ / "data" / "raw"
PASTA_PROC = RAIZ / "data" / "processed"
PASTA_FIG = RAIZ / "outputs" / "graficos"
PASTA_BENCH = RAIZ / "outputs" / "benchmark"
ARQ_BENCH_HIST = LOG_BENCH_CSV

ANOS_PADRAO: list[int] = [2012, 2013, 2014]
FORA_ESCOPO_ESTADOS: list[str] = ["CZ", "DC", "GU", "NA", "PR"]

CSV_NULL_VALUES: list[str] = ["NA", ""]
CSV_SCHEMA_OVERRIDES_CRIMES: dict[str, pl.DataType] = {
    "zip_code": pl.String,
    "state_abb": pl.String,
    "state": pl.String,
    "month": pl.String,
    "date": pl.String,
}

COLUNAS_CRIME: list[str] = [
    "actual_index_total",
    "actual_index_violent",
    "actual_index_property",
    "actual_murder",
    "actual_robbery_total",
    "actual_assault_total",
    "actual_burglary_total",
    "actual_motor_vehicle_theft_total",
    "actual_theft_total",
]

MES_NUMERO_PARA_NOME: dict[int, str] = {
    1: "january",
    2: "february",
    3: "march",
    4: "april",
    5: "may",
    6: "june",
    7: "july",
    8: "august",
    9: "september",
    10: "october",
    11: "november",
    12: "december",
}

ORDEM_MESES: dict[str, int] = {nome: num for num, nome in MES_NUMERO_PARA_NOME.items()}

ROTULOS_12_MESES: list[str] = [
    "Jan", "Fev", "Mar", "Abr", "Mai", "Jun",
    "Jul", "Ago", "Set", "Out", "Nov", "Dez",
]

ESTADO_PARA_SIGLA: dict[str, str] = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR",
    "california": "CA", "colorado": "CO", "connecticut": "CT", "delaware": "DE",
    "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID",
    "illinois": "IL", "indiana": "IN", "iowa": "IA", "kansas": "KS",
    "kentucky": "KY", "louisiana": "LA", "maine": "ME", "maryland": "MD",
    "massachusetts": "MA", "michigan": "MI", "minnesota": "MN", "mississippi": "MS",
    "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
    "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY",
    "north carolina": "NC", "north dakota": "ND", "ohio": "OH", "oklahoma": "OK",
    "oregon": "OR", "pennsylvania": "PA", "rhode island": "RI", "south carolina": "SC",
    "south dakota": "SD", "tennessee": "TN", "texas": "TX", "utah": "UT",
    "vermont": "VT", "virginia": "VA", "washington": "WA", "west virginia": "WV",
    "wisconsin": "WI", "wyoming": "WY",
}

SIGLAS_ESTADOS_VALIDOS: list[str] = sorted(set(ESTADO_PARA_SIGLA.values()))

SAIDA_CRIMES_SEM_EXT = PASTA_PROC / "crimes_mensal_estado_2012_2014"
BASE_CRIMES_SEM_EXT = PASTA_PROC / "crimes_mensal_estado_2012_2014"
SAIDA_CRUZADA_SEM_EXT = PASTA_PROC / "crimes_gtav_mensal_estado_2012_2014"
BASE_CRUZADO_SEM_EXT = PASTA_PROC / "crimes_gtav_mensal_estado_2012_2014"


def normalizar_anos(anos: list[int] | None) -> list[int]:
    alvo = anos if anos is not None and len(anos) > 0 else ANOS_PADRAO
    unicos = sorted({int(a) for a in alvo})
    if not unicos:
        raise ValueError("A lista de anos não pode ser vazia.")
    return unicos


def resolver_arquivos_crimes(
    formato: str,
    anos: list[int] | None = None,
    pasta_raw: Path = PASTA_RAW,
) -> tuple[list[Path], str]:
    anos_alvo = normalizar_anos(anos)
    fmt = formato.lower()
    arquivos: list[Path] = []
    formatos_usados: set[str] = set()

    for ano in anos_alvo:
        arq_pq = pasta_raw / f"offenses_known_monthly_{ano}.parquet"
        arq_csv = pasta_raw / f"offenses_known_monthly_{ano}.csv"

        if fmt == "parquet":
            if not arq_pq.exists():
                raise FileNotFoundError(f"Arquivo Parquet não encontrado: {arq_pq}")
            arquivos.append(arq_pq)
            formatos_usados.add("parquet")
        elif fmt == "csv":
            if not arq_csv.exists():
                raise FileNotFoundError(f"Arquivo CSV não encontrado: {arq_csv}")
            arquivos.append(arq_csv)
            formatos_usados.add("csv")
        elif fmt == "auto":
            if arq_pq.exists():
                arquivos.append(arq_pq)
                formatos_usados.add("parquet")
            elif arq_csv.exists():
                arquivos.append(arq_csv)
                formatos_usados.add("csv")
            else:
                raise FileNotFoundError(
                    f"Nenhum arquivo encontrado para {ano} em '{arq_pq}' ou '{arq_csv}'."
                )
        else:
            raise ValueError(f"Formato de entrada inválido: {formato}")

    rotulo_fmt = "+".join(sorted(formatos_usados)) if formatos_usados else fmt
    return arquivos, rotulo_fmt


def resolver_base_processada(
    base_sem_ext: Path,
    formato: str,
    rotulo_base: str = "Base processada",
) -> tuple[Path, str]:
    fmt = formato.lower()
    arq_pq = base_sem_ext.with_suffix(".parquet")
    arq_csv = base_sem_ext.with_suffix(".csv")

    if fmt == "parquet":
        if not arq_pq.exists():
            raise FileNotFoundError(f"{rotulo_base} em Parquet não encontrada em '{arq_pq}'.")
        return arq_pq, "parquet"
    if fmt == "csv":
        if not arq_csv.exists():
            raise FileNotFoundError(f"{rotulo_base} em CSV não encontrada em '{arq_csv}'.")
        return arq_csv, "csv"
    if fmt == "auto":
        if arq_pq.exists():
            return arq_pq, "parquet"
        if arq_csv.exists():
            return arq_csv, "csv"
        raise FileNotFoundError(
            f"{rotulo_base} não encontrada em '{arq_pq}' nem em '{arq_csv}'."
        )
    raise ValueError(f"Formato inválido: {formato}")


def extrair_ano_arquivo(caminho: Path) -> int:
    """Extrai o ano de referência do nome do arquivo.

    Suporta formatos como:
    - by_region_US_20121231-2200_20261210-1223.csv -> 2012
    - time_series_US_20131231-2200_20261210-1222.csv -> 2013
    - offenses_known_monthly_2014.csv -> 2014
    """
    m_trends = re.search(r"_(20\d{2})\d{4}-\d+", caminho.name)
    if m_trends:
        return int(m_trends.group(1))
    m_legado = re.search(r"(\d{4})\d{4}-\d+", caminho.name)
    if m_legado:
        return int(m_legado.group(1))
    m_ano = re.search(r"_(20\d{2})(?:\.|$)", caminho.name)
    if m_ano:
        return int(m_ano.group(1))
    raise ValueError(f"Não foi possível extrair o ano de '{caminho.name}'")


def buscar_arquivos_trends(
    prefixo: str,
    formato: str,
    anos: list[int] | None = None,
    pasta_raw: Path = PASTA_RAW,
) -> tuple[list[Path], str]:
    fmt = formato.lower()
    anos_filtro = set(normalizar_anos(anos)) if anos is not None else None

    arqs_csv = sorted(pasta_raw.glob(f"{prefixo}*.csv"))
    arqs_pq = sorted(pasta_raw.glob(f"{prefixo}*.parquet"))

    def _filtrar_por_ano(lista: list[Path]) -> list[Path]:
        if anos_filtro is None:
            return lista
        filtrados: list[Path] = []
        for arq in lista:
            try:
                if extrair_ano_arquivo(arq) in anos_filtro:
                    filtrados.append(arq)
            except ValueError:
                continue
        return filtrados

    arqs_csv_f = _filtrar_por_ano(arqs_csv)
    arqs_pq_f = _filtrar_por_ano(arqs_pq)

    if fmt == "parquet":
        if not arqs_pq_f:
            raise FileNotFoundError(f"Nenhum arquivo {prefixo}*.parquet encontrado em {pasta_raw}.")
        return arqs_pq_f, "parquet"
    if fmt == "csv":
        if not arqs_csv_f:
            raise FileNotFoundError(f"Nenhum arquivo {prefixo}*.csv encontrado em {pasta_raw}.")
        return arqs_csv_f, "csv"
    if fmt == "auto":
        if arqs_pq_f:
            return arqs_pq_f, "parquet"
        if arqs_csv_f:
            return arqs_csv_f, "csv"
        raise FileNotFoundError(
            f"Nenhum arquivo {prefixo}*.parquet ou .csv encontrado em {pasta_raw}."
        )
    raise ValueError(f"Formato inválido: {formato}")


def expr_numero_mes_para_nome(expr_mes: pl.Expr) -> pl.Expr:
    return (
        expr_mes.cast(pl.Int64, strict=False)
        .replace(MES_NUMERO_PARA_NOME)
        .cast(pl.Utf8)
    )


def expr_nome_mes_para_numero(expr_mes: pl.Expr) -> pl.Expr:
    limpo = expr_mes.cast(pl.Utf8).str.strip_chars().str.to_lowercase()
    return pl.coalesce(
        [
            limpo.replace(ORDEM_MESES).cast(pl.Int64, strict=False),
            limpo.cast(pl.Int64, strict=False),
        ]
    )


def expr_limpar_indice_trends(expr: pl.Expr) -> pl.Expr:
    limpo = expr.cast(pl.Utf8).str.strip_chars()
    return (
        pl.when(limpo == "<1")
        .then(0.5)
        .otherwise(limpo.cast(pl.Float64, strict=False))
        .fill_null(0.0)
    )


def scan_arquivo_polars(
    arq: Path,
    schema_overrides: dict[str, pl.DataType] | None = None,
) -> pl.LazyFrame:
    sufixo = arq.suffix.lower()
    if sufixo == ".parquet":
        return pl.scan_parquet(arq)
    if sufixo == ".csv":
        return pl.scan_csv(
            arq,
            infer_schema_length=10_000,
            null_values=CSV_NULL_VALUES,
            schema_overrides=schema_overrides,
        )
    raise ValueError(f"Extensão não suportada no Polars: {arq.suffix}")


def scan_lista_polars(
    arquivos: list[Path],
    schema_overrides: dict[str, pl.DataType] | None = None,
) -> pl.LazyFrame:
    if not arquivos:
        raise ValueError("Lista de arquivos vazia para leitura lazy.")
    frames = [scan_arquivo_polars(arq, schema_overrides=schema_overrides) for arq in arquivos]
    if len(frames) == 1:
        return frames[0]
    return pl.concat(frames, how="diagonal_relaxed")


def _sql_caminho(p: Path) -> str:
    return str(p).replace("\\", "/").replace("'", "''")


def sql_literal_lista_arquivos(arquivos: list[Path]) -> str:
    itens = ", ".join(f"'{_sql_caminho(p)}'" for p in arquivos)
    return f"[{itens}]"


def sql_leitura_duckdb(
    arquivos: list[Path],
    schema_sql: str | None = None,
) -> str:
    if not arquivos:
        raise ValueError("Lista de arquivos vazia para leitura no DuckDB.")
    extensoes = {p.suffix.lower() for p in arquivos}
    if len(extensoes) > 1:
        raise ValueError(f"Mistura de extensões não suportada no DuckDB: {extensoes}")

    ext = next(iter(extensoes))
    lista_sql = sql_literal_lista_arquivos(arquivos)

    if ext == ".parquet":
        if len(arquivos) == 1:
            return f"read_parquet('{_sql_caminho(arquivos[0])}')"
        return f"read_parquet({lista_sql}, union_by_name=true)"

    if ext == ".csv":
        nulls_sql = "[" + ", ".join(f"'{v}'" for v in CSV_NULL_VALUES) + "]"
        col_types_clause = f", columns={schema_sql}" if schema_sql else ""
        if len(arquivos) == 1:
            return (
                f"read_csv('{_sql_caminho(arquivos[0])}', header=true, auto_detect=true, "
                f"nullstr={nulls_sql}, sample_size=10000{col_types_clause})"
            )
        return (
            f"read_csv({lista_sql}, header=true, auto_detect=true, union_by_name=true, "
            f"nullstr={nulls_sql}, sample_size=10000{col_types_clause})"
        )

    raise ValueError(f"Extensão não suportada no DuckDB: {ext}")


def log_etapa_benchmark(
    etapa: str,
    ferramenta: str,
    modo: str,
    formato_entrada: str,
    formato_saida: str,
    tam_entrada_mb: float | None,
    tam_saida_mb: float | None,
    linhas: int,
    colunas: int,
    tempo_s: float,
    pico_mem_mb: float,
    mem_fim_mb: float | None = None,
    delta_mem_mb: float | None = None,
    detalhe: str = "",
) -> None:
    registrar_benchmark(
        etapa=etapa,
        ferramenta=ferramenta,
        modo=modo,
        formato_entrada=formato_entrada,
        formato_saida=formato_saida,
        tamanho_entrada_mb=tam_entrada_mb,
        tamanho_saida_mb=tam_saida_mb,
        linhas_saida=linhas,
        colunas_saida=colunas,
        tempo_s=tempo_s,
        pico_mem_mb=pico_mem_mb,
        mem_fim_mb=mem_fim_mb,
        delta_mem_mb=delta_mem_mb,
    )
    extra = f" | {detalhe}" if detalhe else ""
    delta_str = f" | delta={delta_mem_mb:+.2f}MB" if delta_mem_mb is not None else ""
    print(f"[{etapa}] ({ferramenta}/{modo}){extra} -> {tempo_s:.4f}s | pico={pico_mem_mb:.2f}MB{delta_str}")


def executar_com_medicao_e_log(
    etapa: str,
    ferramenta: str,
    modo: str,
    formato_entrada: str,
    formato_saida: str,
    tam_entrada_mb: float | None,
    fn_acao,
    fn_tam_saida=None,
    fn_dimensoes=None,
    detalhe: str = "",
):
    with medir_bloco() as m:
        resultado = fn_acao()

    if fn_dimensoes is not None:
        linhas, colunas = fn_dimensoes(resultado)
    elif isinstance(resultado, pl.DataFrame):
        linhas, colunas = resultado.height, resultado.width
    elif isinstance(resultado, pl.LazyFrame):
        schema = resultado.collect_schema()
        linhas, colunas = 0, len(schema)
    else:
        linhas, colunas = 0, 0

    tam_saida = fn_tam_saida(resultado) if fn_tam_saida is not None else None

    log_etapa_benchmark(
        etapa=etapa,
        ferramenta=ferramenta,
        modo=modo,
        formato_entrada=formato_entrada,
        formato_saida=formato_saida,
        tam_entrada_mb=tam_entrada_mb,
        tam_saida_mb=tam_saida,
        linhas=linhas,
        colunas=colunas,
        tempo_s=m.tempo_s,
        pico_mem_mb=m.pico_mem_mb,
        mem_fim_mb=m.mem_fim_mb,
        delta_mem_mb=m.delta_mem_mb,
        detalhe=detalhe,
    )
    return resultado