# Arquitetura

## Pecas

| Onde | O que faz |
|---|---|
| `src/bench/fontes/` | `Fonte`: CSV e Parquet com esquema explicito |
| `src/bench/motores/` | `Motor`: `polars_memoria`, `polars_streaming`, `duckdb` |
| `src/bench/cenarios/` | `Cenario`: mesma transformacao em Polars e em SQL; `Conversao` |
| `src/bench/medicao/` | processo filho, lancamento e pico de memoria |
| `src/bench/{config,validacao,relatorio,orquestrador,cli}.py` | o fluxo |
| `src/projetos/gta_crimes/` | agregacao, cruzamento, conferencia do Trends e graficos |

O nucleo nao conhece o projeto: o YAML indica o modulo (`projeto:`), que expoe
`criar_projeto(dados, raiz)` e implementa `bench.projeto.Projeto`.

Fonte SQL: nao implementada. O ponto de extensao esta descrito em `bench/fontes/base.py`.

## Medicao

- Um processo novo por combinacao e repeticao; o proprio filho informa o resultado.
- Tempo (`perf_counter`): so `Motor.executar`, de ler ate gravar. Imports, conexao e
  configuracao ficam de fora. A gravacao nao forca `fsync`.
- Pico: `VmHWM` no Linux (`ru_maxrss` pode herdar o pico do pai), `peak_wset` no Windows.
  Inclui interpretador e bibliotecas; `base_mb` (em `execucoes.csv`) e o valor antes de medir.
- Aquecimentos descartados primeiro, depois as repeticoes embaralhadas (semente no YAML).
  Os tempos sao com o cache de disco do sistema ja aquecido.
- `POLARS_MAX_THREADS` definido antes do import; `PRAGMA threads` no DuckDB.
- Limite de memoria do DuckDB e demais ajustes: padrao de cada biblioteca.

## Equidade

- CSV lido com o mesmo esquema (`config/esquema_crimes.yaml`, igual aos tipos dos Parquets),
  mesmos nulos (`NA` e vazio), sem inferencia.
- `polars_memoria`: `collect(engine="in-memory")` + `write_*`. `polars_streaming`: `sink_*`.
  DuckDB: `COPY (consulta) TO`, sem tabela temporaria.
- Parquet: mesma compressao, nivel e tamanho de row group. As codificacoes internas sao de
  cada biblioteca, por isso os arquivos tem tamanhos diferentes. O Polars grava row groups
  do tamanho pedido; no DuckDB o valor e um alvo aproximado (com 122880 os grupos variam em
  torno de 123 mil e, conforme os blocos de leitura, podem se afastar mais). O nivel de
  compressao so vale para zstd.

## Equivalencia

Feita no processo pai, depois de medir. Cada cenario tem esquema de saida e chaves
declarados; todas as saidas (3 motores x entradas x formatos) sao comparadas com uma
saida do motor de referencia, ordenadas pelas chaves. Texto e inteiros: iguais. Decimais:
tolerancia relativa de 1e-9. Parquet: tipos gravados identicos. CSV (nao guarda tipos):
cabecalho identico e leitura estrita nos tipos declarados. Divergencia ou falha deixa a
combinacao sem razao; as demais seguem. So a saida da ultima repeticao de cada combinacao
e verificada. Erro inesperado na verificacao vira `nao_verificado` naquela combinacao. Por isso CSV e Parquet de entrada tambem sao
conferidos entre si.

## Regras de negocio

- Agregacao por `date` e `state_abb`; fora: sem sigla, CZ, DC, GU, NA, PR.
  Contagem ausente soma como zero.
- `qtd_agencias_month_missing_0`: agencias (linhas) do grupo com `month_missing = 0`. A coluna
  so tem 0 e 1. Na Florida ha agencias com 0 em meses zerados, entao a contagem nao detecta
  o informe anual.
- Grafico nacional: sem os estados de `estados_fora_do_grafico` (padrao `FL`) em todos os meses.
- O total de um mes depende de quantas agencias informaram. Algumas informam o ano de uma
  vez em dezembro (ex.: Florida tem 0 em novembro e 626.903 em dezembro de 2012), o que
  produz picos que nao sao aumento de crimes.
- Trends mensal ("GTA V", EUA, escala unica 2012-2014): cruzado pelo mes da data do crime.
- Trends por estado: **um unico valor por estado**, assumido como o periodo 2012-2014
  inteiro (o arquivo nao traz datas). Ele se repete em todos os meses e **nao permite
  comparar antes e depois do lancamento por estado**. Numa rodada de um ano so, o valor
  continua sendo o do periodo inteiro.
- `<1` vale 0.5; ausente fica nulo.
- Cruzamento e descritivo: coincidencia no tempo nao indica causa.

## Portabilidade

UTF-8 em todos os arquivos de texto, final de linha LF (`.gitattributes`, `.editorconfig`);
CSVs do Trends com BOM ou CRLF sao aceitos.
