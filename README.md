# Benchmark enxuto: Polars (memoria e streaming) x DuckDB

Le, transforma e grava CSV e Parquet, medindo tempo e pico de memoria.

## Rodar (Windows, com a .venv ativada)

    python -m pip install -r requirements.txt
    python -m pytest
    python -m bench --rapido     # 1 ano, 1 repeticao: so confere se funciona
    python -m bench              # medicao completa (comando principal)
    python -m bench outro.yaml   # usa outra configuracao
    python -m bench --help       # mostra as opcoes
    ruff check .                 # aponta problemas no codigo

Os dados ficam em `data\raw` (os nomes estao no `config.yaml`).

## Os quatro motores

| Motor | O que e |
|---|---|
| `polars_memoria` | Polars lazy: monta o resultado inteiro na memoria e depois grava |
| `polars_streaming` | Polars processando em pedacos e gravando direto |
| `duckdb` | DuckDB com o comportamento padrao |
| `duckdb_sem_ordem` | DuckDB sem manter a ordem original das linhas |

### Por que o DuckDB pode gastar muita memoria ao gravar Parquet?

Com varias threads, ele monta varios blocos de saida ao mesmo tempo. Na `conversao` sao
197 colunas, entao cada bloco e grande. Por padrao ele tambem mantem a ordem original das
linhas, o que obriga a segurar dados na memoria ate chegar a vez deles.

`duckdb_sem_ordem` desliga essa regra (`preserve_insertion_order=false`). O conteudo e o
mesmo, mas as linhas podem sair em outra ordem. A conferencia ordena antes de comparar.
Use essa opcao quando a ordem do arquivo nao importa. A diferenca deve aparecer mais em
tarefas grandes; nas pequenas, pode ser quase nenhuma.

Nenhuma ferramenta gasta menos em tudo: o resultado depende da tarefa e do formato.

## Arquivos, na ordem para estudar

| Arquivo em `src/bench/` | O que faz |
|---|---|
| `cenarios.py` | o que fazer com os dados (Polars e SQL) |
| `motores.py` | como cada ferramenta executa |
| `medicao.py` | cronometra uma execucao em processo separado |
| `__main__.py` | le o YAML, roda tudo e monta o resumo |
| `conferencia.py` | confere se as saidas sao iguais |
| `graficos.py` | desenha os graficos |

## Resultados

Em `outputs\`: `resumo.csv` (mediana e proporcao), `medicoes.csv` e os graficos.
Na coluna `conferencia`, `DIFERENTE` ou `falhou` quer dizer que a proporcao nao vale.
O pico de memoria inclui o Python e a biblioteca carregada.

A Florida fica fora so do grafico de crimes, porque informa quase tudo em dezembro.
O interesse por estado e um valor unico para 2012-2014 (suposicao), sem antes e depois.
Feche o `resumo.csv` no Excel antes de rodar de novo.

## Análise final

Teste geral: 3 cenários × 2 entradas × 2 saídas × 4 motores, 5 repetições cada (240 medições).
Todas as saídas foram conferidas e deram `ok`. Base: 763 MB em CSV, 27 MB em Parquet.
Os números são medianas; proporção menor que 1 é melhor que o `polars_memoria`.

### Melhor motor por contexto

| Contexto | Melhor em tempo | Melhor em memória |
|---|---|---|
| Conversão, qualquer caminho | `polars_streaming` (0,5 a 1,9 s) | `duckdb_sem_ordem` se a saída é CSV (214 a 283 MB); `polars_streaming` se é Parquet |
| Agregação e cruzamento, entrada CSV | `polars_streaming` (~0,34 s) | `duckdb` (~215 MB, contra ~550 MB do Polars) |
| Agregação e cruzamento, entrada Parquet | empate `polars_streaming` e `duckdb` (~0,04 s) | `duckdb` (~67 MB, contra ~280 MB do `polars_memoria`) |

### Por motor

| Motor | Positivo | Negativo |
|---|---|---|
| `polars_memoria` | Simples; muito bom em Parquet para Parquet (0,84 s) | Maior pico na conversão de CSV (2,2 GB) |
| `polars_streaming` | Mais rápido em todas as conversões; memória sempre menor que a referência | Em Parquet para Parquet ainda usa 1,3 GB |
| `duckdb` | Menor memória em agregação; bom lendo Parquet | 2 a 5 vezes mais lento na conversão; lento lendo CSV; até 3,2 GB em Parquet para Parquet |
| `duckdb_sem_ordem` | Memória muito menor com saída CSV e em Parquet para Parquet (3,2 para 1,7 GB); 10 a 30% mais rápido na conversão | Piora CSV para Parquet; nenhum efeito nas tarefas leves; linhas saem em outra ordem |

### Achados principais

- **Nenhum motor vence em tudo.** O Polars em streaming ganha em velocidade na conversão; o DuckDB
  ganha em memória na agregação e, sem ordem, na conversão para CSV.
- **O formato de entrada pesa tanto quanto o motor.** O DuckDB lê Parquet muito melhor que CSV, e
  o Parquet ocupa 28 vezes menos espaço. Converter o CSV para Parquet antes de analisar compensa.
- **`duckdb_sem_ordem` em CSV para Parquet gasta mais memória** (2,35 GB contra 1,8 GB do `duckdb`).
  Não é ruído: nas 5 repetições os intervalos não se cruzam (2,34 a 2,44 GB contra 1,71 a 1,84 GB).
  A hipótese do README não explica esse caso, e a causa ainda não foi investigada.

### Limites deste teste

- Base pequena: as tarefas leves levam 0,04 s, e boa parte disso é custo fixo.
- O pico de memória inclui o Python e a biblioteca carregada.
- Uma única máquina, com 4 threads e um único conjunto de dados.

## Ideias para projetos futuros

1. **Escala:** repetir com mais anos ou bases 10 a 100 vezes maiores. É onde a memória e o
   streaming mais se diferenciam.
2. **Mais tipos de operação:** joins grandes, ordenação, funções de janela, filtros seletivos e
   `DISTINCT`. Hoje o teste cobre quase só agregação com `GROUP BY`.
3. **Mais motores e mais bases de dados:** PyArrow, dbt (ferramenta de transformação em SQL, que
   roda sobre um motor como o DuckDB) e talvez outro, além de outros conjuntos de dados.
4. **Limite de memória:** impor um teto de RAM para ver quem falha ou perde desempenho primeiro.
   É o teste mais favorável ao streaming.
