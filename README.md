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
