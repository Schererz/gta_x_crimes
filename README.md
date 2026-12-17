# Benchmark: Polars × DuckDB com dados de crimes e GTA V

Este projeto compara duas ferramentas de processamento de dados, **Polars** e **DuckDB**,
medindo **quanto tempo** e **quanta memória** cada uma gasta para ler, transformar e gravar
arquivos CSV e Parquet.

Os dados são reais: crimes mensais por agência policial dos EUA (2012 a 2014) e o interesse
de busca por "GTA V" no Google Trends. Eles servem para dar uma carga de trabalho realista ao
teste. O foco é o desempenho das ferramentas, não a relação entre crimes e o jogo.

## Resumo do resultado

- **Nenhum motor vence em tudo.** O resultado depende da tarefa e do formato dos arquivos.
- **Conversão de arquivos** (ler e gravar as 197 colunas): o `polars_streaming` foi o mais
  rápido nos quatro caminhos (0,5 a 1,9 s) e sempre usou menos memória que a referência.
- **Agregação e cruzamento:** o DuckDB usa bem menos memória (67 MB contra 280 MB lendo
  Parquet; 215 MB contra ~550 MB lendo CSV). Em tempo, o DuckDB e o `polars_streaming` empatam
  no Parquet (~0,04 s), mas o Polars é cerca de 3 vezes mais rápido lendo CSV.
- **O formato de entrada pesa tanto quanto o motor.** O Parquet ocupa 28 vezes menos espaço
  (27 MB contra 763 MB) e o DuckDB lê Parquet muito melhor que CSV.

Mais detalhes na seção [Resultado final](#resultado-final).

## Como rodar

Requisitos: Python 3.11 ou mais novo. Os comandos abaixo são para Windows, com a `.venv` ativada.

```
python -m pip install -r requirements.txt   # instala o projeto e as dependências
python -m pytest                            # roda os testes (com dados inventados)
python -m bench --rapido                    # teste rápido: 1 ano, 1 repetição
python -m bench                             # medição completa (comando principal)
python -m bench outro.yaml                  # usa outra configuração
python -m bench --help                      # mostra as opções
ruff check .                                # aponta problemas no código
```

**Antes de rodar, coloque os dados em `data/raw/`.** Essa pasta não vai para o git. Os nomes
esperados estão no `config.yaml`:

- `offenses_known_monthly_2012.csv` e `.parquet` (e o mesmo para 2013 e 2014)
- `trends_gtav_mensal_2012_2014.csv`
- `trends_gtav_estados_2012_2014.csv`

A medição completa faz 48 combinações × 5 repetições (240 execuções). Feche o `resumo.csv`
no Excel antes de rodar de novo, senão o arquivo fica bloqueado para gravação.

## O que o teste faz

Para cada combinação de **cenário × entrada × saída × motor**, o programa lê os dados, aplica
a tarefa e grava o resultado, medindo tempo e pico de memória.

**Cenários** (o que fazer com os dados):

| Cenário | O que faz |
|---|---|
| `conversao` | Lê e grava todas as colunas, sem transformar. É a tarefa mais pesada. |
| `agregacao` | Soma 9 tipos de crime por mês e estado, ignorando alguns territórios. |
| `cruzamento` | A agregação, mais o interesse por "GTA V" no mês e no estado (dois joins). |

**Motores** (como executar):

| Motor | O que é |
|---|---|
| `polars_memoria` | Polars lazy: monta o resultado inteiro na memória e depois grava. É a **referência**. |
| `polars_streaming` | Polars processando em pedaços e gravando direto. |
| `duckdb` | DuckDB com o comportamento padrão. |
| `duckdb_sem_ordem` | DuckDB sem manter a ordem original das linhas (`preserve_insertion_order=false`). |

**Entradas e saídas:** `csv` ou `parquet`, em qualquer combinação.

### Por que existe o `duckdb_sem_ordem`?

Ao gravar Parquet, o DuckDB monta vários blocos de saída ao mesmo tempo, e cada bloco é grande
(a `conversao` tem 197 colunas). Por padrão ele também mantém a ordem original das linhas, o
que obriga a segurar dados na memória até chegar a vez deles. Desligar essa regra reduz a
memória, mas as linhas podem sair em outra ordem. A conferência ordena antes de comparar.

## Como o código funciona

Para estudar, leia os arquivos de `src/bench/` nesta ordem:

| Arquivo | O que faz |
|---|---|
| `cenarios.py` | Define **o que fazer** com os dados. Cada cenário é escrito duas vezes: em Polars e em SQL. |
| `motores.py` | Define **como cada ferramenta executa** o cenário e grava a saída. |
| `medicao.py` | Cronometra **uma execução** em um processo separado, para a memória de uma não contaminar a outra. |
| `__main__.py` | Ponto de entrada: lê o YAML, monta as combinações, roda tudo e monta o resumo. |
| `conferencia.py` | Confere se a saída de cada motor é igual à da referência. |
| `graficos.py` | Desenha os gráficos. |

Fluxo de uma execução:

1. `__main__.py` lê o `config.yaml` e monta a lista de combinações.
2. A lista é repetida (5 vezes) e embaralhada, para nenhum motor rodar sempre depois do mesmo.
3. Para cada item, `medicao.py` abre um processo novo, executa o motor e devolve o tempo e o
   pico de memória.
4. `conferencia.py` compara cada saída com a do motor de referência.
5. O programa calcula a mediana por combinação, a proporção em relação à referência, grava os
   CSVs e desenha os gráficos.

Para adicionar um assunto novo, crie uma classe em `cenarios.py` e registre em `CENARIOS`.
Para adicionar uma ferramenta, crie uma classe em `motores.py` e registre em `MOTORES`.

## Pastas do projeto

| Caminho | Para que serve |
|---|---|
| `src/bench/` | O código do benchmark (descrito acima). |
| `tests/` | Testes com dados inventados: conferem se os quatro motores dão o mesmo resultado. |
| `data/raw/` | Os dados de entrada (CSV e Parquet). Fora do git. |
| `data/processed/` | Reservada para dados tratados. Hoje está vazia. |
| `outputs/` | Os resultados de cada rodada. Fora do git. |
| `outputs/rapido/` | Resultados do teste rápido (`--rapido`). |
| `outputs/temporario/` | Arquivos gravados durante a medição. Apagada ao final de cada rodada. |
| `.claude/agents/` | Definições de agentes de apoio ao desenvolvimento (arquiteto, desenvolvedor, revisor, debugger, comunicador). |
| `config.yaml` | A configuração do teste. |
| `pyproject.toml`, `requirements.txt` | Dependências e configuração do projeto, dos testes e do `ruff`. |

As pastas `data/` e `outputs/` guardam só um arquivo `.gitkeep`, para existirem num clone novo.
O conteúdo delas é ignorado pelo git.

### Configuração (`config.yaml`)

| Opção | Significado |
|---|---|
| `anos` | Anos de crimes a usar. |
| `estados_excluidos` | Territórios e códigos fora da agregação (CZ, DC, GU, NA, PR). |
| `fora_do_grafico` | Estados tirados só do gráfico de crimes (a Florida informa quase tudo em dezembro). |
| `dados` | Onde estão os arquivos de entrada. |
| `cenarios`, `motores`, `entradas`, `saidas` | As combinações a testar. |
| `referencia` | Motor usado como base da proporção e da conferência. |
| `repeticoes` | Quantas vezes repetir cada combinação. |
| `threads` | Número de threads para todos os motores. |
| `pasta_saida` | Onde gravar os resultados. |

## Arquivos de resultado

Em `outputs/`:

| Arquivo | Conteúdo |
|---|---|
| `resumo.csv` | Mediana de tempo e de memória por combinação, a proporção em relação à referência e o status da conferência. |
| `medicoes.csv` | Todas as execuções individuais. |
| `tempo.png`, `memoria.png` | Tempo e pico de memória por combinação. |
| `razao_tempo.png`, `razao_pico.png` | Proporção em relação à referência. |
| `crimes_x_interesse_gta.png` | Crimes por estado contra o interesse por "GTA V". |

Na coluna `conferencia` do resumo, `ok` e `referencia` são resultados válidos. **`DIFERENTE` ou
`falhou` significa que a proporção daquela linha não vale.** O pico de memória inclui o Python
e a biblioteca carregada.

Sobre o gráfico de crimes: o interesse por estado é um valor único para 2012 a 2014
(suposição), sem antes e depois. Por isso ele é exploratório e não mostra causalidade.

## Resultado final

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
  A hipótese acima não explica esse caso, e a causa ainda não foi investigada.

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
