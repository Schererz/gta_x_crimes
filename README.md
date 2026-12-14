# Benchmark de estudo: Polars (memória e streaming) x DuckDB

Lê, transforma e grava CSV e Parquet com dados de crimes dos EUA (2012-2014) e Google Trends,
medindo tempo, pico de memória e a razão entre as ferramentas.

Não é da área de tecnologia? Leia [o projeto para leigos](docs/para_leigos.md).

## 1. Preparar (Windows + VS Code, uma vez só)

1. Instale o Python 3.11 ou mais novo (64 bits), de python.org.
2. No VS Code: **File > Open Folder** e escolha a pasta do projeto (a que tem `pyproject.toml`).
3. Abra o terminal (**Terminal > New Terminal**). Se ele for PowerShell, escolha
   **Command Prompt** na seta ao lado do `+`, para a ativação abaixo funcionar sem mudar a
   política de execução do Windows.
4. Crie o ambiente virtual e instale:

       py -m venv .venv
       .venv\Scripts\activate.bat
       pip install -r requirements.txt

5. **Ctrl+Shift+P > Python: Select Interpreter** e escolha o de `.venv`.

Nas próximas vezes, basta abrir o terminal e rodar `.venv\Scripts\activate.bat`.

## 2. Colocar os dados em `data\raw`

Os dados não vão para o repositório. Os nomes esperados são:

| Arquivo | Conteúdo |
|---|---|
| `offenses_known_monthly_2012.csv`, `..._2013.csv`, `..._2014.csv` | crimes, CSV |
| `offenses_known_monthly_2012.parquet`, `..._2013.parquet`, `..._2014.parquet` | os mesmos, Parquet |
| `trends_gtav_mensal_2012_2014.csv` | colunas `"Time","GTA V"`, um valor por mês |
| `trends_gtav_estados_2012_2014.csv` | colunas `"Region","GTA V"`, um valor por estado |

Arquivos antigos do Trends (`by_region_US_*`, `time_series_US_*`) não são usados e podem sair.

## 3. Conferir o código (dados sintéticos, não precisa de `data\raw`)

    pytest
    ruff check .
    ruff format --check .

## 4. Rodar o benchmark

**Antes de rodar, feche os CSVs de resultado** (`execucoes.csv`, `resumo.csv`) se estiverem
abertos no Excel: ele bloqueia a gravação. O programa testa isso antes de medir e avisa.

Na raiz do projeto, com o ambiente ativado:

    python -m bench --config config/benchmark_rapido.yaml

Esse é o teste rápido (um ano, uma repetição), bom para ver se os dados estão no lugar.
Os números dele não servem para comparar ferramentas. A medição de verdade é:

    python -m bench --config config/benchmark.yaml

Antes da rodada completa: feche programas pesados, ligue o notebook na tomada e deixe vários
GB livres em disco (as saídas ficam em disco até a verificação terminar). Pastas
sincronizadas (OneDrive, Dropbox) e antivírus examinando `outputs\` distorcem os tempos.

## 5. Ver os resultados

Ficam em `outputs\completo\` (ou `outputs\rapido\`):

| Arquivo | Conteúdo |
|---|---|
| `relatorio.md` | resumo legível (no VS Code: **Ctrl+Shift+V**) |
| `resumo.csv` | mediana, mínimo, máximo e razão por combinação |
| `execucoes.csv` | cada processo medido |
| `ambiente.json` | versões e máquina |
| `graficos\` | tempo, memória, razões e crimes x interesse em GTA V |

Cada linha tem um status: `ok`; `falhou` (o motor deu erro ou estourou o tempo);
`divergente` (a saída não bate com a referência); `nao_verificado` (não havia outra saída
para comparar). Só `ok` recebe razão. Uma nova rodada sobrescreve a pasta.

O terminal termina com código 0 se tudo está `ok`, 1 se não, e 2 se a configuração ou os
dados de entrada são inválidos (a mensagem diz o que corrigir).

## 6. Ajustar

Edite `config\benchmark.yaml`: `cenarios`, `motores`, formatos, `referencia` (base das
razões), `aquecimento`, `repeticoes`, `threads` (`auto` usa todos os processadores),
`timeout_s`, `manter_saidas` (`true` ou `false`) e as opções de Parquet. Em `dados`,
`estados_fora_do_grafico` (padrão `["FL"]`) tira estados só do gráfico nacional de crimes. O `benchmark_rapido.yaml` herda desse
arquivo e só muda o que declara.

Se faltar memória, o motor afetado aparece como `falhou`. Para rodar em partes, deixe um
cenário por vez em `cenarios` e mude `saida` para não sobrescrever o resultado anterior.

As decisões de projeto e as ressalvas sobre os dados estão em `docs/arquitetura.md`.
