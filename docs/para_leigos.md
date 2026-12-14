# O projeto para leigos

## A pergunta

Ao ler, transformar e gravar os mesmos dados, qual ferramenta é mais rápida e qual usa menos memória? Os dados são registros de crimes nos EUA (2012-2014) e buscas por "GTA V" no Google.

## As ferramentas

- **Polars em memória:** biblioteca de tabelas; monta o resultado na memória antes de gravar.
- **Polars streaming:** a mesma biblioteca, processando em pedaços.
- **DuckDB:** banco de dados que roda dentro do programa e recebe comandos em SQL.

## Como a comparação é justa

Cada uma faz três tarefas: resumir crimes por mês e estado, converter arquivos e cruzar o resumo com as buscas. Recebem os mesmos dados e número de linhas de execução (*threads*). Cada medição usa um processo novo; há aquecimento descartado, repetições e ordem embaralhada. O cronômetro cobre só ler, transformar e gravar.

Depois, as saídas são comparadas (só a da última repetição). Decimais admitem diferença minúscula.

## Como ler o relatório (`relatorio.md`)

- **Tempo e pico:** valor do meio (mediana), com menor e maior. O pico inclui o próprio Python e as bibliotecas.
- **Razão:** comparação com Polars em memória. 1 é igual; abaixo de 1, mais rápido ou menos memória.
- **Status:** `ok`; `falhou`; `divergente` (resposta diferente); `nao_verificado` (não deu para comparar). Só `ok` recebe razão.

O teste rápido serve apenas para ver se tudo funciona.

## Como ler os gráficos

Azul é Polars em memória; laranja, streaming; verde, DuckDB. Barra menor é melhor. Cada tarefa tem escala própria. No tempo, o traço fino vai do menor ao maior. Nas razões, a linha tracejada marca 1.

O gráfico de crimes tem dois quadros alinhados no tempo: crimes por mês e interesse de busca (0 a 100). A linha vertical marca o lançamento do jogo (setembro de 2013).

## O que NÃO dá para concluir

- **Que GTA V causou ou evitou crimes.** Coincidência no tempo não é causa.
- **Que o gráfico mostra o país inteiro.** A Flórida fica fora dele, em todos os meses, porque informa quase tudo em dezembro. Continua nas tarefas medidas. Washington DC e territórios ficam fora de tudo.
- **Que um pico é mais crime.** Algumas agências informam o ano todo de uma vez, e o número de agências informantes afeta o total.
- **Que um estado mudou após o lançamento.** Há um único valor de busca por estado, assumido como o de 2012-2014, repetido em todos os meses.
- **Que busca é o mesmo que jogar ou comprar.**
- **Que uma ferramenta sempre vence.** Vale para estes dados, tarefas, versões e computador.
- **Que `ok` prova a resposta certa.** Mostra que as saídas concordam.

## Mini glossário

- **CSV:** tabela em texto simples.
- **Parquet:** formato de tabela compactado, organizado por colunas.
- **SQL:** linguagem para consultar dados.
- **Benchmark:** teste comparativo de desempenho.
- **Memória:** espaço de trabalho temporário do computador.
- **MiB:** unidade de memória, cerca de um milhão de bytes.
- **Processo:** um programa em execução.
- **Aquecimento:** rodada inicial que não conta.
