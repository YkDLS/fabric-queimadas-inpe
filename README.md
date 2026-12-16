# Focos de queimadas no Brasil (2025) com Microsoft Fabric

Estudo em um projeto de ponta a ponta no Microsoft Fabric: dados abertos do INPE entram em um Lakehouse, um notebook em PySpark faz o tratamento e um relatório no Power BI mostra onde e quando o fogo mais aparece.

## Fonte dos dados

- Programa Queimadas do INPE, dados abertos: https://data.inpe.br/queimadas/dados-abertos/
- Arquivo anual de focos de 2025, pasta `Brasil_sat_ref` (Brasil inteiro, satélite de referência), em CSV
- Cerca de 136 mil focos no ano

## Fluxo

1. **Ingestão:** o CSV é enviado para a pasta Files do Lakehouse `lh_queimadas_brasil` e carregado como a tabela `focos2025`.
2. **Tratamento (notebook PySpark):**
   - remove a coluna `id_bdq`, que não ajuda na análise
   - renomeia colunas para nomes claros (`id_foco`, `latitude`, `longitude`, `data_passagem`)
   - cria `mes` (ano-mês), `mes_num` e `mes_nome` (nome do mês em português)
   - grava o resultado na tabela `focos_tratado`
3. **Modelo semântico:** `sm_queimadas`, com `mes_nome` ordenado por `mes_num`.
4. **Relatório no Power BI:** `rel_queimadas`.

## O relatório

- Card com o total de focos do ano
- Card com o mês de pico (outubro, com 28.678 focos)
- Gráfico de colunas com focos por mês, de janeiro a dezembro
- Gráfico de barras com os 10 estados com mais focos
- Mapa dos focos por latitude e longitude
- Filtros por estado e por bioma, que atualizam todos os visuais

## Prints

![Relatório](prints/relatorio.png)

## O que aprendi

- Ao sobrescrever uma tabela Delta com colunas novas, é preciso usar `overwriteSchema`.
- Um modelo semântico lê direto do Lakehouse: colunas calculadas em DAX não funcionam, então o tratamento vai para o notebook.
- Um mapa com mais de 100 mil pontos é o visual mais lento do relatório. O Performance Analyzer mostrou cerca de 3,5 s para o mapa contra cerca de 250 ms dos demais.
- Utilização de DataLake dentro do Fabric com dados estruturados

## Melhorias Futuras para o projeto

- Agendar a atualização automática com os arquivos mensais do INPE
- Somar outros anos para ver a evolução da série histórica
- Trocar o mapa de pontos por um mapa agrupado por estado ou município(Ajuda na latência do mapa

## Estrutura do repositório

```
.
├── notebook/
│   └── tratamento_focos.ipynb
├── prints/
│   └── relatorio.png
└── README.md
```

## Código principal do notebook

```python
from pyspark.sql import functions as F

nomes = ["janeiro", "fevereiro", "março", "abril", "maio", "junho",
         "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"]

df = spark.read.table("focos2025")

focos_tratado = (
    df.drop("id_bdq")
      .withColumnRenamed("foco_id", "id_foco")
      .withColumnRenamed("lat", "latitude")
      .withColumnRenamed("lon", "longitude")
      .withColumnRenamed("data_pas", "data_passagem")
      .withColumn("mes", F.date_format("data_passagem", "yyyy-MM"))
      .withColumn("mes_num", F.month("data_passagem"))
      .withColumn("mes_nome", F.element_at(F.array(*[F.lit(n) for n in nomes]), F.month("data_passagem")))
)

focos_tratado.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("focos_tratado")
```

## Autor

Diogo Lins dos Santos
Portfólio: https://diogo-linss.vercel.app
