import dlt
from pyspark.sql.functions import *

@dlt.table(name="gold_cliente_kpi")
def cliente_kpi():

    clientes = dlt.read("slv_cliente")
    notas = dlt.read("slv_nota_fiscal")

    df = clientes.alias("c").join(
        notas.alias("n"),
        col("c.cpf") == col("n.cpf"),
        "inner"
    )

    return df.groupBy("c.cpf", "c.nome").agg(
        sum("n.valor_total").alias("faturamento_total"),
        count("n.numero_nf").alias("qtd_notas"),
        avg("n.valor_total").alias("ticket_medio"),
        min("n.data_venda").alias("primeira_compra"),
        max("n.data_venda").alias("ultima_compra")
    )

@dlt.table(name="gold_faturamento_diario")
def faturamento_diario():

    notas = dlt.read("slv_nota_fiscal")

    return notas.groupBy("data_venda").agg(
        sum("valor_total").alias("faturamento_dia"),
        count("numero_nf").alias("qtd_notas")
    )
