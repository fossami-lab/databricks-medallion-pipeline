import dlt
from pyspark.sql.functions import *

@dlt.table(name="gold_top_clientes")
def top_clientes():

    kpi = dlt.read("gold_cliente_kpi")

    return kpi.orderBy(col("faturamento_total").desc()).limit(10)