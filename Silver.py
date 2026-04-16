import dlt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

@dlt.view
def clientes_base():
    return dlt.read("clientes")

# Tabela válida
@dlt.table(name="slv_cliente")
def clientes_validos():
    df = dlt.read("clientes_base")

    df = df.withColumn("row_num", row_number().over(Window.partitionBy("cpf").orderBy("cpf")))

    return df.filter(
        (col("cpf").isNotNull()) &
        (col("nome").isNotNull()) &
        (col("data_nascimento").isNotNull()) &
        (col("row_num") == 1)
    )

# Tabela inconsistência
@dlt.table(name="slv_cliente_inc")
def clientes_invalidos():
    df = dlt.read("clientes_base")

    df = df.withColumn("row_num", row_number().over(Window.partitionBy("cpf").orderBy("cpf")))

    return df.withColumn(
        "inconsistencia",
        when(col("cpf").isNull(), "CPF Nulos")
        .when(col("nome").isNull(), "Nome do Cliente")
        .when(col("data_nascimento").isNull(), "Data de Nascimento")
        .when(col("row_num") > 1, "CPF Duplicados")
    ).filter(col("inconsistencia").isNotNull())