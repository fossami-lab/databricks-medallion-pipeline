import dlt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

@dlt.view
def notas_base():
    return dlt.read("nota_fiscal")

@dlt.table(name="slv_nota_fiscal")
def notas_validas():
    df = dlt.read("notas_base")

    df = df.withColumn(
        "row_num",
        row_number().over(Window.partitionBy("numero_nf").orderBy("numero_nf"))
    )

    return df.filter(
        (col("numero_nf").isNotNull()) &
        (col("data_venda").isNotNull()) &
        (col("valor_total").isNotNull()) &
        (col("valor_total") > 0) &
        (col("cpf").isNotNull()) &
        (col("row_num") == 1)
    )

@dlt.table(name="slv_nota_fiscal_inc")
def notas_invalidas():
    df = dlt.read("notas_base")

    df = df.withColumn(
        "row_num",
        row_number().over(Window.partitionBy("numero_nf").orderBy("numero_nf"))
    )

    return df.withColumn(
        "inconsistencia",
        when(col("numero_nf").isNull(), "Numero da Nota Fiscal Nulos")
        .when(col("data_venda").isNull(), "Data da Venda Nula")
        .when(col("valor_total").isNull(), "Valor Total Nulo")
        .when(col("valor_total") <= 0, "Valor Total Invalido")
        .when(col("cpf").isNull(), "CPF do Cliente Nula")
        .when(col("row_num") > 1, "Numero da Nota Fiscal Duplicados")
    ).filter(col("inconsistencia").isNotNull())