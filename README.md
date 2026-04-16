# databricks-medallion-pipeline
# Pipeline de Dados com Arquitetura Medalhão — Databricks

Pipeline de ingestão e transformação de dados desenvolvido no Databricks, 
utilizando arquitetura medalhão completa (Bronze, Silver, Gold) com Delta Lake 
e Delta Live Tables.

## Objetivo
Demonstrar a construção de um pipeline de dados moderno end-to-end, desde a 
ingestão de dados brutos até a disponibilização para consumo analítico via SQL.

## Arquitetura

| Camada | Descrição |
|--------|-----------|
| **Bronze** | Ingestão raw do CSV sem transformações |
| **Silver** | Limpeza, padronização e transformações com PySpark |
| **Gold**   | Dados agregados e prontos para consumo via SQL |

## Stack
- Python
- PySpark
- SQL
- Delta Lake
- Delta Live Tables
- Databricks
