# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "7eaed4b6-4acf-4a00-9c7e-c579b8cdc6be",
# META       "default_lakehouse_name": "db_pad_pp",
# META       "default_lakehouse_workspace_id": "f098a06c-c225-4dd6-a297-456480c4f634",
# META       "known_lakehouses": [
# META         {
# META           "id": "7eaed4b6-4acf-4a00-9c7e-c579b8cdc6be"
# META         },
# META         {
# META           "id": "c842c43c-7ad5-4317-a903-a0fc2acb0d98"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "b0d1571f-3011-a488-43fb-8c77649b4c5a",
# META       "known_warehouses": [
# META         {
# META           "id": "b0d1571f-3011-a488-43fb-8c77649b4c5a",
# META           "type": "Datawarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import functools

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def filtro_padrao(df, ppa, ativo):
    if 'PPA' in df.columns:
        df = df.filter(df.PPA == ppa).drop('PPA')
    if ativo and 'ATIVO' in df.columns:
        df = df.filter(df.ATIVO == True).drop('ATIVO')
    return df

def etl_padrao(df):
    df = df.toDF(*[c.lower() for c in df.columns])
    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def extract_and_load(input_datalake, output_datalake, ppa, ativo, schema, input_table_name, output_table_name=None):
    target_table_name = input_table_name if output_table_name is None else output_table_name
    def inner(function):
        @functools.wraps(function)
        def wrapper(*args, **kwargs):
            print(f'Executando {input_datalake}.{schema}.{input_table_name}')
            df = spark.read.table(f'{input_datalake}.{schema}.{input_table_name}')
            df = filtro_padrao(df, ppa, ativo)
            df = etl_padrao(df)
            df = function(df)
            output_schema = 'dbo'
            df.write.option('overwriteSchema', 'true').saveAsTable(f'{output_datalake}.{output_schema}.{target_table_name}', mode='overwrite')
            print(f'Gravado em {output_datalake}.{output_schema}.{target_table_name}')
        return wrapper
    return inner

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

ano_inicial = 2024
ano_final = 2027
default_input_lakehouse = 'db_pad_pp'
el = functools.partial(
    extract_and_load,
    input_datalake=default_input_lakehouse,
    output_datalake='pad_pp_modelo_semantico',
    ppa=f'{ano_inicial}-{ano_final}',
    ativo=True)

@el(schema='epa_por_ppa', input_table_name='orgao')
def etl_orgao(df):
    return df

@el(schema='epa_por_ppa', input_table_name='programa')
def etl_programa(df):
    return df

@el(schema='epa_por_ppa', input_table_name='vinculo_programa')
def etl_vinculo_programa(df):
    return df

@el(schema='epa_por_ppa', input_table_name='produto')
def etl_produto(df):
    return df

@el(schema='epa_por_ppa', input_table_name='acao')
def etl_acao(df):
    return df

@el(schema='epa_por_ppa', input_table_name='vinculo_acao')
def etl_vinculo_acao(df):
    return df

@el(schema='epa_por_ppa', input_table_name='indicador')
def etl_indicador(df):
    return df

@el(schema='epa_por_ppa', input_table_name='politica_publica')
def etl_politica_publica(df):
    return df

@el(schema='epa_por_ppa', input_table_name='vinculo_politica_publica')
def etl_vinculo_politica_publica(df):
    return df

@el(schema='epa_por_ppa', input_table_name='objetivo_estrategico')
def etl_objetivo_estrategico(df):
    return df

@el(schema='epa_por_ppa', input_table_name='vinculo_objetivo_estrategico')
def etl_vinculo_objetivo_estrategico(df):
    return df

@el(schema='epa_por_ppa', input_table_name='beneficiario')
def etl_beneficiario(df):
    return df

@el(schema='epa_por_ppa', input_table_name='vinculo_beneficiario')
def etl_vinculo_beneficiario(df):
    return df

@el(schema='epa_por_ppa', input_table_name='data_de_atualizacao')
def etl_data_de_atualizacao(df):
    return df

@el(schema='epa_por_ano', input_table_name='categoria_economica')
def etl_categoria_economica(df):
    return df

@el(schema='epa_por_ano', input_table_name='elemento_de_despesa')
def etl_elemento_de_despesa(df):
    return df

@el(schema='epa_por_ano', input_table_name='natureza_de_despesa', output_table_name='grupo_de_despesa')
def etl_grupo_de_despesa(df):
    return df

@el(input_datalake='tabelas_externas', schema='dbo', input_table_name='ods')
def etl_ods(df):
    return df

@el(schema='epa_por_ppa', input_table_name='ods', output_table_name='ods_pad_pp')
def etl_ods_pad_pp(df):
    return df

@el(schema='epa_por_ppa', input_table_name='meta_ods')
def etl_meta_ods(df):
    return df

@el(schema='epa_por_ppa', input_table_name='vinculo_ods')
def etl_vinculo_ods(df):
    return df

@el(schema='epa_por_ppa', input_table_name='unidade_orcamentaria', ativo=False)
def etl_unidade_orcamentaria(df):
    return df

@el(schema='epa_por_ppa', input_table_name='apuracao_mensal_indicador')
def etl_apuracao_mensal_indicador(df):
    return df

@el(schema='epa_por_ppa', input_table_name='apuracao_anual_indicador')
def etl_apuracao_anual_indicador(df):
    return df

@el(schema='epa_por_ppa', input_table_name='apuracao_anual_acao')
def etl_apuracao_anual_acao(df):
    return df
    
@el(schema='epa_por_ppa', input_table_name='apuracao_mensal_acao')
def etl_apuracao_mensal_acao(df):
    cols_part = ['codigo_acao', 'codigo_orgao', 'codigo_programa', 'codigo_indicador']

    df_dados_adicionais = spark.read.table(f'{default_input_lakehouse}.epa_por_ppa.apuracao_anual_acao')
    df_dados_adicionais = filtro_padrao(df_dados_adicionais, f'{ano_inicial}-{ano_final}', ativo=False)
    df_dados_adicionais = df_dados_adicionais.select(
        *[F.col(c) for c in cols_part], F.col('forma_de_totalizacao_anual'), F.col('meta'), F.col('ano')
    )

    df = df.join(df_dados_adicionais, on=[*cols_part, 'ano'], how='inner')

    window_spec = Window.partitionBy(*cols_part, 'ano').orderBy('mes')
    shifted_dotacao = F.lag('dotacao_atual', 1, 0).over(window_spec)
    shifted_liquidacao = F.lag('liquidado_acumulado', 1, 0).over(window_spec)

    mes = F.col('mes')

    df = (
        df.withColumn(
            'liquidacao_esperada_mes',
            F.when(mes == 1, F.col('dotacao_inicial') / 12)
         .otherwise((shifted_dotacao - shifted_liquidacao) / (12 - mes + 1))
    )
    .withColumn(
        'liquidacao_esperada_ano',
        F.when(mes == 1, F.col('liquidacao_esperada_mes'))
         .otherwise(shifted_dotacao * mes / 12)
    )
    .orderBy(*cols_part, 'ano', 'mes'))

 
    w_ppa = (
        Window.partitionBy(*cols_part)
        .orderBy('ano')
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )

    df_ = (
        df.groupBy(*cols_part, 'ano')
        .agg(
            F.coalesce(
                F.max_by('liquidacao_esperada_ano', 'mes'),
                F.lit(0)
            ).alias('liquidacao_esperada_ano')
        )
        .withColumn('tmp_liq_esp_ppa', F.sum('liquidacao_esperada_ano').over(w_ppa))
        .withColumn('ano', F.col('ano') + 1)
        .drop('liquidacao_esperada_ano')
    )

    df = (
        df.join(df_, on=[*cols_part, 'ano'], how='left')
        .withColumn(
            'liquidacao_esperada_ppa',
            F.coalesce(F.col('tmp_liq_esp_ppa'), F.lit(0))
            + F.coalesce(F.col('liquidacao_esperada_ano'), F.lit(0))
        )
    )

    df = df.withColumn(
            'custo_anual_unitario_inicial_esperado_no_ano',
            F.col('dotacao_inicial')
            / F.when(F.col('meta') != 0, F.col('meta'))
    )
    df = df.withColumn(
        'custo_anual_unitario_apurado_no_ano',
        F.col('liquidado_acumulado_sigeo')
        / (
            F.col('valor_apurado_acumulado')
            - F.when(F.col('forma_de_totalizacao_anual') == 'Mensal', 12 / mes)
               .otherwise(1)
        )
    )
    df = df.withColumn(
        'custo_anual_unitario_esperado_no_ano',
        F.col('liquidacao_esperada_ano')
        / F.when(F.col('meta') != 0, F.col('meta'))
    )

    return df

@el(schema='epa_por_ppa', input_table_name='apuracao_anual_acao')
def etl_apuracao_anual_acao(df):
    return df

@el(schema='epa_por_ano', input_table_name='sigeo')
def etl_sigeo(df):
    df = df.filter(F.col('ano').between(ano_inicial, ano_final))

    window_spec = Window.partitionBy('codigo_acao', 'codigo_orgao', 'codigo_programa', 'codigo_uo', 'ano').orderBy('mes')
    shifted_dotacao = F.lag('dotacao_atual', 1, 0).over(window_spec)
    shifted_liquidacao = F.lag('liquidado_acumulado', 1, 0).over(window_spec)

    mes = F.col('mes')

    df = (
        df.withColumn(
            'liquidacao_esperada_mes',
            F.when(mes == 1, F.col('dotacao_inicial') / 12)
         .otherwise((shifted_dotacao - shifted_liquidacao) / (12 - mes + 1))
    )
    .withColumn(
        'liquidacao_esperada_ano',
        F.when(mes == 1, F.col('liquidacao_esperada_mes'))
         .otherwise(shifted_dotacao * mes / 12)
    )
    .orderBy('codigo_acao', 'codigo_orgao', 'codigo_programa', 'codigo_uo', 'ano', 'mes'))

    return df

@el(schema='epa_por_ano', input_table_name='vinculo_acao', output_table_name='vinculo_acao_ano')
def etl_vinculo_acao_ano(df):
    df = df.filter(F.col('ano').between(ano_inicial, ano_final))
    return df


@el(schema='epa_por_ano', input_table_name='meta_indicador')
def etl_meta_indicador(df):
    df = df.filter(F.col('ano').between(ano_inicial, ano_final))
    df = df.filter(F.col('fase') != 'Monitoramento')
    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def main():
    etl_orgao()                        # OK
    etl_unidade_orcamentaria()         # OK
    etl_programa()                     # OK
    etl_vinculo_programa()             # OK
    etl_acao()                         # OK
    etl_vinculo_acao()                 # OK
    etl_produto()                      # OK
    etl_indicador()                    # OK
    etl_meta_indicador()               # OK

    etl_politica_publica()             # OK
    etl_vinculo_politica_publica()     # OK
    etl_objetivo_estrategico()         # OK
    etl_vinculo_objetivo_estrategico() # OK

    etl_beneficiario()                 # OK
    etl_vinculo_beneficiario()         # OK
    etl_ods()                          # OK
    etl_vinculo_ods()                  # OK
    etl_meta_ods()                     # OK   
    etl_ods_pad_pp()                   # OK

    etl_categoria_economica()          # OK
    etl_elemento_de_despesa()          # OK
    etl_grupo_de_despesa()             # OK

    etl_apuracao_mensal_indicador()    # OK
    etl_apuracao_anual_indicador()     # OK
    etl_apuracao_mensal_acao()         # OK
    etl_apuracao_anual_acao()          # OK

    etl_sigeo()                        # OK
    etl_vinculo_acao_ano()             # OK

    etl_data_de_atualizacao()          # OK

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

main()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
