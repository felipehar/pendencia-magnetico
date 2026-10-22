import pandas as pd
from saphana_conn import conecta_engine_banco_hana
from sqlalchemy import text
import os
from prefect import flow, task
from prefect.variables import Variable


@task(name='carregar_no_banco')
def carregar_no_banco(df: pd.DataFrame, schema: str, tabela: str, modo_carga: str):
    """Carrega o DataFrame no banco de dados"""
    engine_hana, sap_hana_schema = conecta_engine_banco_hana()

    if modo_carga == 'replace':
        with engine_hana.connect() as conn:
            conn.execute(text(f'delete from {schema}.{tabela};'))
            conn.commit()

    df.to_sql(
        name=tabela.lower(),
        schema=schema.upper(),
        con=engine_hana,
        if_exists="append",
        index=False,
    )
    print(f"Dados carregados na tabela {tabela} com sucesso")

@task
def replace_table_from_view(view, tabela, schema='U621267'):
    engine_hana, _ = conecta_engine_banco_hana()

    with engine_hana.connect() as conn:
        # Check if table exists
        check_query = text(f"""
            SELECT COUNT(*) AS CNT FROM TABLES 
            WHERE TABLE_NAME = '{tabela}' AND SCHEMA_NAME = '{schema}'
        """)
        result = conn.execute(check_query).scalar()
        
        if result > 0:
            conn.execute(text(f'DROP TABLE "{schema}"."{tabela}"'))

        create_table_query = f'CREATE COLUMN TABLE {schema}.{tabela} AS (SELECT * FROM {schema}.{view})'
        conn.execute(text(create_table_query))
    
@task
def tratar_projeto_arquivos(csv_path: str) -> pd.DataFrame:
    df = pd.read_csv(
                            csv_path,
                            sep=';',
                            encoding='latin-1',
                            usecols=[
                                    'NotaObra', 'ProjetoText', 'Titulo',
                                    'A006', 'A006_PrimeiraData', 'A006_UltimaData', 'A006_UltimoUsuario', 'A006_DWG', 'A006_PDF', 'A006_IMG',
                                    'A022', 'A022_PrimeiraData', 'A022_UltimaData', 'A022_UltimoUsuario', 'A022_DWG', 'A022_PDF', 'A022_IMG',
                                ])
    df.columns = [col.upper() for col in df.columns]
    df['NOTAOBRA'] = df['NOTAOBRA'].astype(str).str.replace('.0', '')
    df['A006_PRIMEIRADATA'] = pd.to_datetime(df['A006_PRIMEIRADATA'], format='%d/%m/%Y %H:%M:%S')  #03/01/2022 10:54:00
    df['A006_ULTIMADATA'] = pd.to_datetime(df['A006_ULTIMADATA'], format='%d/%m/%Y %H:%M:%S')  #03/01/2022 10:54:00
    df['A022_PRIMEIRADATA'] = pd.to_datetime(df['A022_PRIMEIRADATA'], format='%d/%m/%Y %H:%M:%S')  #03/01/2022 10:54:00
    df['A022_ULTIMADATA'] = pd.to_datetime(df['A022_ULTIMADATA'], format='%d/%m/%Y %H:%M:%S')  #03/01/2022 10:54:00
    return df

@task(name='carregar_projeto_arquivos_no_banco')
def carregar_projeto_arquivos_no_banco():
    variable_cartao_projetista = Variable.get('pendencia-magnetico')
    pasta_extracao_geoex = variable_cartao_projetista.get('pasta_extracao_geoex')
    user = os.getlogin() if os.getlogin().lower().startswith('u') else 'u354074'
    pasta_geoex = f'C:\\Users\\{user}{pasta_extracao_geoex}'
    arq_em_curso = f'{pasta_geoex}ProjetosArquivosEmCurso.csv'
    df_em_curso = tratar_projeto_arquivos(arq_em_curso)
    df_em_curso['JOB_FONTE'] = 'EM_CURSO'

    arq_nao_contratados = f'{pasta_geoex}ProjetosArquivosNaoContratados.csv'
    df_nao_contratados = tratar_projeto_arquivos(arq_nao_contratados)
    df_nao_contratados['JOB_FONTE'] = 'NAO_CONTRATADOS'

    arq_exerc_anterior = f'{pasta_geoex}ProjetosArquivosExercicioAnterio.csv'
    df_exerc_anterior = tratar_projeto_arquivos(arq_exerc_anterior)
    df_exerc_anterior['JOB_FONTE'] = 'EXERCICIO_ANTERIOR'

    df_projetos_arquivos = pd.concat([df_em_curso, df_nao_contratados, df_exerc_anterior])
    df_projetos_arquivos = df_projetos_arquivos[['PROJETOTEXT',
        'NOTAOBRA',
        'TITULO',
        'A006',
        'A006_PRIMEIRADATA',
        'A006_ULTIMADATA',
        'A006_ULTIMOUSUARIO',
        'A006_DWG',
        'A006_PDF',
        'A006_IMG',
        'JOB_FONTE',
        'A022',
        'A022_PRIMEIRADATA',
        'A022_ULTIMADATA',
        'A022_ULTIMOUSUARIO',
        'A022_DWG',
        'A022_PDF',
        'A022_IMG']]
    carregar_no_banco(df_projetos_arquivos, schema='U621267', tabela='SIS_GEX_PROJETOARQUIVOS_A006', modo_carga='replace')

@flow(name='prd_cpr_atualizar_pendencias_magneticos')
def main():
    carregar_projeto_arquivos_no_banco()
    replace_table_from_view('PRD_INS_ELB_NOTAS_PENDENCIAS_MAGNETICO_VW', 'PRD_INS_ELB_NOTAS_PENDENCIAS_MAGNETICO', schema='U621267')