from pathlib import Path

import pandas as pd
from sqlalchemy import Engine, text

from saphana_conn import normalizar_identificador

TABELA_GEOEX_PADRAO = "SIS_GEX_PROJETOARQUIVOS_A006"

ARQUIVOS_GEOEX: tuple[tuple[str, str], ...] = (
    ("ProjetosArquivosEmCurso.csv", "EM_CURSO"),
    ("ProjetosArquivosNaoContratados.csv", "NAO_CONTRATADOS"),
    ("ProjetosArquivosExercicioAnterio.csv", "EXERCICIO_ANTERIOR"),
)

_COLUNAS_CSV: tuple[str, ...] = (
    "NotaObra",
    "ProjetoText",
    "Titulo",
    "A006",
    "A006_PrimeiraData",
    "A006_UltimaData",
    "A006_UltimoUsuario",
    "A006_DWG",
    "A006_PDF",
    "A006_IMG",
    "A022",
    "A022_PrimeiraData",
    "A022_UltimaData",
    "A022_UltimoUsuario",
    "A022_DWG",
    "A022_PDF",
    "A022_IMG",
)

_COLUNAS_DATA: tuple[str, ...] = (
    "A006_PRIMEIRADATA",
    "A006_ULTIMADATA",
    "A022_PRIMEIRADATA",
    "A022_ULTIMADATA",
)

_COLUNAS_FINAIS: list[str] = [
    "PROJETOTEXT",
    "NOTAOBRA",
    "TITULO",
    "A006",
    "A006_PRIMEIRADATA",
    "A006_ULTIMADATA",
    "A006_ULTIMOUSUARIO",
    "A006_DWG",
    "A006_PDF",
    "A006_IMG",
    "JOB_FONTE",
    "A022",
    "A022_PRIMEIRADATA",
    "A022_ULTIMADATA",
    "A022_ULTIMOUSUARIO",
    "A022_DWG",
    "A022_PDF",
    "A022_IMG",
]

def _validar_arquivos_geoex(diretorio: Path) -> list[tuple[Path, str]]:
    arquivos: list[tuple[Path, str]] = []
    for nome_arquivo, job_fonte in ARQUIVOS_GEOEX:
        caminho = diretorio / nome_arquivo
        if not caminho.is_file():
            raise FileNotFoundError(f"Arquivo Geoex ausente: {caminho}")
        if caminho.stat().st_size == 0:
            raise ValueError(f"Arquivo Geoex vazio (0 bytes): {caminho}")
        arquivos.append((caminho, job_fonte))
    return arquivos


def _ler_e_tratar_csv_geoex(csv_path: Path, job_fonte: str) -> pd.DataFrame:
    df = pd.read_csv(
        csv_path,
        sep=";",
        encoding="latin-1",
        usecols=list(_COLUNAS_CSV),
    )
    df.columns = [col.upper() for col in df.columns]
    df["NOTAOBRA"] = df["NOTAOBRA"].fillna("").astype(str).str.removesuffix(".0")
    for coluna_data in _COLUNAS_DATA:
        df[coluna_data] = pd.to_datetime(df[coluna_data], format="%d/%m/%Y %H:%M:%S")
    df["JOB_FONTE"] = job_fonte
    return df


def carregar_geoex_para_banco(
    pasta_geoex: str | Path,
    engine: Engine,
    schema: str,
    tabela: str = TABELA_GEOEX_PADRAO,
) -> int:
    """Lê os CSVs do Geoex, substitui ``schema.tabela`` em transação única e retorna o total inserido."""
    schema_norm = normalizar_identificador(schema, "schema")
    tabela_norm = normalizar_identificador(tabela, "tabela")
    diretorio = Path(pasta_geoex)
    arquivos_validados = _validar_arquivos_geoex(diretorio)

    frames = [
        _ler_e_tratar_csv_geoex(caminho, job_fonte)
        for caminho, job_fonte in arquivos_validados
    ]
    df_projetos_arquivos = pd.concat(frames, ignore_index=True)[_COLUNAS_FINAIS]
    if df_projetos_arquivos.empty:
        raise ValueError("Nenhum registro encontrado nos CSVs do Geoex; tabela preservada.")

    with engine.begin() as conn:
        conn.execute(text(f'DELETE FROM "{schema_norm}"."{tabela_norm}"'))
        df_projetos_arquivos.to_sql(
            name=tabela_norm.lower(),
            schema=schema_norm,
            con=conn,
            if_exists="append",
            index=False,
        )

    return len(df_projetos_arquivos)
