from pathlib import Path

import pytest
from sqlalchemy import create_engine, event, text

import geoex_loader


CSV_HEADER = (
    "NotaObra;ProjetoText;Titulo;"
    "A006;A006_PrimeiraData;A006_UltimaData;A006_UltimoUsuario;A006_DWG;A006_PDF;A006_IMG;"
    "A022;A022_PrimeiraData;A022_UltimaData;A022_UltimoUsuario;A022_DWG;A022_PDF;A022_IMG\n"
)


def _criar_engine_geoex(schema: str):
    engine = create_engine("sqlite:///:memory:")

    @event.listens_for(engine, "connect")
    def attach_schema(dbapi_conn, _):
        cursor = dbapi_conn.cursor()
        cursor.execute(f'ATTACH DATABASE ":memory:" AS "{schema}"')
        cursor.close()

    with engine.begin() as conn:
        conn.execute(
            text(
                f"""
                CREATE TABLE "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006" (
                    "PROJETOTEXT" TEXT,
                    "NOTAOBRA" TEXT,
                    "TITULO" TEXT,
                    "A006" INTEGER,
                    "A006_PRIMEIRADATA" TIMESTAMP,
                    "A006_ULTIMADATA" TIMESTAMP,
                    "A006_ULTIMOUSUARIO" TEXT,
                    "A006_DWG" INTEGER,
                    "A006_PDF" INTEGER,
                    "A006_IMG" INTEGER,
                    "JOB_FONTE" TEXT,
                    "A022" INTEGER,
                    "A022_PRIMEIRADATA" TIMESTAMP,
                    "A022_ULTIMADATA" TIMESTAMP,
                    "A022_ULTIMOUSUARIO" TEXT,
                    "A022_DWG" INTEGER,
                    "A022_PDF" INTEGER,
                    "A022_IMG" INTEGER
                )
                """
            )
        )
    return engine


def _escrever_csv_geoex(caminho: Path, linhas: list[str]) -> None:
    conteudo = CSV_HEADER + "".join(linhas)
    caminho.write_text(conteudo, encoding="latin-1")


def test_carrega_tres_csvs_substitui_tabela_e_normaliza_campos(tmp_path: Path):
    schema = "DEV_SCHEMA"
    engine = _criar_engine_geoex(schema)
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"""
                    INSERT INTO "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006" ("NOTAOBRA", "JOB_FONTE")
                    VALUES ('99999', 'ANTIGO')
                    """
                )
            )

        _escrever_csv_geoex(
            tmp_path / "ProjetosArquivosEmCurso.csv",
            [
                "12345.0;PRJ-1;Obra Ção;1;03/01/2022 10:54:00;15/06/2026 14:30:00;U100;2;1;0;0;;; ;0;0;0\n"
            ],
        )
        _escrever_csv_geoex(
            tmp_path / "ProjetosArquivosNaoContratados.csv",
            [
                "1000;PRJ-2;Obra 2;1;01/02/2023 08:00:00;;U200;0;0;0;1;05/03/2023 09:15:00;06/03/2023 11:00:00;U201;1;0;0\n"
            ],
        )
        _escrever_csv_geoex(
            tmp_path / "ProjetosArquivosExercicioAnterio.csv",
            [],
        )

        total = geoex_loader.carregar_geoex_para_banco(
            pasta_geoex=tmp_path,
            engine=engine,
            schema="dev_schema",
        )

        assert total == 2
        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"""
                    SELECT "NOTAOBRA", "JOB_FONTE", "A006_ULTIMADATA", "A006_DWG", "TITULO"
                    FROM "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006"
                    ORDER BY "NOTAOBRA"
                    """
                )
            ).fetchall()

        assert rows == [
            ("1000", "NAO_CONTRATADOS", None, 0, "Obra 2"),
            ("12345", "EM_CURSO", "2026-06-15 14:30:00.000000", 2, "Obra Ção"),
        ]
    finally:
        engine.dispose()


def test_aborta_e_preserva_tabela_quando_arquivo_ausente(tmp_path: Path):
    schema = "DEV_SCHEMA"
    engine = _criar_engine_geoex(schema)
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"""
                    INSERT INTO "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006" ("NOTAOBRA", "JOB_FONTE")
                    VALUES ('88888', 'EXISTENTE')
                    """
                )
            )

        _escrever_csv_geoex(
            tmp_path / "ProjetosArquivosEmCurso.csv",
            ["12345;PRJ-1;Obra 1;1;03/01/2022 10:54:00;;U100;1;0;0;0;;; ;0;0;0\n"],
        )
        _escrever_csv_geoex(tmp_path / "ProjetosArquivosNaoContratados.csv", [])

        with pytest.raises(FileNotFoundError, match="ProjetosArquivosExercicioAnterio.csv"):
            geoex_loader.carregar_geoex_para_banco(
                pasta_geoex=tmp_path,
                engine=engine,
                schema=schema,
            )

        with engine.connect() as conn:
            rows = conn.execute(
                text(f'SELECT "NOTAOBRA", "JOB_FONTE" FROM "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006"')
            ).fetchall()
        assert rows == [("88888", "EXISTENTE")]
    finally:
        engine.dispose()


def test_aborta_e_preserva_tabela_quando_arquivo_tem_zero_bytes(tmp_path: Path):
    schema = "DEV_SCHEMA"
    engine = _criar_engine_geoex(schema)
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"""
                    INSERT INTO "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006" ("NOTAOBRA", "JOB_FONTE")
                    VALUES ('88888', 'EXISTENTE')
                    """
                )
            )

        _escrever_csv_geoex(
            tmp_path / "ProjetosArquivosEmCurso.csv",
            ["12345;PRJ-1;Obra 1;1;03/01/2022 10:54:00;;U100;1;0;0;0;;; ;0;0;0\n"],
        )
        (tmp_path / "ProjetosArquivosNaoContratados.csv").write_bytes(b"")
        _escrever_csv_geoex(tmp_path / "ProjetosArquivosExercicioAnterio.csv", [])

        with pytest.raises(ValueError, match="vazio"):
            geoex_loader.carregar_geoex_para_banco(
                pasta_geoex=tmp_path,
                engine=engine,
                schema=schema,
            )

        with engine.connect() as conn:
            rows = conn.execute(
                text(f'SELECT "NOTAOBRA", "JOB_FONTE" FROM "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006"')
            ).fetchall()
        assert rows == [("88888", "EXISTENTE")]
    finally:
        engine.dispose()


def test_aborta_e_preserva_tabela_quando_csvs_combinados_estao_vazios(tmp_path: Path):
    schema = "DEV_SCHEMA"
    engine = _criar_engine_geoex(schema)
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"""
                    INSERT INTO "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006" ("NOTAOBRA", "JOB_FONTE")
                    VALUES ('88888', 'EXISTENTE')
                    """
                )
            )

        _escrever_csv_geoex(tmp_path / "ProjetosArquivosEmCurso.csv", [])
        _escrever_csv_geoex(tmp_path / "ProjetosArquivosNaoContratados.csv", [])
        _escrever_csv_geoex(tmp_path / "ProjetosArquivosExercicioAnterio.csv", [])

        with pytest.raises(ValueError, match="Nenhum registro"):
            geoex_loader.carregar_geoex_para_banco(
                pasta_geoex=tmp_path,
                engine=engine,
                schema=schema,
            )

        with engine.connect() as conn:
            rows = conn.execute(
                text(f'SELECT "NOTAOBRA", "JOB_FONTE" FROM "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006"')
            ).fetchall()
        assert rows == [("88888", "EXISTENTE")]
    finally:
        engine.dispose()


def test_faz_rollback_preservando_dados_se_insercao_falhar(tmp_path: Path):
    schema = "DEV_SCHEMA"
    engine = _criar_engine_geoex(schema)
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"""
                    INSERT INTO "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006" ("NOTAOBRA", "JOB_FONTE")
                    VALUES ('88888', 'EXISTENTE')
                    """
                )
            )
            conn.execute(
                text(
                    f"""
                    CREATE TRIGGER "{schema}"."TRG_ABORT_INSERT"
                    BEFORE INSERT ON "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006"
                    BEGIN
                        SELECT RAISE(ABORT, 'falha simulada no append');
                    END;
                    """
                )
            )

        _escrever_csv_geoex(
            tmp_path / "ProjetosArquivosEmCurso.csv",
            ["12345;PRJ-1;Obra 1;1;03/01/2022 10:54:00;;U100;1;0;0;0;;; ;0;0;0\n"],
        )
        _escrever_csv_geoex(tmp_path / "ProjetosArquivosNaoContratados.csv", [])
        _escrever_csv_geoex(tmp_path / "ProjetosArquivosExercicioAnterio.csv", [])

        with pytest.raises(Exception, match="falha simulada no append"):
            geoex_loader.carregar_geoex_para_banco(
                pasta_geoex=tmp_path,
                engine=engine,
                schema=schema,
            )

        with engine.connect() as conn:
            rows = conn.execute(
                text(f'SELECT "NOTAOBRA", "JOB_FONTE" FROM "{schema}"."SIS_GEX_PROJETOARQUIVOS_A006"')
            ).fetchall()
        assert rows == [("88888", "EXISTENTE")]
    finally:
        engine.dispose()



