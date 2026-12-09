import logging

import pytest
from sqlalchemy import create_engine, event, text

import pendencias_sync


SCHEMA = "DEV_SCHEMA"
VIEW = "PRD_INS_ELB_NOTAS_PENDENCIAS_MAGNETICO_VW"
TABELA = "PRD_INS_ELB_NOTAS_PENDENCIAS_MAGNETICO"


def _criar_engine_pendencias(schema: str = SCHEMA):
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
                    "NOTAOBRA" TEXT,
                    "A006_ULTIMADATA" TIMESTAMP,
                    "A006_DWG" INTEGER,
                    "A006_PDF" INTEGER,
                    "A006_ULTIMOUSUARIO" TEXT,
                    "A022_DWG" INTEGER
                )
                """
            )
        )
        conn.execute(
            text(
                f"""
                CREATE TABLE "{schema}"."{VIEW}" (
                    "NOTA" VARCHAR(14) NOT NULL,
                    "RESP_EMAIL" VARCHAR(150) NOT NULL,
                    "NOME" VARCHAR(100) NOT NULL,
                    "APELIDO" VARCHAR(100),
                    "STATUS" BOOLEAN,
                    "EMAIL_COORDENADOR" VARCHAR(50),
                    "NOME_COORDENADOR" VARCHAR(100),
                    "APELIDO_COORDENADOR" VARCHAR(100),
                    "DT_CONC_EMICARTA" DATE NOT NULL,
                    "DT_CRIA_NOTA" DATE,
                    "PARCEIRO" INTEGER,
                    "NOME_PARCEIRO" NVARCHAR(100),
                    "GRUPO_CODE" NVARCHAR(20) NOT NULL,
                    "ID_CENTRO" INTEGER,
                    "CENTRO_PLANEJAMENTO" BOOLEAN NOT NULL,
                    "EMICARTA_COUNT" BIGINT,
                    "STATUS_CUSTO" VARCHAR(18) NOT NULL,
                    "TITULO" NVARCHAR(1028),
                    "A006_DWG" INTEGER NOT NULL,
                    "A006_PDF" INTEGER,
                    "A006_ULTIMOUSUARIO" NVARCHAR(1028),
                    "A022_DWG" INTEGER
                )
                """
            )
        )
        conn.execute(
            text(
                f"""
                CREATE TABLE "{schema}"."{TABELA}" (
                    "ID" INTEGER PRIMARY KEY AUTOINCREMENT,
                    "NOTA" VARCHAR(14) NOT NULL,
                    "RESP_EMAIL" VARCHAR(150) NOT NULL,
                    "NOME" VARCHAR(100) NOT NULL,
                    "APELIDO" VARCHAR(100),
                    "STATUS" BOOLEAN,
                    "EMAIL_COORDENADOR" VARCHAR(50),
                    "NOME_COORDENADOR" VARCHAR(100),
                    "APELIDO_COORDENADOR" VARCHAR(100),
                    "DT_CONC_EMICARTA" DATE NOT NULL,
                    "DT_CRIA_NOTA" DATE,
                    "PARCEIRO" INTEGER,
                    "NOME_PARCEIRO" NVARCHAR(100),
                    "GRUPO_CODE" NVARCHAR(20) NOT NULL,
                    "ID_CENTRO" INTEGER,
                    "CENTRO_PLANEJAMENTO" BOOLEAN NOT NULL,
                    "EMICARTA_COUNT" BIGINT,
                    "STATUS_CUSTO" VARCHAR(18) NOT NULL,
                    "TITULO" NVARCHAR(1028),
                    "A006_DWG" INTEGER NOT NULL,
                    "A006_PDF" INTEGER,
                    "A006_ULTIMOUSUARIO" NVARCHAR(1028),
                    "A022_DWG" INTEGER,
                    "STATUS_PENDENCIA" VARCHAR(20) DEFAULT 'ABERTA' NOT NULL
                        CHECK ("STATUS_PENDENCIA" IN ('ABERTA', 'CONCLUIDA')),
                    "CRIADO_EM" TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
                    "ATUALIZADO_EM" TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL,
                    "CONCLUIDO_EM" TIMESTAMP
                )
                """
            )
        )
    return engine


def _linha_view(nota: str, **overrides) -> dict:
    base = {
        "NOTA": nota,
        "RESP_EMAIL": f"proj.{nota}@neoenergia.com",
        "NOME": f"Projetista {nota}",
        "APELIDO": f"Proj{nota}",
        "STATUS": 1,
        "EMAIL_COORDENADOR": "coord@neoenergia.com",
        "NOME_COORDENADOR": "Coordenador",
        "APELIDO_COORDENADOR": "Coord",
        "DT_CONC_EMICARTA": "2026-05-01",
        "DT_CRIA_NOTA": "2026-04-01",
        "PARCEIRO": 10,
        "NOME_PARCEIRO": "Parceiro X",
        "GRUPO_CODE": "GRP01",
        "ID_CENTRO": 101,
        "CENTRO_PLANEJAMENTO": 1,
        "EMICARTA_COUNT": 2,
        "STATUS_CUSTO": "LIBERADO",
        "TITULO": f"Titulo {nota}",
        "A006_DWG": 0,
        "A006_PDF": 0,
        "A006_ULTIMOUSUARIO": None,
        "A022_DWG": 0,
    }
    base.update(overrides)
    return base


def _inserir_na_view(conn, linha: dict) -> None:
    colunas = ", ".join(f'"{c}"' for c in linha)
    params = ", ".join(f":{c}" for c in linha)
    conn.execute(text(f'INSERT INTO "{SCHEMA}"."{VIEW}" ({colunas}) VALUES ({params})'), linha)


def _inserir_no_geoex(
    conn,
    notaobra: str,
    a006_ultimadata: str | None = None,
    a006_dwg: int | None = 0,
    a006_pdf: int | None = 0,
    a006_ultimousuario: str | None = None,
    a022_dwg: int | None = 0,
) -> None:
    conn.execute(
        text(
            f"""
            INSERT INTO "{SCHEMA}"."SIS_GEX_PROJETOARQUIVOS_A006" (
                "NOTAOBRA", "A006_ULTIMADATA", "A006_DWG",
                "A006_PDF", "A006_ULTIMOUSUARIO", "A022_DWG"
            )
            VALUES (
                :notaobra, :a006_ultimadata, :a006_dwg,
                :a006_pdf, :a006_ultimousuario, :a022_dwg
            )
            """
        ),
        {
            "notaobra": notaobra,
            "a006_ultimadata": a006_ultimadata,
            "a006_dwg": a006_dwg,
            "a006_pdf": a006_pdf,
            "a006_ultimousuario": a006_ultimousuario,
            "a022_dwg": a022_dwg,
        },
    )


def test_insere_novas_pendencias_iniciais_como_abertas():
    engine = _criar_engine_pendencias()
    try:
        with engine.begin() as conn:
            _inserir_no_geoex(conn, "1001")
            _inserir_na_view(conn, _linha_view("1001"))
            _inserir_na_view(conn, _linha_view("1002"))

        resultado = pendencias_sync.sincronizar_pendencias(
            engine=engine,
            view=VIEW,
            tabela=TABELA,
            schema=SCHEMA,
        )

        assert resultado == pendencias_sync.ResultadoSincronizacao(
            abertas_antes=0,
            concluidas_com_data_geoex=0,
            concluidas_fallback_job=0,
            atualizadas=0,
            novas_inseridas=2,
            abertas_depois=2,
            duplicatas_removidas=0,
        )

        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"""
                    SELECT "ID", "NOTA", "STATUS_PENDENCIA", "CRIADO_EM", "ATUALIZADO_EM", "CONCLUIDO_EM"
                    FROM "{SCHEMA}"."{TABELA}"
                    ORDER BY "NOTA"
                    """
                )
            ).fetchall()

        assert len(rows) == 2
        assert rows[0][0] != rows[1][0]
        assert [r[1] for r in rows] == ["1001", "1002"]
        for row in rows:
            assert row[2] == "ABERTA"
            assert row[3] is not None
            assert row[4] is not None
            assert row[5] is None
    finally:
        engine.dispose()


def test_idempotencia_e_atualizacao_colunas_mutaveis_preserva_id_e_criado_em():
    engine = _criar_engine_pendencias()
    try:
        with engine.begin() as conn:
            _inserir_no_geoex(conn, "1001")
            _inserir_na_view(conn, _linha_view("1001"))
            _inserir_na_view(conn, _linha_view("1002"))

        primeiro = pendencias_sync.sincronizar_pendencias(
            engine=engine,
            view=VIEW,
            tabela=TABELA,
            schema=SCHEMA,
        )
        assert primeiro.novas_inseridas == 2

        with engine.begin() as conn:
            ids_originais = dict(
                conn.execute(text(f'SELECT "NOTA", "ID" FROM "{SCHEMA}"."{TABELA}"')).fetchall()
            )
            conn.execute(
                text(
                    f"""
                    UPDATE "{SCHEMA}"."{TABELA}"
                    SET "CRIADO_EM" = '2026-01-01 08:00:00',
                        "ATUALIZADO_EM" = '2026-01-01 08:00:00'
                    """
                )
            )
            conn.execute(
                text(
                    f"""
                    UPDATE "{SCHEMA}"."{VIEW}"
                    SET "RESP_EMAIL" = 'novo.proj@neoenergia.com',
                        "TITULO" = 'Titulo Atualizado'
                    WHERE "NOTA" = '1001'
                    """
                )
            )

        segundo = pendencias_sync.sincronizar_pendencias(
            engine=engine,
            view=VIEW,
            tabela=TABELA,
            schema=SCHEMA,
        )

        assert segundo == pendencias_sync.ResultadoSincronizacao(
            abertas_antes=2,
            concluidas_com_data_geoex=0,
            concluidas_fallback_job=0,
            atualizadas=2,
            novas_inseridas=0,
            abertas_depois=2,
            duplicatas_removidas=0,
        )

        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"""
                    SELECT "ID", "NOTA", "RESP_EMAIL", "TITULO", "STATUS_PENDENCIA",
                           "CRIADO_EM", "ATUALIZADO_EM", "CONCLUIDO_EM"
                    FROM "{SCHEMA}"."{TABELA}"
                    ORDER BY "NOTA"
                    """
                )
            ).fetchall()

        assert len(rows) == 2
        assert rows[0][0] == ids_originais["1001"]
        assert rows[0][2] == "novo.proj@neoenergia.com"
        assert rows[0][3] == "Titulo Atualizado"
        assert rows[0][4] == "ABERTA"
        assert rows[0][5] == "2026-01-01 08:00:00"
        assert rows[0][6] > "2026-01-01 08:00:00"
        assert rows[0][7] is None

        assert rows[1][0] == ids_originais["1002"]
        assert rows[1][5] == "2026-01-01 08:00:00"
        assert rows[1][6] > "2026-01-01 08:00:00"
    finally:
        engine.dispose()


def test_conclui_nota_que_saiu_da_view_usando_data_e_dados_do_geoex():
    engine = _criar_engine_pendencias()
    try:
        with engine.begin() as conn:
            _inserir_no_geoex(conn, "1001")
            _inserir_no_geoex(conn, "1002")
            _inserir_na_view(conn, _linha_view("1001"))
            _inserir_na_view(conn, _linha_view("1002"))

        pendencias_sync.sincronizar_pendencias(
            engine=engine,
            view=VIEW,
            tabela=TABELA,
            schema=SCHEMA,
        )

        with engine.begin() as conn:
            conn.execute(text(f'DELETE FROM "{SCHEMA}"."{VIEW}" WHERE "NOTA" = \'1001\''))
            conn.execute(text(f'DELETE FROM "{SCHEMA}"."SIS_GEX_PROJETOARQUIVOS_A006" WHERE "NOTAOBRA" = \'1001\''))
            _inserir_no_geoex(
                conn,
                "1001",
                a006_ultimadata="2026-05-10 09:00:00",
                a006_dwg=1,
                a006_pdf=0,
                a006_ultimousuario="U_ANTIGO",
                a022_dwg=0,
            )
            _inserir_no_geoex(
                conn,
                "1001",
                a006_ultimadata="2026-06-15 14:30:00",
                a006_dwg=2,
                a006_pdf=1,
                a006_ultimousuario="U_RECENTE",
                a022_dwg=3,
            )

        resultado = pendencias_sync.sincronizar_pendencias(
            engine=engine,
            view=VIEW,
            tabela=TABELA,
            schema=SCHEMA,
        )

        assert resultado == pendencias_sync.ResultadoSincronizacao(
            abertas_antes=2,
            concluidas_com_data_geoex=1,
            concluidas_fallback_job=0,
            atualizadas=1,
            novas_inseridas=0,
            abertas_depois=1,
            duplicatas_removidas=0,
        )

        with engine.connect() as conn:
            row = conn.execute(
                text(
                    f"""
                    SELECT "STATUS_PENDENCIA", "CONCLUIDO_EM", "A006_DWG",
                           "A006_PDF", "A006_ULTIMOUSUARIO", "A022_DWG"
                    FROM "{SCHEMA}"."{TABELA}"
                    WHERE "NOTA" = '1001'
                    """
                )
            ).fetchone()

        assert row == ("CONCLUIDA", "2026-06-15 14:30:00", 2, 1, "U_RECENTE", 3)
    finally:
        engine.dispose()


def test_conclui_com_fallback_quando_geoex_ausente_sem_dwg_ou_data_futura():
    engine = _criar_engine_pendencias()
    try:
        with engine.begin() as conn:
            _inserir_no_geoex(conn, "1004")
            _inserir_na_view(conn, _linha_view("1001", A006_DWG=7, A006_PDF=2, A006_ULTIMOUSUARIO="ORIG", A022_DWG=4))
            _inserir_na_view(conn, _linha_view("1002"))
            _inserir_na_view(conn, _linha_view("1003"))
            _inserir_na_view(conn, _linha_view("1004"))

        pendencias_sync.sincronizar_pendencias(
            engine=engine,
            view=VIEW,
            tabela=TABELA,
            schema=SCHEMA,
        )

        with engine.begin() as conn:
            conn.execute(text(f'DELETE FROM "{SCHEMA}"."{VIEW}" WHERE "NOTA" IN (\'1001\', \'1002\', \'1003\')'))
            # 1001: ausente no Geoex -> deve preservar A006_DWG=7 original e usar fallback
            # 1002: Geoex com data valida, porem A006_DWG = 0 -> deve usar fallback
            _inserir_no_geoex(conn, "1002", a006_ultimadata="2026-06-15 10:00:00", a006_dwg=0)
            # 1003: Geoex com data futura invalida -> deve usar fallback
            _inserir_no_geoex(conn, "1003", a006_ultimadata="2099-01-01 00:00:00", a006_dwg=1)

        resultado = pendencias_sync.sincronizar_pendencias(
            engine=engine,
            view=VIEW,
            tabela=TABELA,
            schema=SCHEMA,
        )

        assert resultado == pendencias_sync.ResultadoSincronizacao(
            abertas_antes=4,
            concluidas_com_data_geoex=0,
            concluidas_fallback_job=3,
            atualizadas=1,
            novas_inseridas=0,
            abertas_depois=1,
            duplicatas_removidas=0,
        )

        with engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"""
                    SELECT "NOTA", "STATUS_PENDENCIA", "CONCLUIDO_EM",
                           "A006_DWG", "A006_PDF", "A006_ULTIMOUSUARIO", "A022_DWG"
                    FROM "{SCHEMA}"."{TABELA}"
                    WHERE "NOTA" IN ('1001', '1002', '1003')
                    ORDER BY "NOTA"
                    """
                )
            ).fetchall()

        assert rows[0][0] == "1001"
        assert rows[0][1] == "CONCLUIDA"
        assert rows[0][2] is not None
        assert rows[0][3:] == (7, 2, "ORIG", 4)

        assert rows[1][0] == "1002"
        assert rows[1][1] == "CONCLUIDA"
        assert rows[1][2] is not None
        assert rows[1][2] != "2026-06-15 10:00:00"

        assert rows[2][0] == "1003"
        assert rows[2][1] == "CONCLUIDA"
        assert rows[2][2] is not None
        assert rows[2][2] != "2099-01-01 00:00:00"
        assert rows[2][3] == 1
    finally:
        engine.dispose()


def test_conclusao_preserva_campos_geoex_originais_quando_geoex_retorna_null():
    engine = _criar_engine_pendencias()
    try:
        with engine.begin() as conn:
            _inserir_no_geoex(conn, "1002")
            _inserir_na_view(
                conn,
                _linha_view("1001", A006_DWG=3, A006_PDF=2, A006_ULTIMOUSUARIO="ORIG", A022_DWG=5),
            )
            _inserir_na_view(conn, _linha_view("1002"))

        pendencias_sync.sincronizar_pendencias(engine=engine, view=VIEW, tabela=TABELA, schema=SCHEMA)

        with engine.begin() as conn:
            conn.execute(text(f'DELETE FROM "{SCHEMA}"."{VIEW}" WHERE "NOTA" = \'1001\''))
            _inserir_no_geoex(
                conn,
                "1001",
                a006_ultimadata="2026-06-15 10:00:00",
                a006_dwg=4,
                a006_pdf=None,
                a006_ultimousuario=None,
                a022_dwg=None,
            )

        pendencias_sync.sincronizar_pendencias(engine=engine, view=VIEW, tabela=TABELA, schema=SCHEMA)

        with engine.connect() as conn:
            row = conn.execute(
                text(
                    f"""
                    SELECT "A006_DWG", "A006_PDF", "A006_ULTIMOUSUARIO", "A022_DWG"
                    FROM "{SCHEMA}"."{TABELA}"
                    WHERE "NOTA" = '1001'
                    """
                )
            ).fetchone()

        assert row == (4, 2, "ORIG", 5)
    finally:
        engine.dispose()


def test_reincidencia_cria_novo_ciclo_preservando_historico_concluido():
    engine = _criar_engine_pendencias()
    try:
        with engine.begin() as conn:
            _inserir_no_geoex(conn, "1001", a006_ultimadata="2026-06-10 12:00:00", a006_dwg=1)
            _inserir_na_view(conn, _linha_view("1001"))
            _inserir_na_view(conn, _linha_view("1002"))

        pendencias_sync.sincronizar_pendencias(engine=engine, view=VIEW, tabela=TABELA, schema=SCHEMA)

        with engine.begin() as conn:
            conn.execute(text(f'DELETE FROM "{SCHEMA}"."{VIEW}" WHERE "NOTA" = \'1001\''))

        pendencias_sync.sincronizar_pendencias(engine=engine, view=VIEW, tabela=TABELA, schema=SCHEMA)

        with engine.begin() as conn:
            id_concluido, criado_antigo, concluido_antigo = conn.execute(
                text(
                    f"""
                    SELECT "ID", "CRIADO_EM", "CONCLUIDO_EM"
                    FROM "{SCHEMA}"."{TABELA}"
                    WHERE "NOTA" = '1001'
                    """
                )
            ).one()
            _inserir_na_view(conn, _linha_view("1001", TITULO="Reincidencia"))

        resultado = pendencias_sync.sincronizar_pendencias(
            engine=engine, view=VIEW, tabela=TABELA, schema=SCHEMA
        )

        assert resultado == pendencias_sync.ResultadoSincronizacao(
            abertas_antes=1,
            concluidas_com_data_geoex=0,
            concluidas_fallback_job=0,
            atualizadas=1,
            novas_inseridas=1,
            abertas_depois=2,
            duplicatas_removidas=0,
        )

        with engine.connect() as conn:
            ciclos = conn.execute(
                text(
                    f"""
                    SELECT "ID", "STATUS_PENDENCIA", "TITULO", "CRIADO_EM", "CONCLUIDO_EM"
                    FROM "{SCHEMA}"."{TABELA}"
                    WHERE "NOTA" = '1001'
                    ORDER BY "ID"
                    """
                )
            ).fetchall()

        assert len(ciclos) == 2
        assert ciclos[0] == (id_concluido, "CONCLUIDA", "Titulo 1001", criado_antigo, concluido_antigo)
        assert ciclos[1][0] > id_concluido
        assert ciclos[1][1] == "ABERTA"
        assert ciclos[1][2] == "Reincidencia"
        assert ciclos[1][4] is None
    finally:
        engine.dispose()


def test_deduplica_nota_na_view_de_forma_deterministica_e_emite_warning(caplog):
    engine = _criar_engine_pendencias()
    logger = logging.getLogger("test.pendencias.dedup")
    try:
        with engine.begin() as conn:
            _inserir_no_geoex(conn, "1001")
            _inserir_na_view(conn, _linha_view("1001", RESP_EMAIL="b.proj@neoenergia.com", TITULO="Titulo B"))
            _inserir_na_view(conn, _linha_view("1001", RESP_EMAIL="a.proj@neoenergia.com", TITULO="Titulo A"))

        with caplog.at_level(logging.WARNING, logger="test.pendencias.dedup"):
            resultado = pendencias_sync.sincronizar_pendencias(
                engine=engine,
                view=VIEW,
                tabela=TABELA,
                schema=SCHEMA,
                logger=logger,
            )

        assert resultado.novas_inseridas == 1
        assert resultado.duplicatas_removidas == 1
        assert any("1001" in rec.message and rec.levelno == logging.WARNING for rec in caplog.records)

        with engine.connect() as conn:
            rows = conn.execute(
                text(f'SELECT "NOTA", "RESP_EMAIL", "TITULO" FROM "{SCHEMA}"."{TABELA}"')
            ).fetchall()

        assert rows == [("1001", "a.proj@neoenergia.com", "Titulo A")]
    finally:
        engine.dispose()


def test_circuit_breaker_aborta_quando_geoex_vazio():
    engine = _criar_engine_pendencias()
    try:
        with engine.begin() as conn:
            _inserir_no_geoex(conn, "1001")
            _inserir_na_view(conn, _linha_view("1001"))

        pendencias_sync.sincronizar_pendencias(engine=engine, view=VIEW, tabela=TABELA, schema=SCHEMA)

        with engine.begin() as conn:
            conn.execute(text(f'DELETE FROM "{SCHEMA}"."SIS_GEX_PROJETOARQUIVOS_A006"'))
            conn.execute(text(f'DELETE FROM "{SCHEMA}"."{VIEW}"'))

        with pytest.raises(ValueError, match="SIS_GEX_PROJETOARQUIVOS_A006"):
            pendencias_sync.sincronizar_pendencias(
                engine=engine,
                view=VIEW,
                tabela=TABELA,
                schema=SCHEMA,
            )

        with engine.connect() as conn:
            status = conn.execute(
                text(f'SELECT "STATUS_PENDENCIA" FROM "{SCHEMA}"."{TABELA}" WHERE "NOTA" = \'1001\'')
            ).scalar_one()
        assert status == "ABERTA"
    finally:
        engine.dispose()


def test_circuit_breaker_aborta_snapshot_vazio_com_abertas_salvo_allow_empty_snapshot():
    engine = _criar_engine_pendencias()
    try:
        with engine.begin() as conn:
            _inserir_no_geoex(conn, "1001", a006_ultimadata="2026-06-12 10:00:00", a006_dwg=1)
            _inserir_na_view(conn, _linha_view("1001"))

        pendencias_sync.sincronizar_pendencias(engine=engine, view=VIEW, tabela=TABELA, schema=SCHEMA)

        with engine.begin() as conn:
            conn.execute(text(f'DELETE FROM "{SCHEMA}"."{VIEW}"'))

        with pytest.raises(ValueError, match="allow_empty_snapshot"):
            pendencias_sync.sincronizar_pendencias(
                engine=engine,
                view=VIEW,
                tabela=TABELA,
                schema=SCHEMA,
                allow_empty_snapshot=False,
            )

        with engine.connect() as conn:
            status_apos_bloqueio = conn.execute(
                text(f'SELECT "STATUS_PENDENCIA" FROM "{SCHEMA}"."{TABELA}" WHERE "NOTA" = \'1001\'')
            ).scalar_one()
        assert status_apos_bloqueio == "ABERTA"

        resultado = pendencias_sync.sincronizar_pendencias(
            engine=engine,
            view=VIEW,
            tabela=TABELA,
            schema=SCHEMA,
            allow_empty_snapshot=True,
        )
        assert resultado.concluidas_com_data_geoex == 1
        assert resultado.abertas_depois == 0
    finally:
        engine.dispose()






