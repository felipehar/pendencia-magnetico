import logging
from dataclasses import dataclass
from typing import Any

from sqlalchemy import Connection, Engine, text

from saphana_conn import normalizar_identificador

COLUNAS_VIEW: tuple[str, ...] = (
    "NOTA",
    "RESP_EMAIL",
    "NOME",
    "APELIDO",
    "STATUS",
    "EMAIL_COORDENADOR",
    "NOME_COORDENADOR",
    "APELIDO_COORDENADOR",
    "DT_CONC_EMICARTA",
    "DT_CRIA_NOTA",
    "PARCEIRO",
    "NOME_PARCEIRO",
    "GRUPO_CODE",
    "ID_CENTRO",
    "CENTRO_PLANEJAMENTO",
    "EMICARTA_COUNT",
    "STATUS_CUSTO",
    "TITULO",
    "A006_DWG",
    "A006_PDF",
    "A006_ULTIMOUSUARIO",
    "A022_DWG",
)

COLUNAS_MUTAVEIS: tuple[str, ...] = tuple(c for c in COLUNAS_VIEW if c != "NOTA")
_COLUNAS_GEOEX_CONCLUSAO: tuple[str, ...] = (
    "A006_DWG",
    "A006_PDF",
    "A006_ULTIMOUSUARIO",
    "A022_DWG",
)

_DDL_SNAPSHOT_COLUNAS = """
    "NOTA" VARCHAR(14),
    "RESP_EMAIL" VARCHAR(150),
    "NOME" VARCHAR(100),
    "APELIDO" VARCHAR(100),
    "STATUS" BOOLEAN,
    "EMAIL_COORDENADOR" VARCHAR(50),
    "NOME_COORDENADOR" VARCHAR(100),
    "APELIDO_COORDENADOR" VARCHAR(100),
    "DT_CONC_EMICARTA" DATE,
    "DT_CRIA_NOTA" DATE,
    "PARCEIRO" INTEGER,
    "NOME_PARCEIRO" NVARCHAR(100),
    "GRUPO_CODE" NVARCHAR(20),
    "ID_CENTRO" INTEGER,
    "CENTRO_PLANEJAMENTO" BOOLEAN,
    "EMICARTA_COUNT" BIGINT,
    "STATUS_CUSTO" VARCHAR(18),
    "TITULO" NVARCHAR(1028),
    "A006_DWG" INTEGER,
    "A006_PDF" INTEGER,
    "A006_ULTIMOUSUARIO" NVARCHAR(1028),
    "A022_DWG" INTEGER
"""

_DDL_FECHAR_COLUNAS = """
    "ID" BIGINT NOT NULL,
    "DT_CONCLUIDO_GEOEX" TIMESTAMP,
    "TEM_GEOEX" INTEGER NOT NULL,
    "A006_DWG" INTEGER,
    "A006_PDF" INTEGER,
    "A006_ULTIMOUSUARIO" NVARCHAR(1028),
    "A022_DWG" INTEGER
"""

_TMP_SNAPSHOT = "#TMP_MAG_SNAPSHOT"
_TMP_FECHAR = "#TMP_MAG_FECHAR"
_TABELA_GEOEX = "SIS_GEX_PROJETOARQUIVOS_A006"
_DIALETOS_SUPORTADOS = ("hana", "sqlite")
_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class ResultadoSincronizacao:
    """Métricas de observabilidade retornadas pela sincronização incremental."""

    abertas_antes: int
    concluidas_com_data_geoex: int
    concluidas_fallback_job: int
    atualizadas: int
    novas_inseridas: int
    abertas_depois: int
    duplicatas_removidas: int = 0


@dataclass(frozen=True)
class _ContextoSync:
    conn: Connection
    dialect_name: str
    schema: str
    tabela: str


def _preparar_tabela_temporaria(
    ctx: _ContextoSync,
    nome_tabela: str,
    definicao_colunas: str,
) -> None:
    if ctx.dialect_name == "hana":
        existe = ctx.conn.execute(
            text(
                """
                SELECT COUNT(*)
                FROM "SYS"."M_TEMPORARY_TABLES"
                WHERE "TABLE_NAME" = :nome
                  AND "CONNECTION_ID" = CURRENT_CONNECTION
                """
            ),
            {"nome": nome_tabela},
        ).scalar_one()
        if existe > 0:
            ctx.conn.execute(text(f'DELETE FROM "{nome_tabela}"'))
        else:
            ctx.conn.execute(
                text(f'CREATE LOCAL TEMPORARY COLUMN TABLE "{nome_tabela}" ({definicao_colunas})')
            )
        return

    ctx.conn.execute(text(f'CREATE TEMP TABLE IF NOT EXISTS "{nome_tabela}" ({definicao_colunas})'))
    ctx.conn.execute(text(f'DELETE FROM "{nome_tabela}"'))


def _executar_update_por_fonte(
    ctx: _ContextoSync,
    fonte: str,
    alias_fonte: str,
    condicao_on: str,
    set_sql: str,
) -> None:
    if ctx.dialect_name == "hana":
        sql = f"""
            MERGE INTO "{ctx.schema}"."{ctx.tabela}" AS t
            USING "{fonte}" AS {alias_fonte}
            ON ({condicao_on})
            WHEN MATCHED THEN UPDATE SET
                {set_sql}
        """
    else:
        sql = f"""
            UPDATE "{ctx.schema}"."{ctx.tabela}" AS t
            SET
                {set_sql}
            FROM "{fonte}" AS {alias_fonte}
            WHERE {condicao_on}
        """
    ctx.conn.execute(text(sql))


def _validar_geoex_nao_vazio(ctx: _ContextoSync) -> None:
    qtd_geoex = int(
        ctx.conn.execute(
            text(f'SELECT COUNT(*) FROM "{ctx.schema}"."{_TABELA_GEOEX}"')
        ).scalar_one()
    )
    if qtd_geoex == 0:
        raise ValueError(
            f'Tabela de apoio "{ctx.schema}"."{_TABELA_GEOEX}" esta vazia; sincronizacao abortada.'
        )


def _contar_abertas(ctx: _ContextoSync) -> int:
    return int(
        ctx.conn.execute(
            text(
                f"""
                SELECT COUNT(*)
                FROM "{ctx.schema}"."{ctx.tabela}"
                WHERE "STATUS_PENDENCIA" = 'ABERTA'
                """
            )
        ).scalar_one()
    )


def _carregar_snapshot_view(conn: Connection, schema: str, view: str) -> list[dict[str, Any]]:
    colunas_sql = ", ".join(f'"{c}"' for c in COLUNAS_VIEW)
    rows = conn.execute(text(f'SELECT {colunas_sql} FROM "{schema}"."{view}"')).mappings().all()
    return [dict(row) for row in rows]


def _chave_deterministica(row: dict[str, Any]) -> tuple[str, tuple[str, ...]]:
    return (
        str(row["NOTA"]),
        tuple("" if row[c] is None else str(row[c]) for c in COLUNAS_MUTAVEIS),
    )


def _deduplicar_snapshot(
    snapshot: list[dict[str, Any]],
    logger: logging.Logger | None,
) -> tuple[list[dict[str, Any]], int]:
    deduplicadas: list[dict[str, Any]] = []
    vistas: set[Any] = set()
    notas_duplicadas: set[str] = set()

    for row in sorted(snapshot, key=_chave_deterministica):
        nota = row["NOTA"]
        if nota in vistas:
            notas_duplicadas.add(str(nota))
            continue
        vistas.add(nota)
        deduplicadas.append(row)

    duplicatas_removidas = len(snapshot) - len(deduplicadas)
    if duplicatas_removidas > 0:
        log = logger or _LOGGER
        log.warning(
            "Snapshot da view retornou %d linha(s) duplicada(s) por NOTA; mantendo linha deterministica para: %s",
            duplicatas_removidas,
            ", ".join(sorted(notas_duplicadas)),
        )

    return deduplicadas, duplicatas_removidas


def _concluir_pendencias_ausentes(ctx: _ContextoSync) -> tuple[int, int]:
    ctx.conn.execute(
        text(
            f"""
            INSERT INTO "{_TMP_FECHAR}" (
                "ID",
                "DT_CONCLUIDO_GEOEX",
                "TEM_GEOEX",
                "A006_DWG",
                "A006_PDF",
                "A006_ULTIMOUSUARIO",
                "A022_DWG"
            )
            SELECT
                t."ID",
                g."DT_CONCLUIDO_GEOEX",
                CASE WHEN g."NOTAOBRA" IS NOT NULL THEN 1 ELSE 0 END AS "TEM_GEOEX",
                g."A006_DWG",
                g."A006_PDF",
                g."A006_ULTIMOUSUARIO",
                g."A022_DWG"
            FROM "{ctx.schema}"."{ctx.tabela}" AS t
            LEFT JOIN (
                SELECT
                    agg."NOTAOBRA",
                    agg."DT_CONCLUIDO_GEOEX",
                    agg."A006_DWG",
                    agg."A006_PDF",
                    COALESCE(ult."A006_ULTIMOUSUARIO", agg."A006_ULTIMOUSUARIO") AS "A006_ULTIMOUSUARIO",
                    agg."A022_DWG"
                FROM (
                    SELECT
                        "NOTAOBRA",
                        MAX(
                            CASE
                                WHEN "A006_ULTIMADATA" IS NOT NULL
                                 AND "A006_ULTIMADATA" <= CURRENT_TIMESTAMP
                                 AND COALESCE("A006_DWG", 0) > 0
                                THEN "A006_ULTIMADATA"
                            END
                        ) AS "DT_CONCLUIDO_GEOEX",
                        MAX("A006_DWG") AS "A006_DWG",
                        MAX("A006_PDF") AS "A006_PDF",
                        MAX("A006_ULTIMOUSUARIO") AS "A006_ULTIMOUSUARIO",
                        MAX("A022_DWG") AS "A022_DWG"
                    FROM "{ctx.schema}"."{_TABELA_GEOEX}"
                    GROUP BY "NOTAOBRA"
                ) AS agg
                LEFT JOIN (
                    SELECT "NOTAOBRA", "A006_ULTIMOUSUARIO"
                    FROM (
                        SELECT
                            "NOTAOBRA",
                            "A006_ULTIMOUSUARIO",
                            ROW_NUMBER() OVER (
                                PARTITION BY "NOTAOBRA"
                                ORDER BY
                                    CASE WHEN "A006_ULTIMADATA" IS NULL THEN 1 ELSE 0 END,
                                    "A006_ULTIMADATA" DESC
                            ) AS rn
                        FROM "{ctx.schema}"."{_TABELA_GEOEX}"
                        WHERE "A006_ULTIMOUSUARIO" IS NOT NULL
                    ) AS ranked
                    WHERE rn = 1
                ) AS ult ON agg."NOTAOBRA" = ult."NOTAOBRA"
            ) AS g ON t."NOTA" = g."NOTAOBRA"
            WHERE t."STATUS_PENDENCIA" = 'ABERTA'
              AND NOT EXISTS (
                  SELECT 1
                  FROM "{_TMP_SNAPSHOT}" AS s
                  WHERE s."NOTA" = t."NOTA"
              )
            """
        )
    )

    contagens = ctx.conn.execute(
        text(
            f"""
            SELECT
                COUNT(CASE WHEN "DT_CONCLUIDO_GEOEX" IS NOT NULL THEN 1 END) AS com_geoex,
                COUNT(CASE WHEN "DT_CONCLUIDO_GEOEX" IS NULL THEN 1 END) AS fallback
            FROM "{_TMP_FECHAR}"
            """
        )
    ).one()
    com_geoex = int(contagens[0])
    fallback = int(contagens[1])

    if com_geoex + fallback == 0:
        return 0, 0

    atribuicoes = [
        '"STATUS_PENDENCIA" = \'CONCLUIDA\'',
        '"CONCLUIDO_EM" = COALESCE(f."DT_CONCLUIDO_GEOEX", CURRENT_TIMESTAMP)',
        '"ATUALIZADO_EM" = CURRENT_TIMESTAMP',
    ]
    for col in _COLUNAS_GEOEX_CONCLUSAO:
        atribuicoes.append(
            f'"{col}" = CASE WHEN f."TEM_GEOEX" = 1 AND f."{col}" IS NOT NULL '
            f'THEN f."{col}" ELSE t."{col}" END'
        )
    set_sql = ",\n                ".join(atribuicoes)

    _executar_update_por_fonte(
        ctx=ctx,
        fonte=_TMP_FECHAR,
        alias_fonte="f",
        condicao_on='t."ID" = f."ID"',
        set_sql=set_sql,
    )
    return com_geoex, fallback


def _atualizar_pendencias_abertas(ctx: _ContextoSync) -> int:
    atualizadas = int(
        ctx.conn.execute(
            text(
                f"""
                SELECT COUNT(*)
                FROM "{ctx.schema}"."{ctx.tabela}" AS t
                INNER JOIN "{_TMP_SNAPSHOT}" AS s
                    ON t."NOTA" = s."NOTA"
                WHERE t."STATUS_PENDENCIA" = 'ABERTA'
                """
            )
        ).scalar_one()
    )
    if atualizadas == 0:
        return 0

    atribuicoes = [f'"{col}" = s."{col}"' for col in COLUNAS_MUTAVEIS]
    atribuicoes.append('"ATUALIZADO_EM" = CURRENT_TIMESTAMP')
    set_sql = ",\n                ".join(atribuicoes)

    _executar_update_por_fonte(
        ctx=ctx,
        fonte=_TMP_SNAPSHOT,
        alias_fonte="s",
        condicao_on='t."NOTA" = s."NOTA" AND t."STATUS_PENDENCIA" = \'ABERTA\'',
        set_sql=set_sql,
    )
    return atualizadas


def _inserir_novas_pendencias(ctx: _ContextoSync) -> int:
    novas_inseridas = int(
        ctx.conn.execute(
            text(
                f"""
                SELECT COUNT(*)
                FROM "{_TMP_SNAPSHOT}" AS s
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM "{ctx.schema}"."{ctx.tabela}" AS t
                    WHERE t."NOTA" = s."NOTA"
                      AND t."STATUS_PENDENCIA" = 'ABERTA'
                )
                """
            )
        ).scalar_one()
    )
    if novas_inseridas == 0:
        return 0

    colunas_insert = ", ".join(f'"{c}"' for c in COLUNAS_VIEW)
    colunas_select = ", ".join(f's."{c}"' for c in COLUNAS_VIEW)
    ctx.conn.execute(
        text(
            f"""
            INSERT INTO "{ctx.schema}"."{ctx.tabela}" (
                {colunas_insert},
                "STATUS_PENDENCIA",
                "CRIADO_EM",
                "ATUALIZADO_EM",
                "CONCLUIDO_EM"
            )
            SELECT
                {colunas_select},
                'ABERTA',
                CURRENT_TIMESTAMP,
                CURRENT_TIMESTAMP,
                NULL
            FROM "{_TMP_SNAPSHOT}" AS s
            WHERE NOT EXISTS (
                SELECT 1
                FROM "{ctx.schema}"."{ctx.tabela}" AS t
                WHERE t."NOTA" = s."NOTA"
                  AND t."STATUS_PENDENCIA" = 'ABERTA'
            )
            """
        )
    )
    return novas_inseridas


def sincronizar_pendencias(
    engine: Engine,
    view: str,
    tabela: str,
    schema: str,
    allow_empty_snapshot: bool = False,
    logger: logging.Logger | None = None,
) -> ResultadoSincronizacao:
    """Sincroniza incrementalmente ``schema.tabela`` a partir de ``schema.view`` em transação única."""
    dialect_name = engine.dialect.name
    if dialect_name not in _DIALETOS_SUPORTADOS:
        raise ValueError(f"Dialeto nao suportado: {dialect_name!r}")

    schema_norm = normalizar_identificador(schema, "schema")
    view_norm = normalizar_identificador(view, "view")
    tabela_norm = normalizar_identificador(tabela, "tabela")

    with engine.begin() as conn:
        ctx = _ContextoSync(
            conn=conn,
            dialect_name=dialect_name,
            schema=schema_norm,
            tabela=tabela_norm,
        )
        _validar_geoex_nao_vazio(ctx)
        abertas_antes = _contar_abertas(ctx)
        snapshot_bruto = _carregar_snapshot_view(conn, schema_norm, view_norm)
        snapshot, duplicatas_removidas = _deduplicar_snapshot(snapshot_bruto, logger)

        if not snapshot and abertas_antes > 0 and not allow_empty_snapshot:
            raise ValueError(
                f'Snapshot da view "{schema_norm}"."{view_norm}" retornou vazio com {abertas_antes} '
                "pendencia(s) aberta(s); defina allow_empty_snapshot=True para concluir todas."
            )

        _preparar_tabela_temporaria(ctx, _TMP_SNAPSHOT, _DDL_SNAPSHOT_COLUNAS)
        _preparar_tabela_temporaria(ctx, _TMP_FECHAR, _DDL_FECHAR_COLUNAS)
        if snapshot:
            colunas_sql = ", ".join(f'"{c}"' for c in COLUNAS_VIEW)
            params_sql = ", ".join(f":{c}" for c in COLUNAS_VIEW)
            conn.execute(
                text(f'INSERT INTO "{_TMP_SNAPSHOT}" ({colunas_sql}) VALUES ({params_sql})'),
                snapshot,
            )

        concluidas_geoex, concluidas_fallback = _concluir_pendencias_ausentes(ctx)
        atualizadas = _atualizar_pendencias_abertas(ctx)
        novas_inseridas = _inserir_novas_pendencias(ctx)
        abertas_depois = _contar_abertas(ctx)

    return ResultadoSincronizacao(
        abertas_antes=abertas_antes,
        concluidas_com_data_geoex=concluidas_geoex,
        concluidas_fallback_job=concluidas_fallback,
        atualizadas=atualizadas,
        novas_inseridas=novas_inseridas,
        abertas_depois=abertas_depois,
        duplicatas_removidas=duplicatas_removidas,
    )
