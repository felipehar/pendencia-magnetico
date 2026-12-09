import os

from prefect import flow, get_run_logger, task
from prefect.variables import Variable

from geoex_loader import TABELA_GEOEX_PADRAO, carregar_geoex_para_banco
from pendencias_sync import ResultadoSincronizacao, sincronizar_pendencias
from saphana_conn import conecta_engine_banco_hana


def _resolver_pasta_geoex() -> str:
    variable_cartao_projetista = Variable.get("pendencia-magnetico")
    pasta_extracao_geoex = variable_cartao_projetista.get("pasta_extracao_geoex")
    login = os.getlogin()
    user = login if login.lower().startswith("u") else "u354074"
    return f"C:\\Users\\{user}{pasta_extracao_geoex}"


@task(name="carregar_projeto_arquivos_no_banco")
def carregar_projeto_arquivos_no_banco() -> str:
    """Valida os CSVs do Geoex, recarrega a tabela de apoio no schema configurado e retorna o schema."""
    logger = get_run_logger()
    pasta_geoex = _resolver_pasta_geoex()
    engine_hana, sap_hana_schema = conecta_engine_banco_hana()
    try:
        total = carregar_geoex_para_banco(
            pasta_geoex=pasta_geoex,
            engine=engine_hana,
            schema=sap_hana_schema,
            tabela=TABELA_GEOEX_PADRAO,
        )
        logger.info(
            "Carga Geoex concluida: schema=%s tabela=%s linhas=%d",
            sap_hana_schema,
            TABELA_GEOEX_PADRAO,
            total,
        )
        return sap_hana_schema
    finally:
        engine_hana.dispose()


@task(name="sincronizar_pendencias_magnetico")
def sincronizar_pendencias_magnetico(
    view: str,
    tabela: str,
    schema: str,
    allow_empty_snapshot: bool = False,
) -> ResultadoSincronizacao:
    """Sincroniza pendências de magnéticos preservando histórico e registra métricas no Prefect."""
    logger = get_run_logger()
    engine_hana, _ = conecta_engine_banco_hana()
    try:
        resultado = sincronizar_pendencias(
            engine=engine_hana,
            view=view,
            tabela=tabela,
            schema=schema,
            allow_empty_snapshot=allow_empty_snapshot,
            logger=logger,
        )
        logger.info(
            "Sincronizacao concluida (%s.%s): abertas_antes=%d concluidas_com_data_geoex=%d "
            "concluidas_fallback_job=%d atualizadas=%d novas_inseridas=%d abertas_depois=%d",
            schema,
            tabela,
            resultado.abertas_antes,
            resultado.concluidas_com_data_geoex,
            resultado.concluidas_fallback_job,
            resultado.atualizadas,
            resultado.novas_inseridas,
            resultado.abertas_depois,
        )
        return resultado
    finally:
        engine_hana.dispose()


@flow(name="prd_cpr_atualizar_pendencias_magneticos")
def main(allow_empty_snapshot: bool = False) -> ResultadoSincronizacao:
    sap_hana_schema = carregar_projeto_arquivos_no_banco()
    return sincronizar_pendencias_magnetico(
        view="PRD_INS_ELB_NOTAS_PENDENCIAS_MAGNETICO_VW",
        tabela="PRD_INS_ELB_NOTAS_PENDENCIAS_MAGNETICO",
        schema=sap_hana_schema,
        allow_empty_snapshot=allow_empty_snapshot,
    )
