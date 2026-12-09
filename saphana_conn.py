import os

os.environ["PYTHONUTF8"] = "1"
import re
import urllib.parse
from typing import Any, Callable

import hdbcli
from prefect import task
from prefect.blocks.system import Secret
from sqlalchemy import Engine, create_engine

_IDENTIFICADOR_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def normalizar_identificador(valor: str, nome_campo: str) -> str:
    """Valida e normaliza identificador SQL (schema/tabela/view) para uppercase."""
    identificador = valor.strip().upper()
    if not _IDENTIFICADOR_RE.fullmatch(identificador):
        raise ValueError(f"Identificador invalido para {nome_campo}: {valor!r}")
    return identificador


def _carregar_credenciais_padrao() -> dict[str, Any]:
    secret_block = Secret.load("saphana-conn-u470068")
    return secret_block.get()


def criar_conexao_hana(
    secret_loader: Callable[[], dict[str, Any]] | None = None,
    engine_factory: Callable[[str], Engine] = create_engine,
) -> tuple[Engine, str]:
    """Cria engine SQLAlchemy para o SAP HANA e retorna ``(engine, schema)`` em uppercase."""
    carregar_credenciais = secret_loader or _carregar_credenciais_padrao
    try:
        credentials = carregar_credenciais()
    except Exception as exc:
        raise ValueError("Falha ao tentar ler block secret.") from exc

    raw_user = credentials.get("sap_hana_user")
    raw_password = credentials.get("sap_hana_password")
    raw_schema = credentials.get("sap_hana_schema")

    sap_hana_user = raw_user.strip() if isinstance(raw_user, str) else ""
    sap_hana_password = raw_password if isinstance(raw_password, str) and raw_password.strip() else ""
    sap_hana_schema = raw_schema.strip().upper() if isinstance(raw_schema, str) else ""

    if not (sap_hana_user and sap_hana_password):
        raise ValueError("Usuario ou senha do SAP HANA nao encontrados.")

    if not sap_hana_schema:
        raise ValueError("Schema do SAP HANA nao informado ou vazio.")

    password_parsed = urllib.parse.quote_plus(sap_hana_password)
    engine = engine_factory(
        f"hana://{sap_hana_user}:{password_parsed}@10.219.6.162:30013/BNP"
    )
    return engine, sap_hana_schema


@task(name="conecta_saphana")
def conecta_engine_banco_hana() -> tuple[Engine, str]:
    """Task Prefect que conecta ao SAP HANA e retorna ``(engine, schema)``."""
    return criar_conexao_hana()
