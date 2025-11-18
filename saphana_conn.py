import os

os.environ["PYTHONUTF8"] = "1"
import urllib.parse
import hdbcli
from prefect.blocks.system import Secret
from prefect import task
from sqlalchemy import create_engine


@task(name="conecta_saphana")
def conecta_engine_banco_hana():
    """Cria engine com o banco do SAPHANA.

    Returns:
            engine_hana (dict): Engine de conexao com o banco.
    """

    try:
        secret_block = Secret.load("saphana-conn-u360477")
        credentials = secret_block.get()
    except:
        raise ValueError(f"Falha ao tentar ler block secret.")

    sap_hana_user = credentials["sap_hana_user"]
    sap_hana_password = credentials["sap_hana_password"]
    sap_hana_schema = credentials["sap_hana_schema"].upper()

    if not (sap_hana_user and sap_hana_password):
        raise ValueError("Usuario ou Senhas nao encontradas.")

    global engine_hana
    password_parsed = urllib.parse.quote_plus(sap_hana_password)
    engine_hana = create_engine(
        f"hana://{sap_hana_user}:{password_parsed}@10.219.6.162:30013/BNP"
    )
    return engine_hana, sap_hana_schema
