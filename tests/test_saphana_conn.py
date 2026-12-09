from unittest.mock import MagicMock

import pytest

import saphana_conn


def test_retorna_engine_e_schema_em_uppercase_sem_global():
    captured_urls = []
    fake_engine = MagicMock()

    def fake_engine_factory(url: str):
        captured_urls.append(url)
        return fake_engine

    def fake_secret_loader():
        return {
            "sap_hana_user": "u470068",
            "sap_hana_password": "p@ss/w:rd#1",
            "sap_hana_schema": "  u621267_dev  ",
        }

    engine, schema = saphana_conn.criar_conexao_hana(
        secret_loader=fake_secret_loader,
        engine_factory=fake_engine_factory,
    )

    assert engine is fake_engine
    assert schema == "U621267_DEV"
    assert captured_urls == ["hana://u470068:p%40ss%2Fw%3Ard%231@10.219.6.162:30013/BNP"]
    assert not hasattr(saphana_conn, "engine_hana")


@pytest.mark.parametrize("schema_invalido", ["", "   ", None])
def test_rejeita_schema_vazio_ou_ausente(schema_invalido):
    def fake_secret_loader():
        creds = {
            "sap_hana_user": "u470068",
            "sap_hana_password": "secret",
        }
        if schema_invalido is not None:
            creds["sap_hana_schema"] = schema_invalido
        return creds

    with pytest.raises(ValueError, match="Schema"):
        saphana_conn.criar_conexao_hana(
            secret_loader=fake_secret_loader,
            engine_factory=MagicMock(),
        )


@pytest.mark.parametrize(
    ("user", "password"),
    [
        ("", "secret"),
        ("   ", "secret"),
        ("u470068", ""),
        ("u470068", "   "),
        (None, "secret"),
    ],
)
def test_rejeita_usuario_ou_senha_ausentes(user, password):
    def fake_secret_loader():
        return {
            "sap_hana_user": user,
            "sap_hana_password": password,
            "sap_hana_schema": "U621267",
        }

    with pytest.raises(ValueError, match="Usuario ou senha"):
        saphana_conn.criar_conexao_hana(
            secret_loader=fake_secret_loader,
            engine_factory=MagicMock(),
        )


def test_propaga_erro_claro_quando_secret_loader_falha():
    def failing_secret_loader():
        raise RuntimeError("secret block indisponivel")

    with pytest.raises(ValueError, match="Falha ao tentar ler block secret"):
        saphana_conn.criar_conexao_hana(
            secret_loader=failing_secret_loader,
            engine_factory=MagicMock(),
        )


