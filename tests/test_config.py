import os
import subprocess
import sys

import pytest

from pi6 import config


@pytest.mark.parametrize("ano, versao", [(2018, 2019), (2019, 2019), (2020, 2021), (2025, 2021), (2017, None), (2026, None)])
def test_versao_do_ano(ano, versao):
    assert config.versao_do_ano(ano) == versao


def test_periodo_do_mvp():
    assert list(config.ANOS) == list(range(2018, 2026))
    assert config.IBGE_SP == 3550308


def test_copias_locais_iguais_ao_config():
    """ETLs que guardam a regra da BDGD numa cópia local precisam bater com pi6.config."""
    from pi6.processing import etl_02_interrupcoes, etl_05_defesa_civil, etl_07_ocorrencias

    for m in (etl_02_interrupcoes, etl_05_defesa_civil, etl_07_ocorrencias):
        if hasattr(m, "VIGENCIA"):
            assert m.VIGENCIA == config.VIGENCIA, m.__name__
        for ano in range(2016, 2028):
            assert m.versao_do_ano(ano) == config.versao_do_ano(ano), (m.__name__, ano)


def test_caminhos_por_variavel_de_ambiente(tmp_path):
    raiz, saida = tmp_path / "raw", tmp_path / "proc"
    raiz.mkdir()
    env = {**os.environ, "PI6_RAIZ": str(raiz), "PI6_PROCESSADO": str(saida)}
    out = subprocess.run([sys.executable, "-c", "from pi6.config import RAIZ, SAIDA, BANCO; print(RAIZ); print(SAIDA); print(BANCO)"],
                         env=env, capture_output=True, text=True, check=True).stdout.split("\n")
    assert out[0] == str(raiz)
    assert out[1] == str(saida)
    assert out[2] == str(saida / "pi6.duckdb")


def test_processado_padrao_ao_lado_da_raiz(tmp_path):
    raiz = tmp_path / "PI6"
    raiz.mkdir()
    env = {k: v for k, v in os.environ.items() if k != "PI6_PROCESSADO"} | {"PI6_RAIZ": str(raiz)}
    out = subprocess.run([sys.executable, "-c", "from pi6.config import SAIDA; print(SAIDA)"],
                         env=env, capture_output=True, text=True, check=True).stdout.strip()
    assert out == str(tmp_path / "PI6_processado")
