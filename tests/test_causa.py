import pytest

from pi6.processing.etl_02_interrupcoes import partes_causa as causa_02
from pi6.processing.etl_07_ocorrencias import partes_causa as causa_07

CASOS = [
    ("INTERNA;NAO PROGRAMADA;MEIO AMBIENTE;VENTO", ["INTERNA", "NAO PROGRAMADA", "MEIO AMBIENTE", "VENTO"]),
    ("Interna - Não Programada - Meio ambiente - Árvore", ["INTERNA", "NAO PROGRAMADA", "MEIO AMBIENTE", "ARVORE"]),
    ("INTERNA;NAO PROGAMADA;FALHA DE MATERIAL", ["INTERNA", "NAO PROGRAMADA", "FALHA DE MATERIAL", None]),
    ("EXTERNA", ["EXTERNA", None, None, None]),
    ("", [None, None, None, None]),
    (None, [None, None, None, None]),
]


@pytest.mark.parametrize("texto, esperado", CASOS)
def test_partes_causa(texto, esperado):
    assert causa_02(texto) == esperado


@pytest.mark.parametrize("texto, _", CASOS)
def test_etl_07_usa_a_mesma_regra_do_etl_02(texto, _):
    assert causa_07(texto) == causa_02(texto)
