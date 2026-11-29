"""Caminhos e constantes comuns do projeto.

Os caminhos vêm de variáveis de ambiente quando existem; senão, valem os do Google Colab:

    PI6_RAIZ        pasta dos originais (RAW)       padrão: /content/drive/MyDrive/PI6 (ou "PI 6")
    PI6_PROCESSADO  pasta dos dados tratados        padrão: <pasta acima de PI6_RAIZ>/PI6_processado

Os originais nunca são alterados: os scripts só leem de PI6_RAIZ e gravam em PI6_PROCESSADO.
"""
import os
from pathlib import Path

_PADRAO_COLAB = [Path("/content/drive/MyDrive/PI6"), Path("/content/drive/MyDrive/PI 6")]
CANDIDATAS = ([Path(os.environ["PI6_RAIZ"])] if os.environ.get("PI6_RAIZ") else []) + _PADRAO_COLAB
RAIZ = next((p for p in CANDIDATAS if p.exists()), CANDIDATAS[0])
SAIDA = Path(os.environ["PI6_PROCESSADO"]) if os.environ.get("PI6_PROCESSADO") else RAIZ.parent / "PI6_processado"
CONTROLE = SAIDA / "_controle"
BANCO = SAIDA / "pi6.duckdb"

# Recorte e período (decisões 5 e 20 do registro de decisões)
IBGE_SP = 3550308
ANOS = range(2018, 2026)

# Versão da BDGD usada em cada ano (conjuntos revisados entre 2019 e 2020)
VIGENCIA = {2019: (2018, 2019), 2021: (2020, 2025)}


def versao_do_ano(ano: int):
    """Versão da BDGD que vale para o ano (None fora do período)."""
    return next((v for v, (i, f) in VIGENCIA.items() if i <= ano <= f), None)


def checar_raiz():
    assert RAIZ.exists(), f"Pasta dos originais não encontrada. Tentei: {[str(p) for p in CANDIDATAS]}"
