"""Relatório de execução: tudo o que o script imprime aparece na tela e é gravado num .txt.

Uso:
    with relatorio(CONTROLE / "etl_02_relatorio.txt"):
        main()

O arquivo é gravado mesmo se o script parar com erro (o erro aparece na tela).
"""
import contextlib
import io
import sys
from pathlib import Path

from pi6.config import checar_raiz


class _Tee(io.StringIO):
    def __init__(self, orig):
        super().__init__()
        self.orig = orig

    def write(self, s):
        self.orig.write(s)
        return super().write(s)

    def flush(self):
        self.orig.flush()


@contextlib.contextmanager
def relatorio(destino, exigir_raiz: bool = True):
    destino = Path(destino)
    tee = _Tee(sys.stdout)
    try:
        with contextlib.redirect_stdout(tee):
            if exigir_raiz:
                checar_raiz()
            yield
    finally:
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_text(tee.getvalue(), encoding="utf-8")
        print(f"\nRelatório: {destino}")
