"""Falla si el repositorio contiene archivos de datos. Los datos viven en OneLake, nunca en Git."""
import re
import subprocess
import sys

EXTENSIONES = re.compile(r"\.(csv|zip|parquet|xlsx|xls)$", re.IGNORECASE)
PERMITIDOS_TXT = re.compile(r"(^|/)(requirements[^/]*|LICENSE)\.txt$", re.IGNORECASE)

archivos = subprocess.run(["git", "ls-files"], capture_output=True, text=True, check=True).stdout.splitlines()
prohibidos = [a for a in archivos
              if EXTENSIONES.search(a) or (a.lower().endswith(".txt") and not PERMITIDOS_TXT.search(a))]

if prohibidos:
    print("El repositorio contiene archivos de datos:")
    print("\n".join(f"  - {a}" for a in prohibidos))
    sys.exit(1)
print(f"OK: {len(archivos)} archivos revisados, ninguno de datos.")
