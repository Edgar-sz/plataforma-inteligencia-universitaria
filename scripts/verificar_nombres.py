"""Falla si un ítem de Fabric no respeta la convención de nombres del proyecto.

La integración Git de Fabric guarda cada ítem en una carpeta "<Nombre>.<Tipo>", por ejemplo "NB_Bronce.Notebook".
"""
import sys
from pathlib import Path

PREFIJOS = {
    "Notebook": "NB_",
    "Lakehouse": "LH_",
    "Warehouse": "WH_",
    "DataPipeline": "PL_",
    "Environment": "ENV_",
    "VariableLibrary": "VL_",
}

raiz = Path(__file__).resolve().parents[1] / "fabric"
revisados, errores = 0, []
for carpeta in sorted(p for p in raiz.rglob("*") if p.is_dir() and "." in p.name):
    nombre, tipo = carpeta.name.rsplit(".", 1)
    prefijo = PREFIJOS.get(tipo)
    if prefijo is None:
        continue
    revisados += 1
    if not nombre.startswith(prefijo):
        errores.append(f"  - {carpeta.relative_to(raiz)}: un {tipo} debe empezar con {prefijo}")

if errores:
    print("Ítems que no cumplen la convención de nombres:")
    print("\n".join(errores))
    sys.exit(1)
print(f"OK: {revisados} ítems revisados, todos cumplen la convención de nombres.")
