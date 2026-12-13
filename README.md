# Plataforma de inteligencia competitiva universitaria

Proyecto Integrador del Diploma Data Engineer (DMC). Plataforma en Microsoft Fabric que integra los datos
públicos de Tuni (Sunedu) en una arquitectura Medallion, con un workspace de datos y uno de consumo.

## Estructura del repositorio

| Carpeta | Contenido |
|---|---|
| `fabric/datos` | Ítems de WS Datos (pipeline, Environment, Variable Library, notebooks, Lakehouses Bronce, Plata y Oro ML, Warehouse Oro BI), sincronizados por la integración Git de Fabric |
| `fabric/consumo` | Ítems de WS Consumo (modelo semántico, reportes, Ontología, Fabric App) |
| `tests` | Pruebas automáticas de las funciones compartidas de `NB_Utils` |
| `scripts` | Controles que ejecuta GitHub Actions |
| `.github/workflows` | Flujo de validación (CI) |

Los datos **no** se guardan en el repositorio: viven en OneLake. El control `scripts/verificar_sin_datos.py`
rechaza cualquier archivo de datos.

## Flujo de trabajo

1. Los workspaces de desarrollo (`*_DEV`) están conectados a la rama de trabajo `desarrollo` con la integración Git
   de Fabric. Se trabaja en el workspace y los cambios se confirman desde Fabric.
2. Se prueba en desarrollo con una muestra de periodos.
3. Se abre un pull request de `desarrollo` hacia `main`.
4. GitHub Actions valida el pull request: sin archivos de datos, convención de nombres, sin secretos,
   estilo del código y pruebas de `NB_Utils`.
5. Con la validación aprobada, se hace merge a `main` y `desarrollo` se sincroniza de nuevo con `main`.
6. Se promueve a producción con el deployment pipeline del workspace que cambió (`*_DEV` → `*_PRD`), ya con el
   cambio fusionado en `main`.

## Ambientes

| Workspace | Desarrollo | Producción | Deployment pipeline |
|---|---|---|---|
| Datos: orquestación, Bronce, Plata y Oro | WS_Datos_DEV | WS_Datos_PRD | DP_Datos |
| Consumo: modelo semántico, reportes y App | WS_Consumo_DEV | WS_Consumo_PRD | DP_Consumo |

Solo los workspaces `*_DEV` se conectan a Git. Dentro de WS Datos, Fabric reconecta automáticamente las
dependencias al desplegar. La Variable Library `VL_Plataforma` guarda los valores por ambiente (por ejemplo,
una muestra de periodos en desarrollo y la historia completa en producción), y una regla de despliegue
apunta el modelo semántico de WS_Consumo_PRD al Warehouse de WS_Datos_PRD.

## Funciones compartidas (NB_Utils)

Las funciones que usan varios notebooks (por ejemplo, limpiar textos o normalizar nombres de columnas) viven en
el notebook `NB_Utils` de WS Datos. Cada notebook las carga con `%run NB_Utils`.

- Solo van funciones que se repiten en más de un notebook y que ya están probadas, incluidas las de Spark que
  reciben y devuelven DataFrames.
- `NB_Utils` solo **define** funciones: no ejecuta nada al cargarse (no lee tablas ni llama a `notebookutils`
  fuera de una función). Así GitHub Actions puede importarlo y probarlo con las pruebas de la carpeta `tests`, con una
  sesión de Spark local para las funciones que trabajan con DataFrames.
- El Environment `ENV_Plataforma` fija el runtime de Spark para todos los notebooks.

## Ejecutar las validaciones en local

```bash
pip install ruff pytest
python scripts/verificar_sin_datos.py
python scripts/verificar_nombres.py
ruff check fabric scripts tests
pytest
```

La búsqueda de secretos (gitleaks) se ejecuta solo en GitHub Actions.
