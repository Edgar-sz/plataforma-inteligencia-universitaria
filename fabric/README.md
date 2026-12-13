# Ítems de Fabric

Cada subcarpeta se conecta a un workspace de desarrollo con la integración Git de Fabric
(Configuración del workspace → Integración de Git → repositorio, rama de trabajo `desarrollo` y carpeta de Git).

| Subcarpeta | Workspace conectado | Contenido |
|---|---|---|
| `datos` | WS_Datos_DEV | Pipeline de orquestación, Environment, Variable Library, notebooks, Lakehouses y Warehouse |
| `consumo` | WS_Consumo_DEV | Modelo semántico, reportes, Ontología y Fabric App |

Fabric escribe aquí la definición de cada ítem al confirmar cambios desde el workspace. No se editan a mano
salvo para revisarlos en un pull request.
