# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d32e3610-03ed-40c7-840d-0aadd1161605",
# META       "default_lakehouse_name": "LH_Bronce",
# META       "default_lakehouse_workspace_id": "790e1805-0bbc-4d8e-9ca6-7c019722d094",
# META       "known_lakehouses": [
# META         {
# META           "id": "d32e3610-03ed-40c7-840d-0aadd1161605"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Perfilamiento
# 
# Este notebook revisa las tablas de Bronce que usa el proyecto y documenta qué problemas tiene la data antes de limpiarla en Plata. Cada prueba produce un resultado medible (conteos y porcentajes) y una decisión posible para Plata.
# 
# ## Alcance
# - **Tablas revisadas:** postulante, ingresante, matriculado, egresado, docente y oferta universitaria. Las categorías GYT y carnés se cargan, pero no se usan en el proyecto.
# - **Tipos:** en Bronce todas las columnas son texto. Por eso varias pruebas comprueban si cada valor se puede convertir al tipo que le corresponde.
# - **Privacidad:** no se muestran filas con datos de personas. Los resultados son conteos, porcentajes y valores de columnas categóricas con pocos valores distintos.
# - **Ejecución:** manual, no forma parte del pipeline de carga diaria.
# 
# ## Resultados que deja
# | Tabla | Contenido |
# |---|---|
# | `perfil_columnas` | Una fila por tabla y columna, con las medidas de las pruebas 3 a 8 |
# | `perfil_periodos` | Una fila por tabla y periodo, con las filas y los controles de las pruebas 1, 2 y 14 |
# | `perfil_pruebas` | Una fila por prueba de llaves, duplicados, integridad y coherencia (pruebas 9 a 13 y 15 a 17) |
# 
# ## Pruebas
# 
# ### 1. Volumen y cobertura de periodos
# - Filas por periodo y periodos presentes frente a los esperados.
# - Saltos bruscos de volumen entre periodos consecutivos.
# - Tipo de periodo: anual (`2025`) o semestral (`2025-I`, `2025-II`).
# - **Decide en Plata:** qué periodos entran, cómo se unen los anuales con los semestrales y cuándo una carga se considera incompleta.
# 
# ### 2. Estructura entre periodos
# - Columnas presentes en cada periodo; columnas que aparecen, desaparecen o cambian de nombre.
# - Columnas vacías por completo en algún periodo.
# - **Decide:** el esquema canónico de Plata y el mapeo de nombres antiguos a nombres nuevos.
# 
# ### 3. Completitud
# - Nulos y vacíos (cadena vacía o solo espacios) por columna y por periodo.
# - Valores centinela que representan "sin dato": `NULL`, `N/A`, `SIN DATO`, `-`, `0`, `99`, `9999`, `1900-01-01`.
# - Columnas vacías al 100 % o con un único valor.
# - **Decide:** cómo tratar los faltantes (nulo o "No informado"), qué columnas se descartan y cuáles son obligatorias.
# 
# ### 4. Cardinalidad y valores distintos
# - Valores distintos por columna y porcentaje de unicidad.
# - Columnas constantes y candidatas a llave.
# - Valores más frecuentes, solo en columnas categóricas de baja cardinalidad.
# - **Decide:** qué columna es llave, código, atributo o dimensión.
# 
# ### 5. Conversión de tipos
# - Porcentaje de valores que se convierte a entero, decimal, fecha, indicador (`SI/NO`, `S/N`, `1/0`) y GUID.
# - Formatos de fecha distintos dentro de una misma columna; separadores decimales; ceros a la izquierda en códigos (los códigos no se convierten a entero).
# - **Decide:** el tipo final de cada columna y qué filas que no convierten van a cuarentena.
# 
# ### 6. Rangos y plausibilidad
# - Mínimo y máximo de columnas numéricas y de fechas.
# - Años fuera de rango, edades imposibles, fechas futuras, valores negativos.
# - **Decide:** límites de validez y filtros de calidad.
# 
# ### 7. Formato y limpieza del texto
# - Espacios al inicio, al final o repetidos; mayúsculas y minúsculas mezcladas.
# - Tildes y caracteres extraños (`�`, `Ã`); saltos de línea, comillas y caracteres no imprimibles.
# - Longitud mínima y máxima.
# - **Decide:** las reglas de normalización (recortar espacios, unificar mayúsculas, tratar tildes).
# 
# ### 8. Dominios categóricos
# - Lista completa de valores, con su frecuencia, de cada columna categórica (sexo, nacionalidad, nivel académico, modalidad, tipo de gestión, categoría docente, tipo de licenciamiento y similares).
# - Variantes de escritura de un mismo valor y valores desconocidos.
# - **Decide:** los catálogos de homologación y los valores permitidos.
# 
# ### 9. Duplicados y unicidad
# - Filas completamente repetidas.
# - Repeticiones por llave natural, definida para cada tabla (por ejemplo, persona, periodo y programa).
# - Registros casi iguales, con diferencias menores.
# - **Decide:** la regla de deduplicación y cuál fila conservar.
# 
# ### 10. Identificador de persona
# - Formato, vacíos, mayúsculas y minúsculas, repetición dentro de un periodo.
# - Cobertura entre bases: qué porcentaje de postulantes aparece luego como ingresante, de ingresantes como matriculados, de egresados como matriculados y de docentes como estudiantes.
# - **Decide:** la llave de persona de Plata y las reglas de cohortes.
# 
# ### 11. Códigos de universidad, programa, local y filial
# - Formato y longitud de los códigos, y ceros a la izquierda.
# - Un código con varios nombres y un nombre con varios códigos; el mismo código en universidades distintas.
# - Cambios de nombre de un programa entre periodos; coherencia entre los códigos y los nombres de los grupos INEI.
# - **Decide:** la llave compuesta de programa (universidad más código) y la homologación a carreras.
# 
# ### 12. Integridad referencial entre bases
# - Programas de las bases de eventos que no existen en la oferta; universidades, locales y filiales sin correspondencia; códigos de ubigeo inexistentes.
# - Porcentaje de registros huérfanos por base y periodo.
# - **Decide:** qué se une por llave, qué va a "no identificado" y qué dimensiones se construyen desde los hechos.
# 
# ### 13. Coherencia entre columnas y entre bases
# - Reglas lógicas: fecha de ingreso anterior a la de egreso; nivel académico coherente con el tipo de programa; departamento, provincia y distrito coherentes con el ubigeo; código y nombre de una misma entidad.
# - Relación entre bases: ingresantes no mayores que postulantes del mismo programa y periodo.
# - **Decide:** las reglas de calidad de Plata y los registros a cuarentena.
# 
# ### 14. Consistencia temporal
# - El periodo registrado en `_periodo` coincide con el año o semestre que aparece dentro de los datos.
# - Fechas fuera del periodo; coherencia de `_fecha_corte`.
# - **Decide:** la validación del periodo, para no contar dos veces.
# 
# ### 15. Columnas sensibles
# - Columnas de discapacidad a nivel individual: existencia en cada base, completitud y valores.
# - Tamaño de los grupos si se agregan, para ocultar los grupos pequeños.
# - **Decide:** qué se descarta, qué se conserva agregado y el umbral de grupos pequeños.
# 
# ### 16. Atributos propios de cada base
# - Postulante: las tres opciones de programa (completitud, repeticiones entre opciones), modalidad de ingreso y resultado.
# - Ingresante y matriculado: año de ingreso, sede o local, periodo.
# - Egresado: periodo de egreso, créditos y nota promedio.
# - Docente: categoría, dedicación, grado académico y condición de investigador.
# - Oferta: tipo y duración del licenciamiento, duración del programa, autorización por local, coordenadas (rango válido), dirección y modalidad de estudio.
# - **Decide:** las columnas que llegan a cada tabla de Plata.
# 
# ### 17. Control de la carga
# - Conciliación de las filas de cada periodo con el log de archivos.
# - Columnas técnicas completas, `_run_id` único por periodo, `_fecha_corte` constante.
# - Oferta con una sola foto por fecha de corte.
# - **Decide:** el nivel de confianza en la ingesta y las pruebas de regresión para cargas futuras.
# 
# ## Clasificación de los hallazgos
# | Severidad | Significado |
# |---|---|
# | Crítica | Impide usar la columna o la tabla |
# | Alta | Altera cálculos o uniones |
# | Media | Afecta la presentación o la consistencia |
# | Baja | Cosmética |
# 
# Cada hallazgo termina en una decisión: **corregir**, **estandarizar**, **homologar**, **descartar**, **enviar a cuarentena** o **conservar**.
# 
# ## Entregable
# Una tabla de hallazgos por base, que alimenta las reglas de calidad y de homologación de Plata:
# 
# | Base | Prueba | Hallazgo | Severidad | Regla propuesta para Plata |
# |---|---|---|---|---|


# CELL ********************

from pyspark.sql import functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Perfilamiento por tabla

# CELL ********************

egresado = spark.read.table('dbo.tuni_egresado')
display(egresado.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
