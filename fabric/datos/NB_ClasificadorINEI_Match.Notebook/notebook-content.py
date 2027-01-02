# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6d4f4964-0a87-48c2-9053-c8d833895fff",
# META       "default_lakehouse_name": "LH_Plata",
# META       "default_lakehouse_workspace_id": "790e1805-0bbc-4d8e-9ca6-7c019722d094",
# META       "known_lakehouses": [
# META         {
# META           "id": "6d4f4964-0a87-48c2-9053-c8d833895fff"
# META         },
# META         {
# META           "id": "d32e3610-03ed-40c7-840d-0aadd1161605"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "5170e04c-f17e-b6e3-43d1-a7cb7bf45c97",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB_ClasificadorINEI_Match
# 
# Arma la tabla de equivalencias entre los programas que publica Tuni y los programas del Clasificador Nacional de Programas del INEI. El análisis del proyecto es de pregrado: ahí la homologación se afina al máximo y se agrupa por familia de carrera; el posgrado se homologa con las mismas reglas, sin revisión adicional. Oro solo tiene que unirla por llave (en T-SQL); la similitud de nombres se calcula aquí porque necesita Python (rapidfuzz).
# 
# ## Entradas y salidas
# | | Tablas |
# |---|---|
# | Lee (LH_Plata) | `tuni_matriculado`, `tuni_egresado`, `tuni_ingresante`, `tuni_oferta_universitaria`, `tuni_postulante` (tres opciones) e `inei_clasificador_programas` (universidades y, en pregrado, escuelas superiores de arte y pedagogía) |
# | Escribe (LH_Plata) | `inei_equivalencia_programas`, más `tuni_cuarentena` y `tuni_log_plata` |
# 
# ## Qué hace
# 1. Junta las combinaciones distintas de nivel académico, campo de 3 dígitos (`codigo_grupo_3`) y nombre de programa de las cinco bases de Tuni, con la lista de bases donde aparece cada una.
# 2. Pasa el nivel de Tuni al nivel del INEI (Carrera Profesional → Profesional, Maestría, Doctorado, Segunda especialidad).
# 3. Manda a cuarentena las combinaciones sin campo, sin nivel, con un nivel sin equivalencia o con un campo que no tiene 3 dígitos.
# 4. Normaliza los nombres de las dos fuentes: sin tildes ni signos, sin el nivel al inicio ("Maestría en", "Segunda Especialidad en", ...), sin lo que va entre paréntesis y sin palabras vacías (de, en, y, mención, ...).
# 5. Dentro del mismo nivel y del mismo campo de 3 dígitos busca el programa del INEI más parecido (rapidfuzz, `token_sort_ratio`, de 0 a 100).
# 0. Las decisiones manuales (lista `CORRECCIONES` de la celda de configuración) mandan sobre todo lo demás y sobre el campo de Tuni: llevan el código del INEI indicado (`correccion_manual`), un nombre propio (`no_esta_en_inei`) o ninguno (`no_clasificado`, para lo que no es una carrera o es un nombre genérico), siempre con la alerta `correccion_manual`. Cada una trae su confianza, su motivo y su origen (`manual_edd` si ya la aprobó el responsable, `manual_claude` si es una propuesta para revisar). Si un código no existe en el INEI o la fila no está en Tuni, no se aplica y queda anotado en el log.
# 6. Clasifica el resultado: `exacto` (mismo nombre normalizado), `exacto_normalizado` (paso 7), `exacto_otro_campo` (paso 7), `exacto_escuela_superior` (paso 7), `alta`, `carrera_base` (paso 8), `no_esta_en_inei` (paso 9) (90 o más), `media` (80 a 89, conviene revisarla), `sin_pareja` (menos de 80) o `sin_candidatos` (el INEI no tiene programas en ese nivel y campo).
# 7. Si quedó pendiente (`media`, `sin_pareja` o `sin_candidatos`) pero tiene exactamente las mismas palabras que un programa del INEI de su nivel y campo, sin importar el orden ni las repetidas, lo acepta como `exacto_normalizado` con la alerta `mismas_palabras_otro_orden` ("Maestría en Derecho con mención en Derecho Procesal" → "Maestría en Derecho Procesal"). Si difiere en una sola palabra, no se acepta.
#    Si no hubo nombre exacto dentro del campo pero el mismo nombre normalizado existe en otro campo del mismo nivel, toma esa pareja con el resultado `exacto_otro_campo` y la alerta `campo_distinto_al_inei` (Tuni y el INEI ubican el programa en campos distintos). Si ese nombre está en varios campos, gana el campo donde el INEI más lo repite y, si empatan, el código menor, para que el mismo nombre caiga siempre en el mismo código. Si tampoco hay nombre exacto y no hubo pareja alta, busca una parecida en los otros campos y solo la deja como alerta `pareja_en_otro_campo`.
#    En pregrado, si sigue pendiente y tiene las mismas palabras que un programa de una escuela superior con rango universitario (formación artística o pedagógica, que el INEI registra con otro tipo de institución), toma ese código como `exacto_escuela_superior` con la alerta `programa_de_escuela_superior`.
# 8. Solo en pregrado (Profesional): si la carrera quedó en `media`, `sin_pareja` o `sin_candidatos`, le quita la especialidad (corta en la primera " y ", coma, dos puntos, guion, "con mención" o "especialidad") y busca ese nombre base exacto en el mismo nivel y campo. Si lo encuentra, queda como `carrera_base` con la alerta `se_uso_carrera_base` ("Contabilidad, Gestión Tributaria y Aduanera" → Contabilidad). Posgrado no se toca.
# 9. Formación militar y policial: las pendientes del campo 031 (Educación Militar y de Defensa), donde el INEI casi no tiene programas, conservan su propio nombre (en pregrado, el de la carrera base) como `no_esta_en_inei` con la alerta `formacion_militar_policial`; se excluye Ingeniería Aeroespacial, que es una carrera civil.
#    Carreras nuevas que el clasificador no tiene: si una carrera pendiente menciona inteligencia artificial (o "IA") y ningún programa del INEI de su nivel lo menciona, conserva su propio nombre con el resultado `no_esta_en_inei`. Sus variantes se unen en un solo nombre y un código propio (`NI` + 8 caracteres).
# 10. Carrera base y mención: en Maestría y Doctorado separa la mención ("con mención en", "mención", ":", "especialidad en") y busca la base exacta en el INEI (mismo nivel: primero su campo, luego otro campo con la alerta `carrera_base_otro_campo`); si no está, le da código propio. Si la base es genérica (Ciencias, Ciencias de la Educación, Ciencias Económicas, Derecho y Ciencias Políticas, Ciencias de la Salud, Ciencias Sociales, Ciencias e Ingeniería), la mención pasa a ser la carrera. Las pendientes de posgrado con mención se homologan por su base (`carrera_base` o `no_esta_en_inei` con `base_propia`). En pregrado la base es solo un nivel de agregación (no cambia la carrera homologada) y en Segunda especialidad no se separa.
#     Llena la carrera homologada: el programa del INEI si la pareja es confiable (exacto, exacto normalizado, exacto en otro campo, exacto en escuela superior, alta, carrera base o decisión manual) o el nombre propio si no está en el INEI; las pendientes quedan vacías.
# 11. Familia de carrera (solo pregrado): agrupa las variantes de una misma disciplina con reglas fijas sobre el nombre homologado (lista `FAMILIAS`: por ejemplo, todo "Administración ..." va a Administración y toda la formación docente a Educación); si ninguna regla calza, la familia es el nombre hasta su especialidad y las carreras propias conservan su nombre; lo que no es una carrera queda como "No clasificado", para que pregrado no tenga familias vacías.
#     Marca cada fila con su origen (`auto`, `manual_edd`, `manual_claude` o `pendiente`), su confianza (alta, media o baja) y un motivo corto, para poder revisar la tabla.
# 12. Reemplaza la tabla completa, guarda la cuarentena, el mantenimiento y el log.
# 
# ## Columnas
# | Columna | Qué es |
# |---|---|
# | `nivel_academico`, `codigo_grupo_3`, `nombre_programa` | Llave de Tuni: por estas tres columnas se une en Oro |
# | `codigo_programa_homologado`, `nombre_programa_homologado` | Carrera con la que se compara: código del INEI (8 dígitos) o código propio `NI...` si no está en el INEI; vacía si está pendiente o no es una carrera |
# | `familia_carrera` | Solo pregrado: disciplina que agrupa carreras parecidas para comparar universidades |
# | `resultado` | Cómo se obtuvo la equivalencia (exacto, alta, carrera base, corrección manual, no está en el INEI, pendiente, ...) |
# | `decision_origen`, `confianza_decision`, `motivo_decision` | Quién la decidió (automática, manual aprobada, manual propuesta o pendiente), con qué confianza y por qué |
# | `_alertas` | Detalle técnico del emparejamiento (campo distinto al del INEI, carrera base usada, empate, ...) |
# | `_huella_fuentes` | Huella de las cargas de Plata usadas; si no cambia, la corrida termina en SIN_CAMBIOS |
# 
# Los puntajes, el programa del INEI emparejado, los candidatos en otro campo y la separación de base y mención se calculan en memoria y no se guardan: la carrera homologada ya trae el resultado final, y el detalle queda en `_alertas` y en `motivo_decision`.
# 
# ## Ejecución
# - Necesita el entorno `ENV_Plataforma` (trae rapidfuzz).
# - Manual: ejecutar todo. Desde el pipeline: después de NB_Plata y de NB_ClasificadorINEI_Clean.
# - `modo = "incremental"` recalcula solo si cambió alguna de las tablas de entrada; `"reproceso"` recalcula siempre.

# PARAMETERS CELL ********************

# ============ PARÁMETROS (los valores de abajo son los predeterminados) ============
modo               = "incremental"  # incremental | reproceso
fallar_con_errores = "true"         # true: el notebook falla si la tabla termina en ERROR (para el pipeline)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run NB_Utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Configuración de la corrida
import hashlib
import json
import re
import unicodedata
import uuid
from datetime import datetime
from functools import reduce

from rapidfuzz import fuzz, process

configurar_sesion(spark)

RUN_ID = str(uuid.uuid4())
MODO = modo.strip().lower()
if MODO not in ("incremental", "reproceso"):
    raise ValueError(f"modo debe ser 'incremental' o 'reproceso', no '{modo}'")

SALIDA = "inei_equivalencia_programas"
PROGRAMAS_INEI = "inei_clasificador_programas"
TIPO_INSTITUCION = "Universidad"        # Tuni solo publica universidades

# Bases de Tuni: (tabla, etiqueta, columna de nivel, columna de campo de 3 dígitos, columna de nombre)
FUENTES = [
    ("tuni_matriculado", "matriculado", "nivel_academico", "codigo_grupo_3", "nombre_programa"),
    ("tuni_egresado", "egresado", "nivel_academico", "codigo_grupo_3", "nombre_programa"),
    ("tuni_ingresante", "ingresante", "nivel_academico", "codigo_grupo_3", "nombre_programa"),
    ("tuni_oferta_universitaria", "oferta", "programa_nivel_academico", "codigo_grupo_3", "nombre_programa"),
    ("tuni_postulante", "postulante", "nivel_academico", "codigo_grupo_3_primera_opcion",
     "nombre_programa_primera_opcion"),
    ("tuni_postulante", "postulante", "nivel_academico", "codigo_grupo_3_segunda_opcion",
     "nombre_programa_segunda_opcion"),
    ("tuni_postulante", "postulante", "nivel_academico", "codigo_grupo_3_tercera_opcion",
     "nombre_programa_tercera_opcion"),
]

# Nivel académico de Tuni -> nivel de formación del INEI (la clave se compara sin tildes y en minúsculas)
NIVELES = {"carrera profesional": "Profesional", "maestria": "Maestría", "doctorado": "Doctorado",
           "segunda especialidad": "Segunda especialidad"}

# Niveles donde se busca la carrera base (sin la especialidad) cuando no hay pareja confiable: solo pregrado
NIVELES_CARRERA_BASE = {"Profesional"}

# Umbrales de similitud (0 a 100)
UMBRAL_ALTA, UMBRAL_MEDIA = 90, 80

# Normalización de nombres: nivel al inicio, texto entre paréntesis y palabras vacías
PREFIJO_NIVEL = re.compile(
    r"^(?:programa(?: academico| de estudios)?|carrera(?: profesional)?|escuela(?: profesional)?"
    r"|segunda especiali(?:dad|zacion)(?: profesional)?|especialidad|maestrias?|doctorados?)(?: (?:de|del|en))? ")
PALABRAS_VACIAS = {"a", "con", "de", "del", "e", "el", "en", "la", "las", "los", "mencion", "para", "por", "y"}

# Carreras nuevas que el clasificador no tiene: si una carrera pendiente menciona uno de estos temas y ningún programa
# del INEI de su nivel lo menciona, conserva su propio nombre con el resultado "no_esta_en_inei"
TEMAS_NUEVOS = [re.compile(r"\binteligencia artificial\b"), re.compile(r"\bia\b")]
PENDIENTES = ("media", "sin_pareja", "sin_candidatos")
CONFIABLES = ("correccion_manual", "exacto", "exacto_normalizado", "exacto_otro_campo", "exacto_escuela_superior", "alta",
              "carrera_base")

# Pendientes con las mismas palabras que un programa del INEI del mismo nivel y campo, sin importar el orden ni las
# repetidas: se aceptan como "exacto_normalizado". Estas palabras no cuentan en esa comparación.
IGNORAR_EN_CONJUNTO = {"especialidad", "mba"}

# Escuelas superiores con rango universitario (arte y pedagogía) que Tuni reporta: el INEI registra sus programas con otro
# tipo de institución. Si una carrera de pregrado sigue pendiente y tiene las mismas palabras que uno de esos programas,
# se toma ese código ("exacto_escuela_superior").
OTRAS_INSTITUCIONES = ("ESFA", "EESP", "IESP")

# Formación militar y policial: el INEI casi no tiene programas en su campo; las pendientes de ese campo conservan su
# propio nombre (en pregrado, el de la carrera base) con el resultado "no_esta_en_inei", salvo las excluidas
CAMPO_MILITAR = "031"
EXCLUIR_MILITAR = {"ingenieria aeroespacial"}     # carrera civil registrada en ese campo: queda pendiente

# Carrera base y mención: en Maestría y Doctorado la carrera se separa de su mención ("con mención en", "mención", ":",
# "especialidad en"); la base se busca exacta en el INEI (mismo nivel: primero su campo, luego otro campo) o recibe
# código propio. Si la base es genérica, la mención pasa a ser la carrera. En pregrado la base es solo un nivel de
# agregación; en Segunda especialidad no se separa.
NIVELES_POSGRADO = {"Maestría", "Doctorado"}
PATRON_MENCION = re.compile(r"\s+con\s+menci[oó]n\s*(?:en\b|:)?\s*|\s*,?\s*\bmenci[oó]n\b\s*(?:en\b|:)?\s*|\s*:\s*"
                            r"|\s+(?:con\s+)?(?:la\s+)?especialidad\s*(?:en\b|de\b)?\s*", re.IGNORECASE)
BASES_GENERICAS = {"ciencias", "ciencias educacion", "ciencias economicas", "derecho ciencias politicas", "ciencias salud",
                   "ciencias sociales", "ciencias ingenieria"}
PREFIJO_VISIBLE = {"Maestría": "Maestría en ", "Doctorado": "Doctorado en "}

# Decisiones manuales: mandan sobre el emparejamiento automático y sobre el campo de Tuni.
# (nivel académico, campo de Tuni, nombre en Tuni, código INEI de 8 dígitos, nombre propio, confianza, motivo, origen)
#   código INEI        -> "correccion_manual" con ese programa del INEI
#   sin código, nombre -> "no_esta_en_inei" con código propio
#   sin código ni nombre -> "no_clasificado" (no es una carrera o es un nombre genérico)
# origen: "manual_edd" (aprobada por Edgar) o "manual_claude" (propuesta para su revisión)
CORRECCIONES = [
    ('Carrera Profesional', '215',
     'Carrera de Formación Artística, Especialidad Teatro, Mención Actuación',
     '12306662', None, 'alta', 'el INEI registra la carrera en su escuela de arte', 'manual_edd'),
    ('Carrera Profesional', '123',
     'Carrera de Formación Artística, Especialidad Teatro, Mención Actuación',
     '12306662', None, 'alta', 'el INEI registra la carrera en su escuela de arte', 'manual_edd'),
    ('Carrera Profesional', '199',
     'Educación Intercultural Bilingüe: Educación Inicial y Educación Primaria',
     '11200710', None, 'alta', 'misma carrera con otra redacción', 'manual_edd'),
    ('Maestría', '612',
     'Maestría en Liderazgo y Gestión Escolar',
     '14108701', None, 'alta', 'misma carrera con otra redacción', 'manual_edd'),
    ('Carrera Profesional', '413',
     'Administración y Ciencias Policiales',
     None, 'Ciencias Policiales', 'alta', 'carrera propia: no está en el INEI', 'manual_edd'),
    ('Segunda Especialidad', '141',
     'Segunda Especialidad en Políticas Educativas y Gestión Pública',
     '14102259', None, 'media', 'aproximada: núcleo en gestión educativa', 'manual_claude'),
    ('Segunda Especialidad', '122',
     'Segunda Especialidad en Educación Física y Deporte',
     '12210053', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '213',
     'Artes Visuales, Especialidad en Dibujo y Pintura',
     '21306674', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Segunda Especialidad', '199',
     'Segunda Especialidad en Docencia del Inglés como Lengua Extranjera',
     '19901939', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '199',
     'Segunda Especialidad en Atención a la Diversidad e Inclusión Educativa',
     '19901089', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '199',
     'Segunda Especialidad en Neuroeducación',
     None, 'Segunda Especialidad en Neuroeducación', 'media', 'no está en el INEI', 'manual_claude'),
    ('Maestría', '419',
     'Maestría en BIM Management',
     None, 'Maestría en BIM Management', 'media', 'no está en el INEI', 'manual_claude'),
    ('Maestría', '022',
     'Maestría en Seguridad y Salud Ocupacional',
     '02201006', None, 'media', 'aproximada: núcleo en seguridad y salud ocupacional', 'manual_claude'),
    ('Segunda Especialidad', '199',
     'Segunda Especialidad en Entornos Virtuales para el Aprendizaje',
     '12410452', None, 'media', 'aproximada: núcleo en tecnología educativa', 'manual_claude'),
    ('Maestría', '732',
     'Maestría en Gerencia de la Construcción y Proyectos BIM',
     '73201697', None, 'media', 'aproximada: primera disciplina es el núcleo', 'manual_claude'),
    ('Maestría', '419',
     'Maestría en Gerencia de TI y Transformación Digital',
     '61202236', None, 'media', 'aproximada: núcleo en gerencia de TI', 'manual_claude'),
    ('Maestría', '417',
     'Maestría en Control Gubernamental',
     '41704895', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '411',
     'Presupuesto y Finanzas Públicas',
     '41201677', None, 'media', 'aproximada: núcleo en finanzas', 'manual_claude'),
    ('Segunda Especialidad', '199',
     'Segunda Especialidad en Didáctica de la Investigación en Entornos Virtuales',
     '14101132', None, 'media', 'aproximada: núcleo en investigación educativa', 'manual_claude'),
    ('Carrera Profesional', '213',
     'Artes Visuales, Especialidad en Dibujo y Grabado y Diseño Gráfico',
     '21306686', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Segunda Especialidad', '199',
     'Segunda Especialidad en Gestión del Acompañamiento Pedagógico',
     '19902798', None, 'media', 'aproximada: núcleo en acompañamiento pedagógico', 'manual_claude'),
    ('Segunda Especialidad', '313',
     'Segunda Especialidad en Psicología Clínica y de la Salud con Mención en Terapia Cognitiva Conductual',
     '31310647', None, 'alta', 'carrera base del INEI (la mención no existe)', 'manual_claude'),
    ('Carrera Profesional', '419',
     'Administración Marítima y Portuaria',
     '41300270', None, 'media', 'aproximada: núcleo en administración', 'manual_claude'),
    ('Carrera Profesional', '213',
     'Conservación y Restauración de Obras de Arte',
     '21301240', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '199',
     'Programa de Educación Intercultural Bilingüe - Idioma Quechua',
     '19902087', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Doctorado', '417',
     'Doctorado en Políticas Públicas y Gestión del Estado',
     '31208787', None, 'media', 'aproximada: núcleo en políticas públicas', 'manual_claude'),
    ('Maestría', '022',
     'Maestría en Seguridad, Salud Ocupacional y Medio Ambiente',
     '02201333', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '411',
     'Contabilidad Empresarial',
     '41100038', None, 'media', 'aproximada: núcleo en contabilidad', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Músico Profesional con Especialidad en Interpretación Musical - (Con la Mención Respectiva del Instrumento)',
     '21506666', None, 'media', 'aproximada: núcleo en interpretación musical', 'manual_claude'),
    ('Carrera Profesional', '213',
     'Artes Visuales, Especialidad en Dibujo y Escultura',
     '21306673', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Carrera Profesional', '112',
     'Educación, Especialidad Primaria y Pedagogía Terapéutica',
     '11200247', None, 'media', 'aproximada: núcleo en educación primaria', 'manual_claude'),
    ('Maestría', '313',
     'Maestría en Psicología Clínica y Comunitaria',
     '31301545', None, 'media', 'aproximada: dos menciones, se usa la carrera base', 'manual_claude'),
    ('Doctorado', '413',
     'Gestión y Desarrollo',
     '41308123', None, 'baja', 'aproximada: nombre genérico, campo de gestión', 'manual_claude'),
    ('Maestría', '612',
     'Maestría en Ciberseguridad',
     '61208439', None, 'media', 'aproximada: núcleo en ciberseguridad', 'manual_claude'),
    ('Maestría', '418',
     'Maestría en Gerencia del Talento Humano',
     '41801187', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '022',
     'Maestría en Prevención de Riesgos Laborales y Ambientales',
     '02201482', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '313',
     'Segunda especialidad en psicología Jurídica y forense',
     '31308432', None, 'media', 'aproximada: núcleo en psicología forense', 'manual_claude'),
    ('Carrera Profesional', '124',
     'Educación Tecnológica en la Especialidad de Computación e Informática',
     '12410220', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '419',
     'Maestría en Sistemas Integrados de Gestión de la Calidad, Ambiente, Seguridad y Responsabilidad Social',
     '41900360', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '312',
     'Diplomacia y Relaciones Internacionales',
     '31201852', None, 'media', 'aproximada: núcleo en relaciones internacionales', 'manual_claude'),
    ('Carrera Profesional', '213',
     'Artes Visuales, Especialidad en Dibujo y Cerámica',
     '21306672', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Segunda Especialidad', '199',
     'Innovación Educativa y Mentalidad Emprendedora',
     '14106709', None, 'media', 'aproximada: núcleo en innovación educativa', 'manual_claude'),
    ('Maestría', '413',
     'Maestría en Ciencias de la Empresa',
     '41300862', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Educación con Especialidad en Innovación y Aprendizaje Digital',
     '12409436', None, 'media', 'aproximada: núcleo en tecnología educativa', 'manual_claude'),
    ('Segunda Especialidad', '111',
     'Segunda Especialidad en Educación Inicial y Atención Integral de la Primera Infancia de 3 a 5 años',
     '11101090', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '111',
     'Segunda Especialidad en Intervención en Trastornos del Aprendizaje y Manejo Conductual',
     '13101130', None, 'media', 'aproximada: núcleo en problemas de aprendizaje', 'manual_claude'),
    ('Maestría', '711',
     'Maestría en Gestión del Mantenimiento',
     '41904317', None, 'media', 'aproximada: núcleo en gestión del mantenimiento', 'manual_claude'),
    ('Doctorado', '021',
     'Doctorado en Salud Pública y Salud Global',
     '02100302', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Segunda Especialidad', '922',
     'Segunda Especialidad en Desarrollo del Talento en la Primera Infancia',
     None, 'Segunda Especialidad en Desarrollo del Talento en la Primera Infancia', 'media',
     'no está en el INEI', 'manual_claude'),
    ('Segunda Especialidad', '918',
     'Segunda Especialidad en Nutrición Pediátrica',
     '91807807', None, 'media', 'aproximada: núcleo en nutrición', 'manual_claude'),
    ('Carrera Profesional', '999',
     'Estudios Generales',
     None, None, 'alta', 'no es una carrera', 'manual_claude'),
    ('Maestría', '722',
     'Maestría en Gerencia de Operaciones',
     '72208468', None, 'media', 'aproximada: núcleo en gerencia de operaciones', 'manual_claude'),
    ('Segunda Especialidad', '313',
     'Segunda Especialidad en Psicología Clínica',
     '31310647', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Segunda Especialidad', '913',
     'Segunda Especialidad en Bienestar Socioemocional y Salud Mental',
     '91303179', None, 'media', 'aproximada: núcleo en salud mental', 'manual_claude'),
    ('Maestría', '419',
     'Maestría Ejecutiva en Transformación Digital',
     '41908444', None, 'media', 'aproximada: núcleo en transformación digital', 'manual_claude'),
    ('Maestría', '418',
     'Maestría en Dirección de Recursos Humanos',
     '41808941', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '417',
     'Segunda Especialidad Profesional en Control Gubernamental',
     '41110171', None, 'media', 'aproximada: núcleo en auditoría y control', 'manual_claude'),
    ('Maestría', '141',
     'Maestría en Liderazgo y Dirección de Centros Educativos',
     '14100751', None, 'media', 'aproximada: núcleo en liderazgo y gestión educativa', 'manual_claude'),
    ('Maestría', '124',
     'Maestría en Investigación y Publicación Científica',
     '12400817', None, 'media', 'aproximada: núcleo en investigación científica', 'manual_claude'),
    ('Maestría', '313',
     'Maestría en Neuropsicología Cognitiva',
     '31308226', None, 'media', 'aproximada: núcleo en neuropsicología', 'manual_claude'),
    ('Maestría', '419',
     'Maestría en Gerencia y Evaluación de Servicios de Salud',
     '41900264', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '919',
     'Maestría en Neurociencia Cognitiva',
     '91902637', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Carrera Profesional', '012',
     'Gestión Turística, Hotelería y Gastronomía',
     '01201184', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '123',
     'Segunda Especialidad en Gestión del Arte y la Cultura',
     None, 'Segunda Especialidad en Gestión del Arte y la Cultura', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '231',
     'Lenguas, Traducción e Interpretación',
     '23100571', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Maestría', '913',
     'Maestría en Enfermería y Gestión Integral del Cuidado',
     '91302598', None, 'media', 'aproximada: núcleo en gestión del cuidado en enfermería', 'manual_claude'),
    ('Maestría', '199',
     'Maestría en Didáctica del Idioma Inglés',
     '19910317', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Carrera Profesional', '419',
     'Administración y Ciencia de Datos',
     '41300270', None, 'media', 'aproximada: primera disciplina es el núcleo', 'manual_claude'),
    ('Maestría', '414',
     'Maestría en Marketing Digital',
     '41400554', None, 'media', 'aproximada: núcleo en marketing', 'manual_claude'),
    ('Maestría', '413',
     'Gestión y Evaluación de Proyectos de Inversión',
     '31104102', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '411',
     'Criminalística Financiera Forense',
     '41100038', None, 'baja', 'aproximada: núcleo en contabilidad', 'manual_claude'),
    ('Maestría', '413',
     'Maestría en Doctrina y Administración Aeroespacial',
     None, 'Maestría en Doctrina y Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Segunda Especialidad', '111',
     'Segunda Especialidad en Educación Inicial y Atención Integral de la Primera Infancia',
     '11101090', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Doctorado', '417',
     'Doctorado en Gobierno y Administración Pública',
     '31208787', None, 'media', 'aproximada: núcleo en gobierno y políticas públicas', 'manual_claude'),
    ('Segunda Especialidad', '199',
     'Segunda Especialidad en Innovación Educativa y Mentalidad Emprendedora',
     '14106709', None, 'media', 'aproximada: núcleo en innovación educativa', 'manual_claude'),
    ('Segunda Especialidad', '141',
     'Segunda Especialidad en Estrategias para el Aprendizaje de Lecto-Escritura y la Comunicación',
     '19902831', None, 'media', 'aproximada: núcleo en lectura y escritura', 'manual_claude'),
    ('Maestría', '417',
     'Maestría en Gestión de Contrataciones Públicas',
     '41702464', None, 'media', 'aproximada: núcleo en contrataciones del Estado', 'manual_claude'),
    ('Maestría', '912',
     'Maestría en Medicina Estética',
     None, 'Maestría en Medicina Estética', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '321',
     'Comunicación Empresarial y Marketing Digital',
     '32100034', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '122',
     'Maestría en Educación Física y Deporte',
     '12209832', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Composición con Especialidad de Composición',
     '21506675', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '021',
     'Segunda especialidad en Salud Pública',
     '02101148', None, 'media', 'aproximada: núcleo en salud pública', 'manual_claude'),
    ('Maestría', '141',
     'Maestría en Educación e Innovación Pedagógica',
     '14110812', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '714',
     'Marina Mercante en su Especialidad de Puente',
     '71400090', None, 'media', 'aproximada: núcleo en marina mercante', 'manual_claude'),
    ('Maestría', '199',
     'Maestría en Educación Inclusiva con Atención a la Discapacidad',
     '19900932', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Maestría', '199',
     'Maestría en Neuroeducación',
     '11108460', None, 'media', 'aproximada: núcleo en neuroeducación', 'manual_claude'),
    ('Maestría', '124',
     'Maestría en Educación y Nuevas Tecnologías',
     '12400579', None, 'media', 'aproximada: núcleo en tecnología educativa', 'manual_claude'),
    ('Carrera Profesional', '312',
     'Política, Filosofía y Economía',
     None, 'Política, Filosofía y Economía', 'media',
     'no está en el INEI (carrera interdisciplinaria)', 'manual_claude'),
    ('Maestría', '141',
     'Maestría en Gestión Educativa y Desarrollo Regional',
     '14100372', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '914',
     'Segunda Especialidad en prevención de cáncer ginecológico',
     '91401796', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '141',
     'Segunda Especialidad Profesional en Gestión Pública y Servicios Educativos',
     '41708973', None, 'media', 'aproximada: núcleo en gestión pública', 'manual_claude'),
    ('Maestría', '124',
     'Maestría en Pedagogía Universitaria',
     '12400375', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '916',
     'Carrera Profesional de Tecnología Médica en la Especialidad de Terapia de Lenguaje',
     '91609637', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Segunda Especialidad', '313',
     'Segunda Especialidad en Neuropsicología con Mención en Trastornos del Neurodesarrollo',
     '31308430', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Maestría', '418',
     'Maestría en Gestión y Desarrollo de Talento',
     '41800546', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '124',
     'Maestría en Docencia Superior e Investigación',
     '12402559', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Maestría', '419',
     'Maestría Profesional en Liderazgo y de Alta Dirección Empresarial',
     '41300128', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '421',
     'Maestría en Derechos Humanos, Derecho Internacional Humanitario y Resolución de Conflictos',
     '42101695', None, 'media', 'aproximada: primera disciplina es el núcleo', 'manual_claude'),
    ('Carrera Profesional', '012',
     'Administración de la Gastronomía',
     '01204330', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '917',
     'Segunda Especialidad en Farmacovigilancia y Tecnovigilancia',
     None, 'Segunda Especialidad en Farmacovigilancia y Tecnovigilancia', 'media',
     'no está en el INEI', 'manual_claude'),
    ('Maestría', '919',
     'Maestría en Salud Mental',
     '91902743', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '021',
     'Maestría en Gobierno y Gestión de la Salud Pública',
     '02100265', None, 'media', 'aproximada: núcleo en salud pública', 'manual_claude'),
    ('Maestría', '923',
     'Maestría en Intervención Psicoeducativa en Trastornos del Neurodesarrollo y del Aprendizaje',
     '13101047', None, 'media', 'aproximada: núcleo en problemas de aprendizaje', 'manual_claude'),
    ('Carrera Profesional', '211',
     'Ingeniería en Innovación y Diseño',
     None, 'Ingeniería en Innovación y Diseño', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '714',
     'Marina Mercante en su Especialidad de Maquinas',
     '71400090', None, 'media', 'aproximada: núcleo en marina mercante', 'manual_claude'),
    ('Maestría', '199',
     'Maestría en Didáctica de la Ciencia, Tecnología, Ingeniería y Matemáticas',
     None, 'Maestría en Didáctica de la Ciencia, Tecnología, Ingeniería y Matemáticas', 'media',
     'no está en el INEI', 'manual_claude'),
    ('Segunda Especialidad', '141',
     'Segunda Especialidad en Gestión Pública en Educación',
     '41708973', None, 'media', 'aproximada: núcleo en gestión pública', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Educación con mención en Ciencias Naturales y Tecnología',
     '19908478', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Doctorado', '417',
     'Doctorado en Gestión y Políticas Públicas',
     '31208787', None, 'media', 'aproximada: núcleo en políticas públicas', 'manual_claude'),
    ('Maestría', '313',
     'Maestría en Psicoterapia',
     '31301485', None, 'media', 'aproximada: núcleo en psicoterapia', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Interpretación Musical con Especialidad de Interpretación en Violonchelo',
     '21506666', None, 'media', 'aproximada: carrera general de interpretación musical', 'manual_claude'),
    ('Segunda Especialidad', '313',
     'Segunda Especialidad en Psicooncología',
     None, 'Segunda Especialidad en Psicooncología', 'media', 'no está en el INEI', 'manual_claude'),
    ('Segunda Especialidad', '612',
     'Segunda Especialidad en Transformación Digital y Gobierno Electrónico',
     None, 'Segunda Especialidad en Transformación Digital y Gobierno Electrónico', 'media',
     'no está en el INEI', 'manual_claude'),
    ('Maestría', '199',
     'Maestría en Metodologías Activas y Digitales en la Educación Básica Regular',
     '19900262', None, 'media', 'aproximada: núcleo en educación', 'manual_claude'),
    ('Segunda Especialidad', '113',
     'Segunda Especialidad Profesional en Educación Secundaria, con mención en Ciencias Sociales',
     '12101080', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '612',
     'Segunda Especialidad en Ciberseguridad',
     None, 'Segunda Especialidad en Ciberseguridad', 'media', 'no está en el INEI', 'manual_claude'),
    ('Maestría', '411',
     'Maestría Profesional en Auditoría Forense y Compliance',
     '41100255', None, 'media', 'aproximada: núcleo en auditoría', 'manual_claude'),
    ('Segunda Especialidad', '199',
     'Segunda Especialidad Profesional en Enseñanza del Idioma Inglés',
     '19910176', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '416',
     'Administración de Empresas y Negocios Internacionales',
     '41300011', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '314',
     'SEGURIDAD CIUDADANA Y CRIMINOLOGÍA',
     '42109578', None, 'baja', 'aproximada: núcleo en criminología', 'manual_claude'),
    ('Maestría', '313',
     'Maestría Profesional en Psicología Criminológica',
     '31309908', None, 'media', 'aproximada: núcleo en psicología forense', 'manual_claude'),
    ('Maestría', '421',
     'Maestría en Derecho, Gestión Parlamentaria y Sistemas Electorales',
     '42100260', None, 'media', 'aproximada: primera disciplina es el núcleo', 'manual_claude'),
    ('Maestría', '421',
     'Maestría en Derecho Laboral y Seguridad Social',
     '42109844', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Segunda Especialidad', '913',
     'Segunda Especialidad de Enfermería en Cuidados Paliativos',
     None, 'Segunda Especialidad de Enfermería en Cuidados Paliativos', 'media', 'no está en el INEI', 'manual_claude'),
    ('Maestría', '022',
     'Maestría en Medicina Ocupacional',
     '02202629', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '031',
     'Ingeniería Aeroespacial',
     '71404170', None, 'media', 'aproximada: núcleo en ingeniería aeronáutica', 'manual_claude'),
    ('Segunda Especialidad', '413',
     'Segunda Especialidad en Proyectos Públicos',
     '31101145', None, 'media', 'aproximada: núcleo en proyectos de inversión', 'manual_claude'),
    ('Maestría', '419',
     'Maestría en Diseño y Gestión de Proyectos Tecnológicos',
     '41903275', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '732',
     'Maestría en Ingeniería Vial y Transporte',
     '73200552', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Maestría', '521',
     'Maestría en Gestión Ambiental y Eficiencia Energética',
     '52102594', None, 'media', 'aproximada: primera disciplina es el núcleo', 'manual_claude'),
    ('Maestría', '918',
     'Maestría en Desórdenes del Metabolismo, Obesidad y Nutrición',
     '91802553', None, 'media', 'aproximada: núcleo en obesidad y nutrición', 'manual_claude'),
    ('Doctorado', '413',
     'Doctorado en Gerencia de Empresas',
     '41308159', None, 'media', 'aproximada: núcleo en dirección de empresas', 'manual_claude'),
    ('Carrera Profesional', '711',
     'Ingeniería Nuclear',
     None, 'Ingeniería Nuclear', 'media', 'no está en el INEI', 'manual_claude'),
    ('Maestría', '413',
     'Maestría en Gerencia Comercial',
     '41401599', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Interpretación Musical con Especialidad de Interpretación en Flauta',
     '21506666', None, 'media', 'aproximada: carrera general de interpretación musical', 'manual_claude'),
    ('Maestría', '123',
     'Maestría en Pedagogía Musical',
     None, 'Maestría en Pedagogía Musical', 'media', 'no está en el INEI', 'manual_claude'),
    ('Segunda Especialidad', '313',
     ('Segunda Especialidad en Psicología Clínica con Mención en Diagnóstico e Intervención en Niños y Adolescentes '
      'en Trastornos del Neurodesarrollo'),
     '31310647', None, 'media', 'carrera base del INEI', 'manual_claude'),
    ('Maestría', '612',
     'Maestría en Administración y Dirección de Tecnologías de la Información',
     '61200387', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '411',
     'Maestría Profesional en Tributación Internacional',
     '41109057', None, 'media', 'aproximada: núcleo en tributación', 'manual_claude'),
    ('Carrera Profesional', '414',
     'Marketing Internacional',
     '41604856', None, 'media', 'aproximada: núcleo en marketing internacional', 'manual_claude'),
    ('Maestría', '411',
     'Maestría en Administración Tributaria',
     '41101398', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '021',
     'Segunda Especialidad en Sexología Clínica',
     None, 'Segunda Especialidad en Sexología Clínica', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '612',
     'Ingeniería en Ciencias de Datos',
     '61210261', None, 'media', 'aproximada: núcleo en ciencia de datos', 'manual_claude'),
    ('Maestría', '612',
     'Maestría en Ingeniería de Software y Sistemas Informáticos',
     '61200192', None, 'alta', 'carrera base del INEI', 'manual_claude'),
    ('Maestría', '724',
     'Maestría en Gestión de Seguridad Minera',
     '72400385', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '521',
     'Maestría en Ingeniería y Gestión Ambiental',
     '52100187', None, 'media', 'aproximada: primera disciplina es el núcleo', 'manual_claude'),
    ('Maestría', '199',
     'Maestría en Atención a las Necesidades Educativas del Desarrollo',
     None, 'Maestría en Atención a las Necesidades Educativas del Desarrollo', 'baja',
     'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '419',
     'Gestión de Seguridad y Riesgos',
     None, 'Gestión de Seguridad y Riesgos', 'media', 'no está en el INEI', 'manual_claude'),
    ('Maestría', '022',
     'Maestría en Sistemas Integrados de Gestión',
     '02208288', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '414',
     'Relaciones Públicas y Dirección de Comunicación',
     '41402955', None, 'media', 'aproximada: núcleo en relaciones públicas', 'manual_claude'),
    ('Segunda Especialidad', '722',
     'Segunda Especialidad en Ingeniería de Procesos',
     None, 'Segunda Especialidad en Ingeniería de Procesos', 'media', 'no está en el INEI', 'manual_claude'),
    ('Maestría', '419',
     'Maestría en Engineering Management',
     None, 'Maestría en Engineering Management', 'media', 'no está en el INEI', 'manual_claude'),
    ('Maestría', '199',
     'Maestría en Didáctica de la Matemática',
     '12400936', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '414',
     'Maestría en Dirección de Marketing y Comunicación Digital',
     '32108442', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '199',
     'Maestría Profesional en Didáctica de la Matemática',
     '12400936', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '731',
     'Maestría en Gestión de Proyectos Arquitectónicos y Vivienda',
     '73109797', None, 'media', 'aproximada: núcleo en vivienda', 'manual_claude'),
    ('Maestría', '313',
     'Maestría en Psicología Jurídica Forense y Peritajes Psicológicos',
     '31304909', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '131',
     'Segunda Especialidad en Lenguaje Infantil: Evaluación e Intervención',
     '13101301', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '612',
     'Maestría en Data Analytics & Artificial Intelligence',
     None, 'Maestría en Data Analytics & Artificial Intelligence', 'media', 'no está en el INEI', 'manual_claude'),
    ('Segunda Especialidad', '313',
     'Segunda Especialidad en Psicología Jurídica Forense',
     '31308432', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Segunda Especialidad', '731',
     'Segunda Especialidad Profesional en Urbanismo Sostenible',
     None, 'Segunda Especialidad Profesional en Urbanismo Sostenible', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '013',
     'Gestión Deportiva Internacional',
     '41904852', None, 'media', 'aproximada: núcleo en gestión deportiva', 'manual_claude'),
    ('Maestría', '419',
     'Maestría en Gestión de la Innovación en Estomatología',
     '41310781', None, 'media', 'aproximada: núcleo en gestión de la innovación', 'manual_claude'),
    ('Segunda Especialidad', '122',
     'Segunda Especialidad en Didáctica de la Educación Física, Recreación y Deporte',
     '12208871', None, 'media', 'aproximada: núcleo en educación física', 'manual_claude'),
    ('Maestría', '419',
     'Maestría en Inteligencia de Negocio',
     None, 'Maestría en Inteligencia de Negocio', 'media', 'no está en el INEI', 'manual_claude'),
    ('Maestría', '215',
     'Maestría en Teatro y Artes Escénicas',
     '21501794', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Doctorado', '413',
     'Doctorado en Administración Estratégica de Negocios',
     '41301949', None, 'media', 'aproximada: núcleo en administración de negocios', 'manual_claude'),
    ('Maestría', '413',
     'Maestría en Coaching y Liderazgo Educativo',
     '14108701', None, 'media', 'aproximada: núcleo en liderazgo educativo', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Interpretación Musical con Especialidad de Interpretación en Eufonía',
     '21506666', None, 'media', 'aproximada: carrera general de interpretación musical', 'manual_claude'),
    ('Segunda Especialidad', '199',
     'Segunda Especialidad en Neuroeducación y Diseño Universal para el Aprendizaje',
     None, 'Segunda Especialidad en Neuroeducación y Diseño Universal para el Aprendizaje', 'media',
     'no está en el INEI', 'manual_claude'),
    ('Maestría', '414',
     'Maestría en Administración y Marketing Digital',
     '41309058', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Maestría', '421',
     'Maestría en Derecho y Ciencias Políticas; mención en Derecho Laboral',
     '42109844', None, 'alta', 'corrige la mención: era Derecho Laboral, no Penal', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Educación Artística Especialidad Música',
     '12305401', None, 'alta', 'pareja más precisa: Educación Artística, Música', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Educación Artística con Especialidad en Música',
     '12305401', None, 'alta', 'pareja más precisa: Educación Artística, Música', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Educación Artística: Especialidad de Música',
     '12305401', None, 'alta', 'pareja más precisa: Educación Artística, Música', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Educación Artística Especialidad de Música',
     '12305401', None, 'alta', 'pareja más precisa: Educación Artística, Música', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Educación Artística, Especialidad Música',
     '12305401', None, 'alta', 'pareja más precisa: Educación Artística, Música', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Educación Artística con la especialidad de Música',
     '12305401', None, 'alta', 'pareja más precisa: Educación Artística, Música', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Educación Artística con Especialidad de Música',
     '12305401', None, 'alta', 'pareja más precisa: Educación Artística, Música', 'manual_claude'),
    ('Segunda Especialidad', '121',
     'Idioma Extranjero - Inglés',
     '19910069', None, 'media', 'formación docente: se busca en educación', 'manual_claude'),
    ('Segunda Especialidad', '121',
     'Ciencias Histórico Sociales',
     '12101080', None, 'media', 'formación docente: se busca en educación', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Ciencias Histórico Sociales y Geográficas',
     '12102113', None, 'media', 'formación docente: se busca en educación', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Idiomas',
     '19905422', None, 'media', 'formación docente: se busca en educación', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Historia y Geografía',
     '12110693', None, 'media', 'formación docente: se busca en educación', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Matemática y Física',
     '12102116', None, 'media', 'formación docente: se busca en educación', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Filosofía, Psicología y Ciencias Sociales',
     '12110695', None, 'media', 'formación docente: se busca en educación', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Biología, Química y Ciencia del Ambiente',
     '11310539', None, 'media', 'formación docente: se busca en educación', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Lengua y Literatura',
     '12102134', None, 'media', 'formación docente: se busca en educación', 'manual_claude'),
    ('Maestría', '999',
     'Maestría en Ciencias',
     None, None, 'alta', 'nombre genérico sin disciplina', 'manual_claude'),
    ('Maestría', '713',
     'Maestría en Ciencias',
     None, None, 'alta', 'nombre genérico sin disciplina', 'manual_claude'),
    ('Carrera Profesional', '199',
     'Educación con mención en Matemáticas e Informática',
     '11309442', None, 'media', 'pareja más precisa que Educación general', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Interpretación Musical con Especialidad de Dirección Instrumental',
     '21506778', None, 'media', 'aproximada: núcleo en dirección musical', 'manual_claude'),
    ('Carrera Profesional', '211',
     'Diseño Gráfico Digital y Publicitario',
     '21100048', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '532',
     'Geofísica',
     '53202305', None, 'media', 'aproximada: núcleo en geofísica', 'manual_claude'),
    ('Carrera Profesional', '321',
     'Comunicación Estratégica y Publicidad Digital',
     '32100036', None, 'media', 'aproximada: núcleo en comunicación y publicidad', 'manual_claude'),
    ('Carrera Profesional', '419',
     'Gestión de Operaciones y Logística Internacional',
     '41604863', None, 'media', 'aproximada: núcleo en logística internacional', 'manual_claude'),
    ('Carrera Profesional', '314',
     'Humanidades Digitales',
     '31402283', None, 'media', 'aproximada: núcleo en humanidades', 'manual_claude'),
    ('Carrera Profesional', '419',
     'Ingeniería Logística y Cadena de Suministro Digital',
     '41900809', None, 'media', 'aproximada: núcleo en ingeniería logística', 'manual_claude'),
    ('Carrera Profesional', '612',
     'Ingeniería en Ciencia de Datos',
     '61210261', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '414',
     'Administración - Marketing y Negocios Internacionales',
     '41400200', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '511',
     'Ingeniería Genética y Biotecnología',
     '51110674', None, 'media', 'aproximada: núcleo en biotecnología', 'manual_claude'),
    ('Carrera Profesional', '213',
     'Artista Profesional, Especialidad Artes Visuales',
     '12306703', None, 'media', 'aproximada: núcleo en artes visuales', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Musicología con la Especialidad de Musicología',
     '12306724', None, 'media', 'aproximada: núcleo en musicología', 'manual_claude'),
    ('Carrera Profesional', '231',
     'Carrera Profesional de Idioma Extranjero-Inglés',
     '23108266', None, 'media', 'aproximada: núcleo en inglés', 'manual_claude'),
    ('Carrera Profesional', '731',
     'Ingeniería en Biosistemas',
     None, 'Ingeniería en Biosistemas', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '916',
     'Tecnología Médica - Especialidad en Terapia de Lenguaje',
     '91601843', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Interpretación Musical con Especialidad de Dirección Coral',
     '21506753', None, 'media', 'aproximada: núcleo en dirección coral', 'manual_claude'),
    ('Carrera Profesional', '612',
     'Ciberseguridad',
     '61210722', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '311',
     'Economía Financiera',
     '31100062', None, 'media', 'aproximada: núcleo en economía y finanzas', 'manual_claude'),
    ('Carrera Profesional', '211',
     'Diseño Gráfico Digital',
     '21101946', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Interpretación Musical con Especialidad de Interpretación en Flauta Dulce',
     '21506666', None, 'media', 'aproximada: carrera general de interpretación musical', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Digital Business Management',
     '41310260', None, 'media', 'aproximada: núcleo en negocios digitales', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Interpretación Musical con Especialidad de Interpretación en Arpa',
     '21506666', None, 'media', 'aproximada: carrera general de interpretación musical', 'manual_claude'),
    ('Carrera Profesional', '414',
     'Diseño Gráfico y Marketing Digital',
     '41410744', None, 'baja', 'aproximada: dos disciplinas, se toma marketing digital', 'manual_claude'),
    ('Carrera Profesional', '611',
     'Ingeniería en Ciencias de la Computación',
     '61100024', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '212',
     'Diseño Digital de Interiores',
     '21200051', None, 'media', 'aproximada: núcleo en diseño de interiores', 'manual_claude'),
    ('Carrera Profesional', '612',
     'Business Analytics',
     None, 'Business Analytics', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '213',
     'Artista, Especialidad: Artes Plásticas y Visuales (Pintura, Escultura, Grabado, Cerámica)',
     '21306490', None, 'media', 'aproximada: núcleo en artes plásticas y visuales', 'manual_claude'),
    ('Carrera Profesional', '199',
     'Pedagogía e Innovación Educativa',
     '19900699', None, 'media', 'aproximada: núcleo en educación', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Educación, Especialidad Ciencias Naturales y Tecnología',
     '12102054', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Educación Musical con Especialidad en Dirección Instrumental',
     '12306716', None, 'media', 'aproximada: núcleo en educación musical', 'manual_claude'),
    ('Carrera Profesional', '199',
     'Ciencias Teológicas y Educación Religiosa',
     '19905666', None, 'media', 'aproximada: núcleo en educación religiosa', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Carrera profesional de Interpretación Musical con Mención en Violoncello',
     '21506666', None, 'media', 'aproximada: carrera general de interpretación musical', 'manual_claude'),
    ('Carrera Profesional', '022',
     'Salud Ocupacional',
     '02204219', None, 'baja', 'aproximada: núcleo en salud y seguridad laboral', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Carrera Profesional de Idioma Extranjero-Inglés',
     '19905422', None, 'media', 'formación docente: se busca en educación', 'manual_claude'),
    ('Carrera Profesional', '121',
     'Educación, Especialidad Matemática, Análisis de Datos y Computación',
     '12108792', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Educación Musical con Especialidad en Dirección de Coros',
     '12306716', None, 'media', 'aproximada: núcleo en educación musical', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Formación Docente con Especialidad en Educación Danza con Mención en Danza Clásica',
     '12306725', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Formación Docente con Especialidad en Educación Danza con Mención en Danza Moderna',
     '12306725', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Carrera Profesional', '123',
     'Formación Docente con Especialidad en Educación Danza con Mención en Danza Tradicional',
     '12306725', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Carrera Profesional', '141',
     'Microlearning',
     None, None, 'alta', 'no es una carrera', 'manual_claude'),
    ('Carrera Profesional', '199',
     ('Segunda Titulación Para Profesionales De Otras Carreras Distintas A Educación, Que Cuentan Con Grado De '
      'Bachiller Y Título Profesional, Conducente A la Licenciatura En Educación'),
     '19900699', None, 'media', 'programa de titulación en educación', 'manual_claude'),
    ('Carrera Profesional', '211',
     'Diseño Interactivo',
     None, 'Diseño Interactivo', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '211',
     'Diseño Interactivo UX',
     None, 'Diseño Interactivo', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '212',
     'Diseño de Interiores',
     '21200051', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Artista, Especialidad: Artista Musico',
     '21506131', None, 'media', 'aproximada: núcleo en música', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Formación Artística con Especialidad en Danza con Mención en Danza Clásica',
     '12306719', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Formación Artística con Especialidad en Danza con Mención en Danza Moderna',
     '12306719', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Formación Artística con Especialidad en Danza con Mención en Danza Tradicional',
     '12306719', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Formación Artística con Especialidad en Dirección Musical con Mención en Dirección Banda',
     '12306720', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Formación Artística con Especialidad en Dirección Musical con Mención en Dirección Coral',
     '12306720', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Carrera Profesional', '215',
     'Formación Artística con Especialidad en Dirección Musical con Mención en Dirección Orquestal',
     '12306720', None, 'alta', 'mención equivalente del INEI', 'manual_claude'),
    ('Carrera Profesional', '231',
     'Traducción',
     '23100571', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '311',
     'Economics and Data Science',
     '31100244', None, 'media', 'aproximada: primera disciplina es el núcleo', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Administración e Inteligencia de Negocios',
     '41300270', None, 'media', 'aproximada: primera disciplina es el núcleo', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Ciencias de la Administración Aeroespacial con Especialidad en Defensa Aérea',
     None, 'Ciencias de la Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Ciencias de la Administración Aeroespacial con Especialidad en Defensa y Operaciones Especiales',
     None, 'Ciencias de la Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Ciencias de la Administración Aeroespacial con Especialidad en Ingeniera Fotogramétrica',
     None, 'Ciencias de la Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Ciencias de la Administración Aeroespacial con Especialidad en Ingeniería Aeronáutica',
     None, 'Ciencias de la Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Ciencias de la Administración Aeroespacial con Especialidad en Ingeniería Electrónica',
     None, 'Ciencias de la Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Ciencias de la Administración Aeroespacial con Especialidad en Ingeniería Meteorológica',
     None, 'Ciencias de la Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Ciencias de la Administración Aeroespacial con Especialidad en Ingeniería de Sistemas',
     None, 'Ciencias de la Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Ciencias de la Administración Aeroespacial con Especialidad en Ingeniería de Sistemas y Armamento',
     None, 'Ciencias de la Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Ciencias de la Administración Aeroespacial con Especialidad en Inteligencia',
     None, 'Ciencias de la Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Ciencias de la Administración Aeroespacial con Especialidad en Personal - Abastecimiento - Finanzas',
     None, 'Ciencias de la Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Ciencias de la Administración Aeroespacial con Especialidad en Piloto',
     None, 'Ciencias de la Administración Aeroespacial', 'media',
     'no está en el INEI (formación militar)', 'manual_claude'),
    ('Carrera Profesional', '413',
     'Negocios Digitales',
     '41310260', None, 'media', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '418',
     'Administración y Talento Humano',
     '41801587', None, 'alta', 'misma carrera con otra redacción', 'manual_claude'),
    ('Carrera Profesional', '418',
     'Comunicación Organizacional',
     '32100027', None, 'media', 'aproximada: núcleo en comunicación', 'manual_claude'),
    ('Carrera Profesional', '419',
     'Administración Portuaria y de Transporte Intermodal',
     '71400099', None, 'media', 'aproximada: núcleo en gestión portuaria', 'manual_claude'),
    ('Carrera Profesional', '419',
     'Administración e Innovación Social',
     '41300270', None, 'media', 'aproximada: núcleo en administración', 'manual_claude'),
    ('Carrera Profesional', '419',
     'Carrera Profesional de Gestión de Desarrollo Global',
     None, 'Gestión de Desarrollo Global', 'baja', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '421',
     'Criminología',
     None, 'Criminología', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '511',
     'Ingeniería Genética',
     '51110674', None, 'media', 'aproximada: núcleo en biotecnología', 'manual_claude'),
    ('Carrera Profesional', '521',
     'Ingeniería de la Sostenibilidad',
     '52110281', None, 'media', 'aproximada: núcleo en ingeniería ambiental', 'manual_claude'),
    ('Carrera Profesional', '612',
     'Ingeniería en Diseño e Innovación Tecnológica',
     None, 'Ingeniería en Diseño e Innovación Tecnológica', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '712',
     'Ingeniería Robótica',
     None, 'Ingeniería Robótica', 'media', 'no está en el INEI', 'manual_claude'),
    ('Carrera Profesional', '721',
     'Ingeniería en Tecnología e Innovación Alimentaria',
     '72105695', None, 'media', 'aproximada: núcleo en ingeniería alimentaria', 'manual_claude'),
    ('Carrera Profesional', '732',
     'Gestión de la Construcción',
     '73200789', None, 'media', 'aproximada: núcleo en construcción', 'manual_claude'),
    ('Carrera Profesional', '919',
     'Neurociencias',
     None, 'Neurociencias', 'media', 'no está en el INEI', 'manual_claude'),
]

# Familia de carrera (solo pregrado): agrupa variantes de una misma disciplina para comparar universidades.
# Se evalúa sobre el nombre homologado sin tildes, en minúsculas y sin el prefijo de nivel; gana la primera regla que
# calce. Si ninguna calza, la familia es el nombre hasta la primera " y ", coma, dos puntos o especialidad.
FAMILIAS = [
    ((r"^(educacion|pedagogia|ciencias de la educacion|formacion docente|docente|profesor|titulacion|segunda titulacion"
     r"|especialidad de educacion|estimulacion temprana|didactica|informatica educativa|tecnologia educativa"
     r"|(programa de )?complementacion (pedagogica|academica en educacion))"), "Educación"),
    (r"pedagogia|^matematica\W+computacion e informatica", "Educación"),   # formación docente sin "educación" en el nombre
    (r"^complementacion", "Complementación universitaria"),
    (r"inteligencia artificial", "Inteligencia Artificial"),
    (r"^artes liberales", "Humanidades"),
    (r"^ciencias (de la administracion aeroespacial|aeroespaciales|maritimas|militares|policiales)",
     "Ciencias Militares"),
    (r"^administracion\b.*\b(turis|hotel|hosteler)", "Turismo"),     # excepción: la primera disciplina no manda
    (r"^artes? (y )?diseno (grafico )?(empresarial)?", "Diseño Gráfico"),
    (r"^administracion de redes", "Ingeniería de Sistemas e Informática"),
    (r"^(arte culinario|gastronomia|ciencias culinarias|gestion e innovacion en gastronomia)", "Gastronomía"),
    (r"^(ingenieria )?agroindustria|^ingenieria en enologia", "Ingeniería de Industrias Alimentarias"),
    (r"^ciencias historico sociales", "Historia"),
    ((r"^(arte|artes|artista|musica|musico|danza|teatro|interpretacion musical|interprete|escultura|pintura|grabado"
     r"|ceramica|conservacion y restauracion|formacion artistica|composicion|canto|actuacion|folklore|musicolog"
     r"|direccion musical|creacion y produccion escenica|cinematografia)\b"), "Artes"),
    ((r"^(administracion|ciencias administrativas|ciencias de la administracion|gestion empresarial|gestion de empresas"
     r"|gestion$|gestion con mencion)"), "Administración"),
    ((r"^gestion (ambiental empresarial|de desarrollo global|de industrias creativas|de puertos|de recursos humanos"
     r"|de seguridad|publica)"), "Administración"),                 # carreras de gestión: en esencia administración
    (r"^ciencias sociales", "Sociología"),
    (r"^(contabilidad|ciencias contables|contaduria|auditoria|gestion tributaria)", "Contabilidad"),
    (r"^(banca|finanzas)", "Finanzas"),
    (r"^(economia|ciencias economicas)", "Economía"),
    (r"^ciencias? politicas?", "Ciencia Política"),
    ((r"^(ingenieria (de |en )?)?(sistemas|informatica)\b|^ingenieria de computacion y sistemas"
     r"|^ingenieria en computacion|^ingenieria (de|en) tecnologias? de (la )?informacion|^ingenieria de la informacion"),
     "Ingeniería de Sistemas e Informática"),
    (r"^ingenieria de (ciberseguridad|seguridad y auditoria informatica)", "Ingeniería de Ciberseguridad"),
    (r"^ciencias? de la computacion", "Ciencias de la Computación"),
    (r"^(ingenieria ambiental|ingenieria del medio ambiente|ingenieria en gestion ambiental)", "Ingeniería Ambiental"),
    (r"^(idiomas?|lenguas? extranjeras?|ingles)\b|^traduccion", "Idiomas y Traducción"),
    ((r"^(turismo|hoteleria|hosteleria|gestion en turismo|ecoturismo|ingenieria en ecoturismo|ciencias y artes de la "
     r"hospitalidad)"), "Turismo"),
    ((r"^(negocios (internacionales|globales)|international business|gestion de negocios internacionales"
     r"|comercio (y negocios internacionales|exterior))"), "Negocios Internacionales"),
    (r"^marketing", "Marketing"),
    (r"^arquitectura", "Arquitectura"),
    (r"^(agronomia|ingenieria agronom)", "Agronomía"),
    ((r"^(ingenieria (agraria|agroecologica|agroforestal|agricola|agropecuaria|en conservacion de suelos)"
     r"|ciencias agrarias)"), "Ingeniería Agraria"),
    (r"^antropologia", "Antropología"),
    (r"^arqueologia", "Arqueología"),
    (r"^(biologia|ciencias biologicas)", "Biología"),
    (r"^(biotecnologia|ingenieria biotecnologica|ingenieria en biotecnologia|genetica y biotecnologia)", "Biotecnología"),
    (r"^((ingenieria (en )?)?acui(cultura|cola)|ingenieria pesquera acuicola)", "Acuicultura"),
    (r"^(ingenieria pesquera|pesqueria|ingenieria industrial pesquera)", "Ingeniería Pesquera"),
    (r"^(ingenieria forestal|ciencias forestales|ingenieria en ecologia de bosques)", "Ingeniería Forestal"),
    ((r"^(ingenieria (de |en )?industrias? alimentarias?|industrias alimentarias|ingenieria alimentaria"
     r"|ingenieria de alimentos|ciencia de los alimentos)"), "Ingeniería de Industrias Alimentarias"),
    (r"^ingenieria quimica", "Ingeniería Química"),
    (r"^(ingenieria mecanic[oa]( y)? electrica|ingenieria electromecanica)", "Ingeniería Mecánica Eléctrica"),
    (r"^(ingenieria de (telecomunicaciones|redes)|ingenieria teleinformatica)", "Ingeniería de Telecomunicaciones"),
    (r"^(ingenieria de la energia|ingenieria energetica|ingenieria en energias renovables)", "Ingeniería de la Energía"),
    (r"^(ingenieria (en )?logistica|logistica|supply chain)", "Ingeniería Logística"),
    (r"^(ingenieria maritima|ingenieria de navegacion|ingenieria del transporte maritimo|ingenieria naval)", "Ingeniería Naval"),
    (r"^(ingenieria (de |en )?(higiene|seguridad)|ingenieria de seguridad)", "Ingeniería de Seguridad"),
    (r"^(ingenieria de gestion empresarial|ingenieria empresarial)", "Ingeniería Empresarial"),
    (r"^(ingenieria )?zootecn", "Zootecnia"),
    (r"^(matematicas?|ciencias fisico matematicas matematicas)", "Matemática"),
    (r"^(fisica|ciencias fisico matematicas fisica)", "Física"),
    (r"^(estadistica|ingenieria estadistica)", "Estadística"),
    (r"^(meteorologia|ingenieria meteorologica)", "Meteorología"),
    (r"^(lengua y literatura|literatura|linguistica)", "Lingüística y Literatura"),
    (r"^(bibliotecologia|ciencias de la informacion)", "Bibliotecología y Ciencias de la Información"),
    (r"^(teologia|ministerio pastoral)", "Teología"),
    (r"^(ciencias del deporte|ciencias de la actividad fisica)", "Ciencias del Deporte"),
    (r"^(estomatologia|odontologia|cirujano dentista)", "Odontología"),
    ((r"^(tecnologia medica|laboratorio|radiologia|terapia fisica|terapia de lenguaje|optometria"
     r"|tecnologia para urgencias medicas)"), "Tecnología Médica"),
    (r"^medicina veterinaria", "Medicina Veterinaria"),
    (r"^medicina( humana)?$|^medicina humana", "Medicina Humana"),
    (r"^(farmacia|ciencias farmaceuticas)", "Farmacia y Bioquímica"),
    (r"^derecho", "Derecho"),
    (r"^(ciencias de la comunicacion|comunicacion|ciencias y tecnologias de la comunicacion)", "Comunicación"),
    (r"^(psicologia|sicologia)", "Psicología"),
    (r"^enfermeria", "Enfermería"),
    (r"^obstetricia", "Obstetricia"),
    (r"^(nutricion|bromatologia|ciencias de la nutricion)", "Nutrición"),
    (r"^ciencia e ingenieria de los materiales", "Ingeniería de Materiales"),
    # Familias de una o pocas carreras que caben en una disciplina mayor (barrido de pregrado del 02/01/2027)
    ((r"^ingenieria administrativa|^relaciones industriales|^business analytics|^ingenieria en agronegocios"
     r"|^ingenieria de negocios agronomicos"), "Administración"),
    ((r"^ingenieria civil|^ingenieria de (la )?construccion|^gestion de la construccion"
     r"|^ingenieria hidraulica|^ingenieria topografica"), "Ingeniería Civil"),
    (r"^ingenieria de gestion minera", "Ingeniería de Minas"),
    (r"^computacion cientifica", "Ciencias de la Computación"),
    (r"^ingenieria (petroquimica|de petroleo)", "Ingeniería Química"),
    (r"^ingenieria geofisica", "Ingeniería Geológica"),
    (r"^ingenieria del agua", "Ingeniería Sanitaria"),
    (r"^ingenieria nuclear", "Ingeniería de la Energía"),
    (r"^ingenieria en recursos naturales renovables", "Ingeniería Forestal"),
    (r"^ciencias aeronauticas", "Ingeniería Aeronáutica"),
    (r"^bioingenieria", "Ingeniería Biomédica"),
    (r"^ingenieria en biosistemas", "Ingeniería Agraria"),
    (r"^ingenieria (de diseno computacional|en diseno e innovacion|en innovacion y diseno)", "Diseño"),
    (r"^(ecologia|microbiologia)", "Biología"),
    (r"^ingenieria fisica", "Física"),
    (r"^ingenieria geografica", "Geografía"),
    (r"^(ingenieria mecanica de fluidos|ingenieria automotriz)", "Ingeniería Mecánica"),
    (r"^ingenieria robotica", "Ingeniería Mecatrónica"),
    (r"^ingenieria de negocios$", "Ingeniería Empresarial"),
    (r"^ingenieria de la produccion", "Ingeniería Industrial"),
    (r"^(periodismo|publicidad)", "Comunicación"),
    (r"^politica\W+filosofia", "Ciencia Política"),
    (r"^toxicologia", "Farmacia y Bioquímica"),
    (r"^urbanismo", "Arquitectura"),
    (r"^archivistica", "Bibliotecología y Ciencias de la Información"),
    (r"^(diseno (profesional )?grafico|diseno digital publicitario|ingenieria de diseno grafico)", "Diseño Gráfico"),
    (r"^diseno (profesional )?de interiores", "Diseño de Interiores"),
    (r"^diseno industrial", "Diseño Industrial"),
    (r"^diseno", "Diseño"),
]
PREFIJO_FAMILIA = re.compile(r"^(?:programa(?: acad[eé]mico| de estudios)?(?: de| en)? |carrera(?: profesional)?(?: de| en)? "
                             r"|escuela profesional de |profesional en )+", re.IGNORECASE)
CORTE_FAMILIA = re.compile(r"\s+y\s+|\s+e\s+(?=[a-záéíóú])|,|:|;|\s+-\s+|-(?=[A-ZÁÉÍÓÚ])|\s+con\s+|\s+en\s+la\s+especialidad"
                           r"|\s+especialidad\b|\s+menci[oó]n\b|\(", re.IGNORECASE)

# Confianza y motivo de las decisiones automáticas, por resultado
DECISION_AUTO = {
    "exacto": ("alta", "nombre idéntico en el INEI"),
    "exacto_normalizado": ("alta", "mismas palabras en otro orden"),
    "exacto_otro_campo": ("alta", "nombre idéntico en otro campo del INEI"),
    "exacto_escuela_superior": ("alta", "nombre idéntico en una escuela superior del INEI"),
    "alta": ("alta", "nombre muy parecido en el mismo campo"),
    "carrera_base": ("media", "se usó la carrera base"),
    "no_esta_en_inei": ("media", "no está en el INEI: conserva su nombre"),
}

# Columnas que se escriben (las intermedias del emparejamiento se quedan en memoria)
ORDEN = ["nivel_academico", "codigo_grupo_3", "nombre_programa", "codigo_programa_homologado",
         "nombre_programa_homologado", "familia_carrera", "resultado", "decision_origen", "confianza_decision",
         "motivo_decision"]
# Campos de trabajo de cada combinación (los de ORDEN más los intermedios del emparejamiento)
CAMPOS = ORDEN + ["nivel_formacion_inei", "codigo_programa_inei", "codigo_campo_programa_inei", "nombre_programa_inei",
                  "puntaje", "segundo_puntaje", "mejor_candidato_inei", "nombre_programa_inei_otro_campo",
                  "codigo_campo_otro", "codigo_carrera_base", "nombre_carrera_base", "mencion"]

print(f"Run {RUN_ID} | modo={MODO}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Pasos del emparejamiento


def sin_tildes(texto):
    return unicodedata.normalize("NFKD", texto).encode("ascii", "ignore").decode().lower()


def normalizar_nombre(nombre):
    """Nombre comparable entre fuentes.

    'Maestría en Administración, Mención: Marketing (Virtual)' -> 'administracion mencion marketing'
    """
    texto = re.sub(r"\([^)]*\)", " ", sin_tildes(nombre or ""))
    texto = re.sub(r"[^a-z0-9]+", " ", texto).strip()
    sin_nivel, anterior = texto, None
    while sin_nivel != anterior:                       # "programa de segunda especialidad en ..." tiene dos prefijos
        anterior, sin_nivel = sin_nivel, PREFIJO_NIVEL.sub("", sin_nivel + " ").strip()
    palabras = [p for p in (sin_nivel or texto).split() if p not in PALABRAS_VACIAS]
    return " ".join(palabras) or texto


def nombre_base(nombre):
    """Carrera base: el nombre sin su especialidad, normalizado.

    'Educación Artística, Especialidad Danza' -> 'educacion artistica'; 'Administración y Ciencias Policiales' ->
    'administracion'. Corta en la primera ' y ', coma, dos puntos, guion, 'con mención', 'mención' o 'especialidad'.
    """
    texto = re.sub(r"\([^)]*\)", " ", sin_tildes(nombre or ""))
    corte = re.split(r"\s+y\s+|,|:|\s+-\s+|\s+con\s+mencion\b|\s+mencion\b|\s+(?:en\s+la\s+)?especialidad\b",
                     texto, maxsplit=1)[0]
    return normalizar_nombre(corte) if corte.strip() else None


def conjunto_palabras(nombre_normalizado):
    """Palabras de un nombre normalizado sin importar el orden ni las repetidas, sin las que no distinguen."""
    return frozenset(nombre_normalizado.split()) - IGNORAR_EN_CONJUNTO


def huella_fuentes():
    """Huella de las cargas de Plata que usa el emparejamiento: cambia si alguna tabla de entrada se recargó."""
    tablas = sorted({f[0] for f in FUENTES} | {PROGRAMAS_INEI})
    cargas = {t: sorted(r[0] for r in spark.table(t).select("_run_id_plata").distinct().collect()) for t in tablas}
    return hashlib.sha256(json.dumps(cargas, sort_keys=True).encode()).hexdigest()


def sin_cambios(huella):
    if MODO != "incremental" or not spark.catalog.tableExists(SALIDA):
        return False
    return spark.table(SALIDA).filter(F.col("_huella_fuentes") == huella).limit(1).count() > 0


def programas_tuni():
    """Combinaciones distintas de nivel, campo y nombre de programa en las bases de Tuni, con sus bases de origen."""
    partes = [spark.table(t).select(F.lit(etiqueta).alias("fuente"), F.col(nivel).alias("nivel_academico"),
                                    F.col(campo).alias("codigo_grupo_3"), F.col(nombre).alias("nombre_programa"))
              for t, etiqueta, nivel, campo, nombre in FUENTES]
    todas = reduce(lambda a, b: a.unionByName(b), partes).filter(F.col("nombre_programa").isNotNull())
    distintas = (todas.groupBy("nivel_academico", "codigo_grupo_3", "nombre_programa")
                 .agg(F.concat_ws(", ", F.array_sort(F.collect_set("fuente"))).alias("fuentes")))
    # Nivel del INEI: hay pocos niveles distintos, se arma un mapa pequeño
    niveles = [r[0] for r in distintas.select("nivel_academico").distinct().collect() if r[0] is not None]
    mapa = spark.createDataFrame([(n, NIVELES.get(sin_tildes(n))) for n in niveles],
                                 "nivel_academico string, nivel_formacion_inei string")
    return distintas.join(F.broadcast(mapa), "nivel_academico", "left")


def candidatos_inei():
    """Programas del INEI de universidad, agrupados por (nivel, campo) y por nivel, con su nombre normalizado.

    Si dos programas del mismo grupo quedan con el mismo nombre normalizado, se queda el de código menor.
    """
    anio = spark.table(PROGRAMAS_INEI).agg(F.max("_periodo")).first()[0]
    todas = (spark.table(PROGRAMAS_INEI).filter(F.col("_periodo") == anio)
             .select("tipo_institucion", "nivel_formacion", "codigo_campo_detallado", "codigo_programa",
                     "codigo_campo_programa", "nombre_programa")
             .orderBy("codigo_campo_programa").collect())
    filas = [f for f in todas if f["tipo_institucion"] == TIPO_INSTITUCION]
    # Escuelas superiores (pregrado): un programa por conjunto de palabras, el de código menor
    escuelas = {}
    for f in todas:
        if f["tipo_institucion"] in OTRAS_INSTITUCIONES and f["nivel_formacion"] in NIVELES_CARRERA_BASE:
            escuelas.setdefault(conjunto_palabras(normalizar_nombre(f["nombre_programa"])), f)
    por_campo, veces = {}, {}
    for f in filas:
        clave = normalizar_nombre(f["nombre_programa"])
        por_campo.setdefault((f["nivel_formacion"], f["codigo_campo_detallado"]), {}).setdefault(clave, f)
        veces.setdefault((f["nivel_formacion"], clave, f["codigo_campo_detallado"]), []).append(f)
    # Por nivel, un solo programa por nombre: el del campo donde el INEI repite más ese nombre y, si empatan,
    # el de código menor. Así el mismo nombre cae siempre en el mismo código cuando se busca fuera de su campo.
    por_nivel = {}
    for (nivel, clave, _), programas in veces.items():
        actual = por_nivel.setdefault(nivel, {}).get(clave)
        candidato = (len(programas), programas[0])
        if actual is None or (candidato[0], -int(candidato[1]["codigo_campo_programa"])) > (
                actual[0], -int(actual[1]["codigo_campo_programa"])):
            por_nivel[nivel][clave] = candidato
    por_nivel = {n: {c: v[1] for c, v in d.items()} for n, d in por_nivel.items()}
    listas = lambda grupos: {k: (list(v), list(v.values())) for k, v in grupos.items()}
    return anio, listas(por_campo), {k: (list(v), list(v.values()), v) for k, v in por_nivel.items()}, escuelas


def emparejar(fila, por_campo, por_nivel, escuelas):
    """Mejor programa del INEI para una combinación de Tuni, dentro de su nivel y su campo de 3 dígitos."""
    consulta = normalizar_nombre(fila["nombre_programa"])
    nivel, campo = fila["nivel_formacion_inei"], fila["codigo_grupo_3"]
    r = fila.asDict()
    r.update({c: None for c in CAMPOS if c not in r})
    alertas = []

    nombres, programas = por_campo.get((nivel, campo), ([], []))
    mejores = process.extract(consulta, nombres, scorer=fuzz.token_sort_ratio, limit=2) if nombres else []
    if not mejores:
        r["resultado"] = "sin_candidatos"
    else:
        _, puntaje, i = mejores[0]
        r["puntaje"] = round(float(puntaje), 1)
        r["segundo_puntaje"] = round(float(mejores[1][1]), 1) if len(mejores) > 1 else None
        if nombres[i] == consulta:
            r["resultado"] = "exacto"
        elif puntaje >= UMBRAL_ALTA:
            r["resultado"] = "alta"
        elif puntaje >= UMBRAL_MEDIA:
            r["resultado"] = "media"
        else:
            r["resultado"] = "sin_pareja"
        elegido = programas[i]
        if r["resultado"] == "sin_pareja":
            r["mejor_candidato_inei"] = elegido["nombre_programa"]
        else:
            r.update(codigo_programa_inei=elegido["codigo_programa"],
                     codigo_campo_programa_inei=elegido["codigo_campo_programa"],
                     nombre_programa_inei=elegido["nombre_programa"])
            if r["resultado"] != "exacto" and r["segundo_puntaje"] is not None \
                    and r["puntaje"] - r["segundo_puntaje"] < 2:
                alertas.append("empate_de_candidatos")

    # Pendiente con las mismas palabras que un programa de su campo (otro orden o palabras repetidas): se acepta
    conjunto = conjunto_palabras(consulta)
    if r["resultado"] in PENDIENTES and conjunto:
        iguales = [i for i, n in enumerate(nombres) if conjunto_palabras(n) == conjunto]
        if iguales:
            elegido = programas[iguales[0]]                    # vienen ordenados por código: gana el menor
            r.update(resultado="exacto_normalizado", puntaje=100.0, segundo_puntaje=None, mejor_candidato_inei=None,
                     codigo_programa_inei=elegido["codigo_programa"],
                     codigo_campo_programa_inei=elegido["codigo_campo_programa"],
                     nombre_programa_inei=elegido["nombre_programa"])
            alertas = ["mismas_palabras_otro_orden"]

    # Sin nombre exacto en su campo: si el mismo nombre está en otro campo del mismo nivel, se toma esa pareja
    nombres_n, programas_n, exactos_n = por_nivel.get(nivel, ([], [], {}))
    exacto_otro = exactos_n.get(consulta) if r["resultado"] not in ("exacto", "exacto_normalizado") else None
    if exacto_otro is not None and exacto_otro["codigo_campo_detallado"] != campo:
        r.update(resultado="exacto_otro_campo", puntaje=100.0, segundo_puntaje=None, mejor_candidato_inei=None,
                 codigo_programa_inei=exacto_otro["codigo_programa"],
                 codigo_campo_programa_inei=exacto_otro["codigo_campo_programa"],
                 nombre_programa_inei=exacto_otro["nombre_programa"],
                 nombre_programa_inei_otro_campo=exacto_otro["nombre_programa"],
                 codigo_campo_otro=exacto_otro["codigo_campo_detallado"])
        alertas = ["campo_distinto_al_inei"]

    # Sin pareja alta en su campo: ¿hay una parecida en otro campo del mismo nivel? (solo alerta)
    elif r["resultado"] not in ("exacto", "exacto_normalizado", "alta"):
        otro = (process.extractOne(consulta, nombres_n, scorer=fuzz.token_sort_ratio, score_cutoff=UMBRAL_ALTA)
                if nombres_n else None)
        if otro and programas_n[otro[2]]["codigo_campo_detallado"] != campo:
            r["nombre_programa_inei_otro_campo"] = programas_n[otro[2]]["nombre_programa"]
            r["codigo_campo_otro"] = programas_n[otro[2]]["codigo_campo_detallado"]
            alertas.append("pareja_en_otro_campo")

    # Pregrado pendiente con las mismas palabras que un programa de una escuela superior del INEI: se toma ese código
    escuela = escuelas.get(conjunto) if nivel in NIVELES_CARRERA_BASE and r["resultado"] in PENDIENTES else None
    if escuela is not None:
        r.update(resultado="exacto_escuela_superior", puntaje=100.0, segundo_puntaje=None, mejor_candidato_inei=None,
                 codigo_programa_inei=escuela["codigo_programa"],
                 codigo_campo_programa_inei=escuela["codigo_campo_programa"],
                 nombre_programa_inei=escuela["nombre_programa"])
        alertas = [a for a in alertas if a != "empate_de_candidatos"] + ["programa_de_escuela_superior"]

    # Pregrado sin pareja confiable: se busca la carrera base (sin la especialidad) en el mismo nivel y campo
    if nivel in NIVELES_CARRERA_BASE and r["resultado"] in ("media", "sin_pareja", "sin_candidatos"):
        base = nombre_base(fila["nombre_programa"])
        if base and base != consulta and base in nombres:
            elegido = programas[nombres.index(base)]
            r.update(resultado="carrera_base", puntaje=round(float(fuzz.token_sort_ratio(consulta, base)), 1),
                     segundo_puntaje=None, mejor_candidato_inei=None,
                     codigo_programa_inei=elegido["codigo_programa"],
                     codigo_campo_programa_inei=elegido["codigo_campo_programa"],
                     nombre_programa_inei=elegido["nombre_programa"])
            alertas = [a for a in alertas if a != "empate_de_candidatos"] + ["se_uso_carrera_base"]
    r["_alertas"] = "; ".join(alertas) or None
    return r


def codigo_propio(nivel, clave):
    """Código estable de una carrera que no está en el INEI: 'NI' + 8 caracteres de la huella de su nivel y nombre."""
    return "NI" + hashlib.sha256(f"{nivel}|{clave}".encode()).hexdigest()[:8].upper()


def aplicar_correcciones(filas, anio):
    """Aplica las decisiones manuales. Devuelve cuántas se aplicaron y las que no encontraron su código o su fila."""
    codigos = [c[3] for c in CORRECCIONES if c[3]]
    inei = {r["codigo_campo_programa"]: r for r in spark.table(PROGRAMAS_INEI)
            .filter((F.col("_periodo") == anio) & F.col("codigo_campo_programa").isin(codigos))
            .select("codigo_campo_programa", "codigo_programa", "nombre_programa").distinct().collect()}
    por_llave = {(f["nivel_academico"], f["codigo_grupo_3"], f["nombre_programa"]): f for f in filas}
    aplicadas, fallidas = 0, []
    for nivel, campo, nombre, codigo, propio, confianza, motivo, origen in CORRECCIONES:
        f = por_llave.get((nivel, campo, nombre))
        if f is None or (codigo and codigo not in inei):
            fallidas.append(f"{nombre} ({'sin fila en Tuni' if f is None else 'código ' + codigo + ' no existe'})")
            continue
        f.update(puntaje=None, segundo_puntaje=None, mejor_candidato_inei=None, nombre_programa_inei_otro_campo=None,
                 codigo_campo_otro=None, _alertas="correccion_manual", decision_origen=origen,
                 confianza_decision=confianza, motivo_decision=motivo)
        if codigo:
            f.update(resultado="correccion_manual", codigo_programa_inei=inei[codigo]["codigo_programa"],
                     codigo_campo_programa_inei=codigo, nombre_programa_inei=inei[codigo]["nombre_programa"])
        elif not propio:
            f.update(resultado="no_clasificado", codigo_programa_inei=None, codigo_campo_programa_inei=None,
                     nombre_programa_inei=None, nombre_programa_homologado=None, codigo_programa_homologado=None)
            f["_alertas"] = "correccion_manual; no_clasificado"
        else:
            f.update(resultado="no_esta_en_inei", codigo_programa_inei=None, codigo_campo_programa_inei=None,
                     nombre_programa_inei=None, nombre_programa_homologado=propio,
                     codigo_programa_homologado=codigo_propio(f["nivel_formacion_inei"], normalizar_nombre(propio)))
            f["_alertas"] = "correccion_manual; no_esta_en_inei"
        aplicadas += 1
    return aplicadas, fallidas


def homologar(filas, por_nivel):
    """Carrera homologada de cada combinación: la del INEI si la pareja es confiable, o la propia si no está en el INEI.

    Las carreras nuevas se agrupan por nivel y nombre normalizado: todas sus variantes comparten un nombre (la variante
    más corta) y un código propio estable ('NI' + 8 caracteres de su huella), así Oro las une igual que las del INEI.
    """
    nuevas = {}
    for f in filas:
        if f["resultado"] in CONFIABLES:
            f["codigo_programa_homologado"] = f["codigo_campo_programa_inei"]
            f["nombre_programa_homologado"] = f["nombre_programa_inei"]
        elif f["resultado"] in PENDIENTES:
            consulta = normalizar_nombre(f["nombre_programa"])
            nombres_inei = por_nivel.get(f["nivel_formacion_inei"], ([], [], {}))[0]
            if any(t.search(consulta) and not any(t.search(n) for n in nombres_inei) for t in TEMAS_NUEVOS):
                nuevas.setdefault((f["nivel_formacion_inei"], consulta), []).append(f)
            elif f["codigo_grupo_3"] == CAMPO_MILITAR and consulta not in EXCLUIR_MILITAR:
                f["_alertas"] = "; ".join([a for a in (f["_alertas"] or "").split("; ") if a]
                                          + ["formacion_militar_policial"])
                clave = (nombre_base(f["nombre_programa"]) or consulta
                         if f["nivel_formacion_inei"] in NIVELES_CARRERA_BASE else consulta)
                nuevas.setdefault((f["nivel_formacion_inei"], clave), []).append(f)
    for (nivel, clave), grupo in nuevas.items():
        nombre = min((f["nombre_programa"] for f in grupo), key=lambda t: (len(t), t))
        codigo = codigo_propio(nivel, clave)
        for f in grupo:
            f.update(resultado="no_esta_en_inei", codigo_programa_homologado=codigo, nombre_programa_homologado=nombre,
                     codigo_programa_inei=None, codigo_campo_programa_inei=None, nombre_programa_inei=None)
            f["_alertas"] = "; ".join([a for a in (f["_alertas"] or "").split("; ") if a] + ["no_esta_en_inei"])
    return filas


def separar_mencion(nombre):
    """(base, mención) de un nombre: 'Maestría en Derecho con mención en Derecho Civil' -> ('Maestría en Derecho',
    'Derecho Civil'). Sin mención -> (nombre, None)."""
    partes = PATRON_MENCION.split(re.sub(r"\([^)]*\)", " ", nombre or ""), maxsplit=1)
    base = partes[0].strip(" ,;-")
    mencion = partes[1].strip(" ,;-") if len(partes) > 1 else ""
    return (base, mencion) if base and mencion and normalizar_nombre(base) else (nombre, None)


def buscar_base(nivel, campo, base, por_campo, por_nivel):
    """Programa del INEI con el nombre exacto de la base: primero en su campo, luego en otro campo del mismo nivel."""
    clave = normalizar_nombre(base)
    nombres, programas = por_campo.get((nivel, campo), ([], []))
    if clave in nombres:
        return programas[nombres.index(clave)], False
    otro = por_nivel.get(nivel, ([], [], {}))[2].get(clave)
    return otro, otro is not None


def carrera_base_y_mencion(filas, por_campo, por_nivel):
    """Llena la carrera base y la mención; en posgrado, las pendientes con mención se homologan por su base."""
    for f in filas:
        if f["resultado"] == "no_clasificado":
            continue
        nivel = f["nivel_formacion_inei"]
        referencia = f["nombre_programa_homologado"] or f["nombre_programa"]
        base, mencion = separar_mencion(referencia) if nivel != "Segunda especialidad" else (referencia, None)
        if mencion is None:                                   # sin mención: la base es la propia carrera homologada
            f.update(codigo_carrera_base=f["codigo_programa_homologado"],
                     nombre_carrera_base=f["nombre_programa_homologado"])
            continue
        if nivel in NIVELES_POSGRADO and normalizar_nombre(base) in BASES_GENERICAS:
            base = PREFIJO_VISIBLE[nivel] + mencion          # "Maestría en Ciencias, mención Química" -> Química
        campo = (f["codigo_campo_programa_inei"] or "")[:3] or f["codigo_grupo_3"]
        programa, otro_campo = buscar_base(nivel, campo, base, por_campo, por_nivel)
        if programa is not None:
            codigo, nombre = programa["codigo_campo_programa"], programa["nombre_programa"]
        else:
            codigo, nombre = codigo_propio(nivel, normalizar_nombre(base)), base
        f.update(codigo_carrera_base=codigo, nombre_carrera_base=nombre, mencion=mencion)

        if nivel in NIVELES_POSGRADO and f["resultado"] in PENDIENTES:
            alertas = [a for a in (f["_alertas"] or "").split("; ") if a and a != "empate_de_candidatos"]
            if programa is not None:
                f["resultado"] = "carrera_base"
                alertas += ["se_uso_carrera_base"] + (["carrera_base_otro_campo"] if otro_campo else [])
            else:
                f["resultado"] = "no_esta_en_inei"
                alertas += ["base_propia", "no_esta_en_inei"]
            f.update(codigo_programa_homologado=codigo, nombre_programa_homologado=nombre,
                     _alertas="; ".join(alertas))
    return filas


def marcar_decisiones(filas):
    """Origen, confianza y motivo de cada fila: las manuales ya los traen; las automáticas, según su resultado."""
    for f in filas:
        if f.get("decision_origen"):
            continue
        if f["resultado"] in PENDIENTES:
            f.update(decision_origen="pendiente", confianza_decision=None, motivo_decision="pendiente de revisión")
            continue
        confianza, motivo = DECISION_AUTO[f["resultado"]]
        alertas = (f["_alertas"] or "").split("; ")
        if "formacion_militar_policial" in alertas:
            motivo = "formación militar o policial: no está en el INEI"
        elif "base_propia" in alertas:
            motivo = "su carrera base no está en el INEI"
        elif "carrera_base_otro_campo" in alertas:
            motivo = "se usó la carrera base (en otro campo del INEI)"
        f.update(decision_origen="auto", confianza_decision=confianza, motivo_decision=motivo)
    return filas


def familia_carrera(nombre, codigo):
    """Familia de una carrera de pregrado: la primera regla de FAMILIAS que calce o, si ninguna calza, el nombre hasta
    su especialidad. Las carreras propias ("NI...") conservan su nombre completo."""
    limpio = PREFIJO_FAMILIA.sub("", (nombre or "").strip())
    texto = re.sub(r"\s+", " ", re.sub(r"[^a-z0-9 ]", " ", sin_tildes(limpio))).strip()
    for patron, familia in FAMILIAS:
        if re.search(patron, texto):
            return familia
    if (codigo or "").startswith("NI"):
        return limpio
    base = CORTE_FAMILIA.split(limpio, maxsplit=1)[0].strip(" .")
    return base[:1].upper() + base[1:] or None


def agregar_familias(filas):
    """Solo pregrado: el análisis compara universidades por familia de carrera."""
    for f in filas:
        if f["nivel_formacion_inei"] not in NIVELES_CARRERA_BASE:
            f["familia_carrera"] = None
        elif f["resultado"] == "no_clasificado":
            f["familia_carrera"] = "No clasificado"
        elif "formacion_militar_policial" in (f["_alertas"] or ""):
            f["familia_carrera"] = "Ciencias Militares"            # formación de oficiales (campo 031)
        else:
            f["familia_carrera"] = familia_carrera(f["nombre_programa_homologado"], f["codigo_programa_homologado"])
    return filas


ESQUEMA_SALIDA = (
    "nivel_academico string, codigo_grupo_3 string, nombre_programa string, codigo_programa_homologado string, "
    "nombre_programa_homologado string, familia_carrera string, resultado string, decision_origen string, "
    "confianza_decision string, motivo_decision string, _alertas string")


def procesar():
    huella = huella_fuentes()
    if sin_cambios(huella):
        return {"estado": "SIN_CAMBIOS", "periodos": ""}
    anio, por_campo, por_nivel, escuelas = candidatos_inei()

    tuni = (programas_tuni().withColumn("_periodo", F.lit(anio)).withColumn("_run_id", F.lit(huella))).cache()
    reglas = reglas_obligatorias(["codigo_grupo_3", "nivel_academico"])
    reglas.update({
        "nivel_sin_equivalencia": "nivel_academico IS NOT NULL AND nivel_formacion_inei IS NULL",
        "codigo_con_formato_invalido": "codigo_grupo_3 IS NOT NULL AND NOT codigo_grupo_3 RLIKE '^[0-9]{3}$'",
    })
    validos, rechazados = separar_cuarentena(tuni, reglas)

    # Pocas miles de combinaciones: la similitud se calcula en el driver con rapidfuzz
    columnas = [c.split()[0] for c in ESQUEMA_SALIDA.split(", ")]
    filas = [emparejar(f, por_campo, por_nivel, escuelas) for f in validos.drop("_periodo", "_run_id").collect()]
    correcciones, fallidas = aplicar_correcciones(filas, anio)
    filas = marcar_decisiones(carrera_base_y_mencion(homologar(filas, por_nivel), por_campo, por_nivel))
    filas = agregar_familias(filas)
    resultado = spark.createDataFrame([tuple(f.get(c) for c in columnas) for f in filas], ESQUEMA_SALIDA)

    salida = resultado.withColumn("_periodo", F.lit(anio)).withColumn("_run_id", F.lit(huella))
    salida = agregar_auditoria(salida, RUN_ID).withColumnRenamed("_run_id_bronce", "_huella_fuentes")
    tecnicas = ["_periodo", "_alertas", "_huella_fuentes", "_run_id_plata", "_procesado_en"]
    escribir_tabla(salida.select(*ORDEN, *tecnicas), SALIDA)          # tabla de referencia: se reemplaza completa
    guardar_cuarentena(rechazados, SALIDA, [anio], RUN_ID)
    mantener_tabla(spark, SALIDA)

    por_resultado, por_decision = {}, {}
    for f in filas:
        por_resultado[f["resultado"]] = por_resultado.get(f["resultado"], 0) + 1
        clave = f"{f['decision_origen']}_{f['confianza_decision'] or 'sin_confianza'}"
        por_decision[clave] = por_decision.get(clave, 0) + 1
    alertas = {}
    for f in filas:
        for a in (f["_alertas"] or "").split("; "):
            if a:
                alertas[a] = alertas.get(a, 0) + 1
    orden_res = ["correccion_manual", "exacto", "exacto_normalizado", "exacto_otro_campo", "exacto_escuela_superior",
                 "alta", "carrera_base", "no_esta_en_inei", "no_clasificado", "media", "sin_pareja", "sin_candidatos"]
    conteos = {"estado": "OK", "periodos": anio, "filas_bronce": tuni.count(), "filas_plata": len(filas),
               "copias_exactas": 0, "duplicados": 0, "cuarentena": rechazados.count(), "valores_anulados": 0,
               "filas_con_alertas": sum(1 for f in filas if f["_alertas"]),
               "detalle_alertas": "; ".join([f"{k}: {por_resultado.get(k, 0)}" for k in orden_res]
                                            + [f"decision_{k}: {v}" for k, v in sorted(por_decision.items())]
                                            + [f"{k}: {v}" for k, v in sorted(alertas.items())]
                                            + [f"correcciones_aplicadas: {correcciones}"]
                                            + [f"familias_pregrado: {len({f['familia_carrera'] for f in filas} - {None})}"]
                                            + [f"correccion_no_aplicada: {x}" for x in fallidas])}
    tuni.unpersist()
    return conteos

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Ejecución
inicio = datetime.now()
try:
    fila = procesar()
except Exception as e:  # noqa: BLE001  (se registra en el log y se decide al final si el notebook falla)
    fila = {"estado": "ERROR", "error": str(e)[:2000]}
fin = datetime.now()
fila.update({"run_id": RUN_ID, "tabla": SALIDA, "modo": MODO, "inicio": inicio, "fin": fin,
             "segundos": int((fin - inicio).total_seconds())})
registrar_log(spark, fila)
print(f"{SALIDA}: {fila['estado']} | {fila.get('filas_plata', '-')} combinaciones | {fila['segundos']} s")
if fila.get("detalle_alertas"):
    print("   ", fila["detalle_alertas"])
if fila["estado"] == "ERROR":
    print("   error:", fila["error"][:300])

resumen = {"run_id": RUN_ID, "modo": MODO, "estado": fila["estado"]}
if fila["estado"] == "ERROR" and fallar_con_errores.strip().lower() == "true":
    raise RuntimeError(f"Emparejamiento con errores: {json.dumps(resumen, ensure_ascii=False)}")
notebookutils.notebook.exit(json.dumps(resumen, ensure_ascii=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
