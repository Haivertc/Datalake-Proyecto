# Comparación con el starter del profesor

El starter está en `docs/starter_datalake_proyecto/datalake_proyecto/`. Este
documento compara, script por script, lo que hace el del profesor, lo que hace
el nuestro y lo que agregamos.

Las dos prácticas se corrieron con los mismos 8 comandos del README del starter;
las salidas completas están en `evidencias/comparacion_starter/`:

- `practica_nuestros_scripts.txt`: los comandos del README del starter, tal cual, con nuestros scripts. Los 6 primeros son también la práctica de nuestro README.
- `practica_scripts_del_starter.txt`: los mismos comandos con los scripts del starter.
- `q8_starter_vs_nuestro.txt`: el q8 del starter y el nuestro, sobre nuestro lago.

## Script por script

| Script | Starter (profesor) | Nuestro | Qué agregamos |
|---|---|---|---|
| `generate_requests.py` | Sesiones sintéticas con `--sessions-per-day`. Un registro por módulo con el mismo `trace_id`, rutas internas (`/auth/login`, `/cursos`), un incidente (materias caído) y el último cupo del curso 7 (20 intentos). La réplica idempotente responde 200 con `IdempotentReplay` | Mismo formato que los middlewares **reales** (14 campos, mitad con prefijo `DLK `, ruido de morgan/Spring/eventos JSON, 2 líneas inválidas). Trazas por acción con tiempos anidados (`Call` + `render`) y estado de cupos | Motor por eventos en orden temporal, población, catálogo de acciones y sesiones (base del simulador). Las réplicas responden 201 sin llamar a Materias, como el módulo real de Inscripciones |
| `collector.py` | JSONL → Parquet con `ds.write_dataset` (hive), micro-lotes por corrida, cuarentena en `quarantine/date=<hoy>/<lote>.jsonl` con `scrub_line`. Hash `sha256(sal:valor)[:12]`. Normaliza ids a `{id}` (numéricos o hex de 12+) | Valida los 14 campos y tipos; acepta líneas con o sin `DLK ` e ignora el ruido. Salta archivos que se siguen escribiendo, descarta OPTIONS y limpia cuerpo y query según la política. Hash `sha256(sal+id)[:16]` y ruta con `:id` (24 hex, numérico o UUID) | **Nombres `part-<hash del RAW>-<n>`**: reanudar no duplica filas. Además: `.jsonl.gz`, `--min-age-seconds`, `--purge-quarantine-days`, `body_kind` y query redactada. **Desde la alineación:** cuarentena con `scrub_line` (contraseñas, tokens, correos y JWT; 2000 caracteres), `LOG_SALT` como alias y columnas `estudiante_id`/`curso_id` |
| `redaction_policy.json` | `permitidos` por endpoint, `campos_prohibidos_siempre`, `pseudonimizar_campos` (`usuario` en el login), `max_body_chars` | `permitidos` para todas las rutas reales de los 5 repos, `prohibidos` y `prohibidos_si_contiene` | Política completa y justificada en el README. El login no guarda campos (el middleware ya manda `<omitido>`, como recomienda la guía), los textos con forma de correo se redactan y la query también se limpia |
| `compact.py` | Une cada carpeta (`--min-files`, `--include-today`), verifica el conteo antes de borrar y nombra `part-compact-<aleatorio>` | Une los días anteriores a `--today`, ordenado por `ts`; nombre `part-compact-<hash de las entradas>` | **Idempotente** (una segunda corrida no cambia nada), une datos tardíos con el compactado anterior y rellena con nulos las columnas que falten en archivos viejos |
| `upload.py` | `local`, `aws`, `azure`, `gcp`, `ibm`; `--prune`, `--dry-run`, `--prefix`. Credenciales de la cadena de AWS (incluye `~/.aws` o el rol) | `aws` y **`local`** (desde la alineación); `azure`, `gcp` e `ibm` responden "no implementado". Credenciales **solo** por variables de entorno | Solo recorre `lake/` (raw, quarantine y processed nunca entran), no vuelve a subir lo que ya está con el mismo tamaño, y `--prune` se limita a las particiones locales |
| `queries.py` | q1 a q9 (rutas, hora, embudo de 4 pasos, latencia por ruta, 5xx por día, caché, último cupo por curso, q8 de idempotencia, q9 de privacidad), `--trace`, `--day`, `--glob` (lee del bucket con httpfs) y prueba de poda | q1 a q10 de nuestro enunciado (rutas con p50/p95, estados por ruta, embudo **ordenado**, latencia y errores por servicio, hora, error_type, último cupo por curso y minuto, **q8 del starter**, q9 más estricta y q10 con las claves repetidas), `--trace`, `--export` CSV y `--desde`/`--hasta` | **q8 que no confunde réplicas con duplicados** (ver abajo). q9 también revisa la query y que no exista la columna `user_id`. Todo es exportable a CSV |
| `report.py` | Por zona: raw+processed, lake y quarantine; tamaño medio y relación Parquet/JSONL | Por partición (día y servicio) y en total: archivos, filas (de los metadatos), tamaño y tamaño medio | Detalle por partición, que es lo que muestra el problema de archivos pequeños. *No tenemos* la fila de raw/quarantine ni la relación JSONL→Parquet del starter |
| `retention.py` | Borra carpetas year/month/day más viejas que `--days`; simula por defecto, `--apply` borra | **Nuevo, misma interfaz** (`--root`, `--days`, `--today`, `--apply`) | Borra también las carpetas de mes y año que quedan vacías |
| `requirements.txt` | pyarrow, duckdb y el SDK de la nube (comentado) | pyarrow, duckdb, boto3, pytest | — |
| *(solo nuestro)* `lakelib.py` | — | Esquema fijo, contrato de entrada, normalización de rutas, política, hash, `scrub_line`, `extract_ids` | Un solo lugar para las reglas que usan todos los scripts |
| *(solo nuestro)* `fetch_cloudwatch.py` | — (el README del starter dice "el servicio de logs de su nube exporta a archivos") | Baja de CloudWatch Logs solo lo nuevo (punto de control por grupo) a `raw/` | Puente entre ECS/awslogs y el colector |
| *(solo nuestro)* `generate_semestre.py`, `analisis_semestre.py` | — | Simulador del semestre (paso 7) y su verificación | Calendario, picos, carga por minuto, réplicas fijas y `SUPUESTOS.md` |
| *(solo nuestro)* `export_agregados.py`, `build_dashboard.py` | — | Artefacto de analítica (paso 8) | Dashboard autocontenido con 6 vistas, filtros y hallazgos calculados |
| *(solo nuestro)* `tests/` | — | 88 tests con pytest | Limpieza anidada, cuarentena, reanudación, compactación idempotente, upload, q8, q9, `--trace`, simulador y dashboard |

## Resultados de la misma práctica

| | Starter | Nuestro |
|---|---|---|
| Generador (seed 7, 3 días) | 26 985 registros en 432 archivos, 95 sucios | 23 999 líneas DLK en 459 archivos, 2 inválidas, 490 líneas de ruido y 1037 OPTIONS |
| Colector | 26 890 válidas, 95 a cuarentena (55 sin `ts`, 40 JSON roto), 90 micro-lotes | 22 962 válidas, 2 a cuarentena, 471 Parquet |
| report.py antes | lake: 107 archivos, 1.3 MB, 12.2 KB por archivo | 15 particiones, 471 archivos, 3.2 MB, 6.9 KB por archivo |
| compact.py | 15 carpetas, 107 → 15 archivos | 15 particiones, 471 → 15 archivos |
| report.py después | 15 archivos, 664.6 KB, 44.3 KB por archivo | 15 archivos, 648.7 KB, 43.2 KB por archivo |
| q8 (idempotencia) | 0 | 0, con 25 réplicas reconocidas |
| q9 (privacidad) | 0 | 0 (cuerpo, query y columna `user_id`) |
| upload `--cloud local` | 15 archivos subidos | 15 archivos subidos |
| retention `--days 1 --today 2026-11-18` | "borraría day=16", 1 carpeta | "borraría day=16", 1 carpeta |

Nosotros escribimos más archivos antes de compactar porque cada RAW horario da
sus propios bloques (esa es la garantía de no duplicar al reanudar). Después de
compactar, los dos quedan en un archivo por partición y con tamaños parecidos.

## q8: por qué el del starter no sirve tal cual con nuestro sistema

El q8 del starter cuenta las claves con más de un 201 en `inscripciones`. En su
generador, la réplica idempotente responde **200** con
`error_type = 'IdempotentReplay'`, así que nunca suma. En nuestro módulo real de
Inscripciones, en cambio, la réplica responde **201**: lo único que la marca es
la cabecera `Idempotent-Replayed: true`, y no llega al log.

- **Sobre nuestro lago de práctica:** el q8 del starter da **25** (falsos positivos); el nuestro da **0**.
- **Cómo se reconoce la réplica:** una creación real siempre reserva cupo en Materias (`POST .../reservar-cupo` 200) dentro de la **misma traza**, y la réplica no llama a Materias.
- **Qué cuenta nuestro q8:** las claves con más de una creación real según esa evidencia. También descuenta cualquier línea con `error_type = 'IdempotentReplay'`, por si el middleware empieza a emitirlo.
- **Por qué no sirve "misma clave y mismo resultado":** esa regla no distingue una réplica de un duplicado real, porque los dos se ven como dos 201 con la misma clave. Con ella q8 daría 0 siempre.

**Límite:** si se perdiera la línea de Materias de una creación real (por ejemplo,
un corte en CloudWatch), esa creación contaría como réplica y q8 podría quedarse
corto. El cambio mínimo que lo resuelve, en el módulo de Inscripciones, es el
siguiente: en `src/controllers/inscripciones.controller.js`, donde hoy se hace
`if (replayed) res.set('Idempotent-Replayed', 'true')`, agregar
`res.locals.errorType = 'IdempotentReplay'`. El middleware ya copia
`res.locals.errorType` a `error_type`, y nuestro q8 ya lo tiene en cuenta.

## Diferencias de esquema que conviene conocer

| | Starter | Nuestro |
|---|---|---|
| Ruta normalizada | `/api/estudiantes/{id}/detalle` | `/api/estudiantes/:id/detalle` |
| `user_hash` | `sha256("sal:" + id)[:12]` | `sha256(sal + id)[:16]` |
| `estudiante_id`, `curso_id` | `int64` | texto (los estudiantes tienen ids ObjectId de 24 hex) |
| Caché | Columna `cache`, de `response_body.cache` | Nuestros middlewares no registran el cuerpo de la respuesta; los aciertos se deducen por traza (un GET de catálogo sin línea de Materias es un HIT; ver `export_agregados.py`) |
| Cuerpo | `body_kind` (`json`, `binary`, `none`) y `body_truncated` | `body_kind` (`json`, `binario`, `omitido`, `demasiado_grande`, `vacio`); no truncamos porque los middlewares ya cortan en 16 KB |
| Particiones | `year`, `month`, `day` y `service` como texto, fuera del archivo | Igual (hive), también fuera del archivo |
