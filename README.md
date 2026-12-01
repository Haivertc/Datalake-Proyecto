# Datalake de peticiones

Recolector, lago Parquet y consultas para el sistema de microservicios
(gateway, estudiantes, materias, inscripciones y auth). Cada módulo deja una
línea JSON por petición (contrato `DLK`); este repo las valida, las limpia de
datos personales, las guarda como Parquet particionado, las compacta, las sube
a S3 y las consulta con DuckDB.

- Python 3.11 o superior. Dependencias: `pip install -r requirements.txt`
  (pyarrow, duckdb, boto3, pytest).
- Variables de entorno: `DLK_HASH_SALT` y, para subir, las de AWS. Están en
  `.env.example`: cópialo a `.env` (ignorado por git), complétalo y expórtalo
  antes de correr los scripts (`set -a; source .env; set +a` en bash). Los
  scripts no cargan `.env` por su cuenta.
- Todos los scripts aceptan `--help`.

## Flujo

Tal como lo define la sección 2 de la guía ([docs/guia_datalake.pdf](docs/guia_datalake.pdf)):

```text
Módulos (Gateway, Estudiantes, Materias, Inscripciones, Auth)
   │  middleware: una línea JSON por petición
   ▼
raw/*.jsonl        (temporal: trae cuerpos sin limpiar; NUNCA se sube)
   │  collector.py: valida, limpia y escribe Parquet
   ▼
lake/year=2026/month=11/day=20/service=gateway/part-*.parquet
   │  compact.py (une archivos pequeños) · upload.py
   ▼
Bucket "logs-datalake" en su nube  ──►  consultas
```

Estructura final en el bucket:

```text
logs-datalake/year=2026/month=11/day=20/service=inscripciones/part-compact-a1b2c3.parquet
```

Por qué así: una consulta de "ayer" solo abre la carpeta de ayer, y la retención
es borrar carpetas viejas.

En este repo, cada paso del flujo:

- **collector.py** lee `raw/*.jsonl` (y `.jsonl.gz`). Las líneas inválidas van a
  `quarantine/` con el motivo. El RAW procesado se borra, o con `--keep-processed`
  se mueve a `processed/`.
- **compact.py** une los archivos de los días anteriores a `--today` en
  `part-compact-<hash>.parquet`.
- **upload.py** sube solo `lake/`. Con `--prune` borra del bucket lo que la
  compactación reemplazó.
- **queries.py** consulta con DuckDB la copia local de `lake/` (la misma que se
  sube al bucket).
- **report.py** muestra los archivos y tamaños antes y después de compactar.

Las guías del profesor están en `docs/`:
[guia_datalake.pdf](docs/guia_datalake.pdf) y
[guia_consistencia.pdf](docs/guia_consistencia.pdf).

## Estructura

```text
<root>/raw/          entrada; nunca se sube
<root>/lake/         year=AAAA/month=MM/day=DD/service=<svc>/part-*.parquet
<root>/quarantine/   líneas inválidas con el motivo (<raw>-<hash del raw>.jsonl); se purgan a los 7 días
<root>/processed/    RAW ya procesado (solo con --keep-processed)
```

| Archivo | Qué hace |
|---|---|
| `lakelib.py` | Contrato de entrada, esquema Parquet, normalización de rutas, política, hash, utilidades |
| `redaction_policy.json` | Campos permitidos por endpoint y llaves prohibidas |
| `collector.py` | RAW → Parquet |
| `compact.py` | Une los archivos pequeños de cada partición |
| `report.py` | Archivos, filas y tamaños por partición |
| `upload.py` | Sube `lake/` a S3 (o a una carpeta con `--cloud local`) |
| `queries.py` | Consultas DuckDB |
| `retention.py` | Retención local: simula (o con `--apply` aplica) el borrado de días viejos, con la interfaz del starter |
| `fetch_cloudwatch.py` | Baja de CloudWatch Logs las líneas nuevas a `raw/` (punto de control por grupo) |
| `generate_requests.py` | RAW de ejemplo con trazas realistas (base del simulador) |
| `generate_semestre.py` | Simulador del semestre (paso 7): seis meses, unos 3000 estudiantes, picos de inscripción. Supuestos en [SUPUESTOS.md](SUPUESTOS.md) |
| `analisis_semestre.py` | Verifica los picos y las épocas sobre el lago simulado |
| `export_agregados.py` | Agregados del semestre simulado (un CSV por vista y `metadata.json`) para el artefacto de analítica (paso 8) |
| `build_dashboard.py` | Construye `dashboard/index.html`, autocontenido, con los agregados incrustados |
| `tests/` | pytest |

## Contrato de entrada

Se confirmó leyendo los middlewares reales:
`Autenticacion/src/middlewares/datalakeLog.js`,
`Inscripciones/src/middlewares/datalakeLog.js`,
`Modulo-Estudiantes-main/src/middlewares/datalakeLog.ts`,
`materias_services-main/.../datalake/DatalakeLogFilter.java` y
`Lab-3-ApiGateway-S_D/.../datalake/RegistroPeticionesFilter.java`.

```text
DLK {"ts":"2026-11-16T13:01:56.845Z","service":"gateway","instance":"ip-10-0-1-11","trace_id":"0bc9e7479e998f1a","method":"POST","path":"/api/inscripciones","query":null,"status":409,"latency_ms":43,"user_id":"1043","role":"ADMIN","idempotency_key":"…","error_type":"CupoAgotado","request_body":{"estudianteId":"…","cursoId":"6","periodo":"2027-1"}}
```

Lo que los módulos hacen y que afecta al colector:

- `ts` es la hora de **llegada** (UTC con ms) y el archivo horario se elige por esa hora.
- `service` es uno de `gateway`, `auth`, `estudiantes`, `materias` o `inscripciones`.
- `request_body` es un objeto JSON, `"<no-json>"` (multipart/binario),
  `"<omitido>"` (login y registro; en el gateway, todo `/api/auth/**`),
  `"<demasiado-grande>"` (más de 16 KB) o `null` (sin cuerpo).
- En el login, el gateway registra `user_id = null` porque todavía no hay JWT.
  Quien registra el usuario es **auth** (sale del token que emite). Por eso el
  primer paso del embudo (q3) se mide sobre auth.
- Un 401 del login reenviado por el gateway queda con `error_type = null` (el
  módulo responde `{message}` sin `errorType`). En auth sí aparece `CredencialesInvalidas`.
- El gateway registra los preflight `OPTIONS`; el colector los descarta.
- Inscripciones escribe por stderr sus propios eventos en JSON (`{"evento": ...}`).
  Si se capturan con `2>&1`, el colector los cuenta como ruido: una línea JSON
  sin prefijo solo se toma como DLK si trae campos del contrato (`service`,
  `method`, `path` o `status`).

## Scripts

### collector.py

```bash
python collector.py --root datalake                       # borra el RAW procesado
python collector.py --root datalake --chunk-rows 300 --keep-processed
python collector.py --root datalake --min-age-seconds 0   # no esperar (pruebas)
python collector.py --root datalake --purge-quarantine-days 30
```

- Lee `raw/*.jsonl` y `raw/*.jsonl.gz`. Acepta líneas con o sin `DLK `. Ignora el
  ruido. Salta los archivos modificados hace menos de `--min-age-seconds`
  (por defecto 120), porque todavía se están escribiendo.
- **Validación**: son obligatorios `ts`, `service`, `instance`, `trace_id`,
  `method`, `path`, `status` y `latency_ms`, con su tipo. `ts` debe ser
  ISO-8601 con zona. `status` debe ser un entero entre 100 y 599. `service` debe
  cumplir `^[a-z][a-z0-9_-]{0,31}$`, porque se usa como nombre de carpeta.
  `query`, `user_id`, `role`, `idempotency_key` y `error_type` son texto o null
  (un `user_id` numérico se acepta y se pasa a texto). `request_body` debe ser
  un objeto, un marcador conocido o null. Lo que no cumple va a
  `quarantine/<raw>-<hash>.jsonl` con `source_file`, `line_no`, `reason` y la
  línea **limpia**, como `scrub_line` del starter: contraseñas, claves, tokens,
  documentos, correos y JWT redactados, y recortada a 2000 caracteres. Al
  empezar, el colector borra los archivos de cuarentena con más de
  `--purge-quarantine-days` días (por defecto 7; `0` desactiva la purga).
- **route**: los segmentos de 24 hex (ObjectId), numéricos o UUID pasan a `:id`.
  Además se quitan la query y las barras repetidas o finales, y todo queda en
  minúsculas.
- **Limpieza**: ver [Política de redacción](#política-de-redacción). Se agrega
  `body_kind` (`json | binario | omitido | demasiado_grande | vacio`) y
  `request_body` se guarda como texto JSON con las llaves ordenadas (null si no
  es `json`). La **query** también se limpia: el valor de los parámetros con
  llave prohibida (`?nombre=`, `?ciudad=`, `?correo=`...) y cualquier valor con
  forma de correo pasan a `<redactado>`.
- **Usuario**: `user_hash = sha256(DLK_HASH_SALT + user_id)[:16]`. El `user_id`
  original no se guarda. `LOG_SALT`, el nombre que usa el starter, se acepta
  como alias; si están las dos, manda `DLK_HASH_SALT`. Si no hay ninguna, se
  avisa por stderr y se usa una sal fija de desarrollo.
- **Ids de negocio**: `estudiante_id` y `curso_id` (texto) salen primero del
  cuerpo (`estudianteId`, `cursoId`), luego de la ruta (`/api/estudiantes/<id>`,
  `/api/materias/cursos/<id>`, `/api/cursos/<id>`) y por último de la query. Solo
  se aceptan valores con forma de id (24 hex, numérico o UUID).
- **Escritura**: esquema fijo (abajo). Partición por `year/month/day` (tomados
  del `ts`, en UTC) y `service`, zstd, filas ordenadas por `ts`. Cada RAW se
  procesa por separado y sus filas de cada partición se parten en bloques de
  hasta `--chunk-rows` filas, escritos como
  `part-<hash(nombre y tamaño del RAW)>-<bloque>.parquet` (primero en `.tmp-*` y
  luego renombrado). El RAW se borra (o se mueve a `processed/`) solo después de
  escribir sus bloques.
- **Reanudar sin duplicados**: si el colector se interrumpe entre escribir los
  Parquet de un RAW y borrarlo, la siguiente corrida vuelve a procesar ese RAW,
  genera los mismos nombres y **sobrescribe** los archivos en lugar de agregar
  filas. Con la cuarentena pasa lo mismo: su nombre también sale del RAW.

| Columna | Tipo | | Columna | Tipo |
|---|---|---|---|---|
| ts | timestamp[ms, UTC] | | user_hash | string |
| instance | string | | role | string |
| trace_id | string | | idempotency_key | string |
| method | string | | error_type | string |
| path | string | | body_kind | string |
| route | string | | request_body | string (JSON) |
| query | string | | status | int16 |
| latency_ms | int64 | | estudiante_id | string |
| curso_id | string | | | |

`year`, `month`, `day` y `service` **no** se guardan dentro del archivo: salen de
la ruta de la partición (hive). Así ni DuckDB ni Athena ven la columna dos veces.

### compact.py

```bash
python compact.py --root datalake                    # días anteriores a hoy (UTC)
python compact.py --root datalake --today 2026-11-19
```

En cada partición de un día **anterior** a `--today` que tenga más de un
archivo, junta todo en `part-compact-<hash>.parquet`, ordenado por `ts`, y borra
los archivos pequeños. El hash sale de los nombres y tamaños de los archivos de
entrada. Es idempotente: una partición con un solo archivo no se toca, y si
llegan datos tardíos a un día ya compactado, la siguiente corrida los une con el
compactado anterior.

### report.py

```bash
python report.py --root datalake
```

Muestra, por partición y en total, los archivos, las filas (leídas de los
metadatos Parquet), el tamaño total y el tamaño medio por archivo.

### upload.py

```bash
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_SESSION_TOKEN=... AWS_REGION=us-east-1
python upload.py --root datalake --cloud aws --bucket logs-datalake --dry-run
python upload.py --root datalake --cloud aws --bucket logs-datalake --prune
python upload.py --root datalake_sim --cloud aws --bucket logs-datalake --prefix simulado --prune
```

- Sube **solo** `lake/**/*.parquet` a `s3://B/[P/]year=.../month=.../day=.../service=.../`.
  El plan se arma recorriendo únicamente `lake/`, así que `raw/`, `quarantine/`
  y `processed/` nunca entran. Los temporales `.tmp-*` y los enlaces que salen
  del lago se ignoran.
- Las credenciales se toman **solo** de las variables de entorno
  `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` (opcional,
  necesaria en AWS Academy) y `AWS_REGION`. No se leen de argumentos ni de `~/.aws`.
- Si el objeto ya existe con el mismo tamaño, no se vuelve a subir (los nombres
  son únicos e inmutables).
- `--prune` borra en el bucket los objetos de las **particiones locales** que ya
  no existen localmente, por ejemplo los pequeños que reemplazó `compact.py`.
  No toca prefijos de particiones que no están en el disco.
- `--dry-run` muestra qué subiría o borraría. Sin credenciales, lista todo lo
  que subiría y avisa que `--prune` necesita credenciales para listar el bucket.
- `--cloud local --bucket ./bucket_simulado`: una carpeta hace de bucket, para
  practicar sin nube (como en el starter).
- `--cloud azure|gcp|ibm`: la opción se acepta, pero responde "no implementado"
  (código de salida 2).

### retention.py

```bash
python retention.py --root datalake --days 1 --today 2026-11-18   # simula
python retention.py --root datalake --days 30 --apply             # borra
```

Tiene la misma interfaz que el retention.py del starter. Muestra (o con
`--apply` borra) las carpetas `year=/month=/day=` de `lake/` anteriores a
`--today` menos `--days`, y también las de mes y año que queden vacías. En el
bucket, la retención real se configura con una regla de ciclo de vida.

### fetch_cloudwatch.py

```bash
python fetch_cloudwatch.py --root datalake_nube --dry-run     # cuenta lo nuevo
python fetch_cloudwatch.py --root datalake_nube               # lo baja a raw/
python collector.py --root datalake_nube
```

Los módulos corren en ECS con el driver awslogs, que deja su stdout en
`/ecs/<servicio>`. El script descubre esos grupos (o recibe `--log-group`) y
baja solo los eventos posteriores al punto de control guardado en
`<root>/cloudwatch_state.json`. Por defecto baja solo las líneas con `DLK`; con
`--todo` baja todas. Escribe `raw/cw-<grupo>-AAAAMMDD-HH-<corrida>.jsonl` y
mueve el punto de control solo después de escribir.

Las credenciales van solo por variables de entorno, como en `upload.py`.
Necesita los permisos `logs:FilterLogEvents` y `logs:DescribeLogGroups`.

### queries.py

```bash
python queries.py --root datalake                          # q1..q9
python queries.py --root datalake --only q7
python queries.py --root datalake --desde 2026-11-16 --hasta 2026-11-16
python queries.py --root datalake --trace 0bc9e7479e998f1a
python queries.py --root datalake --export export/         # un CSV por consulta
```

Usa DuckDB sobre `lake/` con `hive_partitioning=true` y `SET TimeZone='UTC'`.
`--desde` y `--hasta` son fechas UTC inclusivas y también podan particiones.

| | Consulta |
|---|---|
| q1 | Rutas más usadas en el **gateway**: method, route, peticiones, p50 y p95 de latencia |
| q2 | Códigos de estado y error_type por servicio y ruta |
| q3 | Embudo ordenado por `user_hash`: login 200 → GET de `/api/materias*` o `/api/cursos*` en el gateway **antes de su primera inscripción** (o en cualquier momento, si nunca se inscribió) → `POST /api/inscripciones` 201 en el gateway. Todo cuenta desde el primer login |
| q4 | Latencia p50/p95, % 4xx y % 5xx por servicio |
| q5 | Peticiones por hora del día (UTC): en el gateway y líneas de todos los servicios |
| q6 | Ranking de error_type (total, en el gateway y servicios donde aparece) |
| q7 | Último cupo: por `cursoId` (del request_body) y minuto, `POST /api/inscripciones` 201 frente a 409 `CupoAgotado` en el gateway (minutos con al menos un 409) |
| q8 | Idempotencia, como el q8 del starter: claves con **más de una inscripción creada**. **Esperado: 0.** Las réplicas no cuentan: una creación real reserva cupo en Materias en su misma traza, y la réplica no (o trae `error_type = 'IdempotentReplay'`). Ver `docs/COMPARACION_STARTER.md` |
| q9 | Privacidad: filas cuyo request_body contenga password, clave, token, authorization, correo, email, telefono, documento o `@`; filas cuya query tenga un valor sensible sin redactar; columna `user_id` en el lago. **Esperado: 0.** Lo dice explícitamente y, si falla, sale con código 1 |
| q10 | Idempotency-Key repetidas en el gateway, con la secuencia de estados y error_type (era la q8 anterior) |

`--trace ID` lista todas las líneas de ese trace_id ordenadas por ts (ts,
service, method, route, status, latency_ms, error_type).

Según la guía (sección 9), se entregan como mínimo cuatro consultas, cada una con
2 o 3 líneas de interpretación:

| Comando | Qué responde |
|---|---|
| `--only q1` | Rutas más usadas |
| `--only q3` | Embudo: cuántos usuarios llegan de login a inscribir |
| `--trace <ID>` | Recorrido completo de una petición por todos los módulos |
| `--only q9` | Verificación de privacidad: debe dar 0 |
| `--only q7` | Si se hizo la parte de consistencia: el último cupo (una inscripción con 201 y el resto 409) |

### generate_requests.py

```bash
python generate_requests.py --root datalake --start 2026-11-16 --days 3 --seed 7 [--users 300]
```

Genera RAW con el **mismo** formato que los middlewares. Mitad de las líneas
llevan el prefijo `DLK ` y mitad no. Hay ~2 % de ruido (morgan, Spring y eventos
JSON de Inscripciones) y exactamente 2 líneas inválidas: una cortada y otra con
`status` como texto y sin `trace_id`. Con la misma `--seed` se obtienen los
mismos archivos byte a byte. El `mtime` de cada archivo es el fin de su hora,
para que el colector no lo salte por `--min-age-seconds`.

Es el punto de partida del simulador del paso 7 (guía, sección 10).

### generate_semestre.py

```bash
python generate_semestre.py --root datalake_sim --start 2026-02-01 --days 181 --students 3000 --seed 42 [--scale 1.0]
python collector.py --root datalake_sim --min-age-seconds 0
python compact.py --root datalake_sim --today 2026-08-02
python analisis_semestre.py --root datalake_sim
python export_agregados.py --root datalake_sim --out agregados
python build_dashboard.py
python upload.py --root datalake_sim --cloud aws --bucket logs-datalake --prefix simulado --prune
```

Simula el semestre del 1 de febrero al 31 de julio. El calendario está definido
en hora de Colombia: preinicio, ventana de inscripción con apertura el lunes 9
a las 08:00 y repunte el viernes 13, adición y cancelación, clases, tres semanas
de parciales, Semana Santa y cierre.

Usa la población, las trazas y `RawWriter` de `generate_requests.py`. Lleva el
estado de los cupos, de modo que el 201 o el 409 salen de ese estado.

Representa la arquitectura actual, sin autoescalado: réplicas fijas
(`PARAMS["replicas"]`) y capacidad efectiva = réplicas × capacidad por réplica.
La latencia, los 503 y los 502 dependen de la carga del minuto frente a esa
capacidad. Escalar es una recomendación del análisis, no algo que el modelo
haga solo.

Escribe RAW día por día (nunca Parquet): los datos entran al lago por
`collector.py`, como los reales. `--scale 0.05` reduce el volumen sin cambiar la
forma.

Los parámetros están en `PARAMS`, al inicio del script, y el porqué de cada uno
en [SUPUESTOS.md](SUPUESTOS.md). Las salidas de la corrida completa quedan en
`evidencias/simulacion/`.

Si la raíz ya tiene RAW sin procesar, el script se niega a correr, para no
mezclar dos simulaciones. Los datos simulados van en su propia carpeta
(`datalake_sim/`, ignorada por git) y se suben con `--prefix simulado`.

Cómo está armado `generate_requests.py`, pensando en ese simulador:

| Pieza | Qué es |
|---|---|
| `build_world()` | Población: programas, materias, docentes, 30 cursos con cupo y popularidad tipo Zipf (los 4 más pedidos tienen 18-24 cupos), estudiantes (4 % INACTIVO) y usuarios (30 % ADMIN, 70 % ESTUDIANTE, cada uno ligado a su estudiante) |
| `Call` + `render()` | Árbol de llamadas → líneas DLK con el mismo trace_id. Los hijos van en serie o en paralelo y la latencia del padre los contiene |
| `ACTIONS` | Catálogo `nombre → función(world, user) → [Call...]` (abajo) |
| `session_estudiante` / `session_admin` | Generadores: login y luego acciones, decidiendo según el resultado (reintento con la misma clave tras un 503, doble clic, otro curso si se agotó el cupo, re-login tras TokenInvalido). `_inscribir_con_reintentos` es común a los dos roles |
| `simulate()` | Motor con un heap: todas las sesiones corren en orden temporal global, así el cupo se consume en el orden real |
| `RawWriter` | Un archivo por `<service>-<instance>-AAAAMMDD-HH.jsonl`, con las líneas ordenadas por fin de respuesta (como las escribe el middleware) |

Trazas del catálogo, entre otras:

| Acción | Líneas |
|---|---|
| `inscribir` | gateway POST /api/inscripciones → inscripciones POST → (estudiantes GET /api/estudiantes/:id ‖ materias GET /api/materias/cursos/:id) → materias POST .../reservar-cupo. Resultados: 201, 409 CupoAgotado, 409 InscripcionDuplicada, 422 EstudianteInactivo/CursoInactivo/ValidacionFallida/IdempotencyKeyReutilizada, 503 ServicioNoDisponible (Materias no responde y no hay línea suya), y repetición 201 por Idempotency-Key |
| `login` | gateway (`<omitido>`, sin usuario) → auth (`<omitido>`, con usuario). 6 % de 401 |
| `subir_foto` (ADMIN) | gateway → estudiantes, `<no-json>`, 15 % de 422 FotografiaFormatoInvalido |
| `detalle_curso` / `detalle_estudiante` | gateway → materias + inscripciones + estudiantes |
| `cancelar` | gateway DELETE → inscripciones → materias liberar-cupo (libera un cupo: aparece en q7 como un 201 tardío). ADMIN cancela cualquiera; ESTUDIANTE solo las suyas |
| `listar_*` / `ver_curso` | Caché del gateway: con un acierto (TTL 120 s) solo queda la línea del gateway |
| `crear_estudiante` | Cuerpo con nombre, correo, contacto... (para comprobar la limpieza) |
| `buscar_estudiantes` | `?ciudad=...&nombre=...` (para comprobar la limpieza de la query) |
| `token_expirado` / `estudiante_escritura_prohibida` / `modulo_caido` | Solo la línea del gateway: 401 TokenInvalido, 403 AccesoDenegado (un ESTUDIANTE intenta una escritura de ADMIN: notas, PUT de inscripción o estudiante, reservar-cupo directo), 502 ModuloNoDisponible |
| (preflight) | OPTIONS antes del 35 % de los POST/PUT/DELETE |

**Roles**, según la política actual del Gateway: el ESTUDIANTE puede hacer
`POST /api/inscripciones` (para sí mismo) y `DELETE /api/inscripciones/:id`
(las suyas). Todas las demás escrituras son de ADMIN, que además inscribe y
cancela por cualquier estudiante. Las sesiones de ESTUDIANTE consultan, y un
30 % se inscribe en 1 o 2 cursos y un 8 % cancela.

El primer día, a las 13:00 UTC (8:00 en Colombia), se simula la **apertura de
inscripciones**: en los primeros 12 minutos entra el 50 % de los estudiantes
(se inscriben solos en 1 a 3 cursos) y el 40 % de las secretarías (ADMIN, 2 a 5
inscripciones), todos concentrados en los cursos más pedidos. Eso produce la
contienda por el último cupo que se ve en q7.

### Artefacto de analítica (paso 8)

Sección 11 de la guía. Para regenerarlo:

```bash
python export_agregados.py --root datalake_sim --out agregados
python build_dashboard.py
```

Después se abre `dashboard/index.html` con doble clic: funciona sin internet y
sin el lago.

**export_agregados.py** consulta el lago con DuckDB (`SET TimeZone='UTC'`).
Escribe en `agregados/` un CSV por vista y `metadata.json`, que trae:

- la fuente;
- el rango de fechas;
- las filas totales;
- la fecha de generación;
- la semilla y los `PARAMS` del simulador (leídos de `datalake_sim/simulacion.json`, que escribe `generate_semestre.py`);
- los supuestos de los hallazgos que no salen del lago: margen de capacidad, precio por GB-mes, retención, bytes por fila y TTL del Gateway.

Las fechas y horas de las vistas están en hora de Colombia (UTC-5), y las
columnas lo dicen (`fecha_cot`, `hora_cot`, `minuto_cot`).

**build_dashboard.py** toma `dashboard/plantilla.html`, que lleva el CSS y los
gráficos SVG hechos en JavaScript propio (sin CDN ni librerías). Le incrusta
todos los CSV y `metadata.json` como JSON y escribe `dashboard/index.html`.
Si algún día se agrega una librería, se guarda en `dashboard/vendor/*.js` y el
script la incrusta en el HTML.

El dashboard tiene:

- **Rótulo "DATOS SIMULADOS"**, fijo arriba, con el enlace a `SUPUESTOS.md` y un resumen de los supuestos.
- **Encabezado** con la fuente, el rango y la fecha de generación.
- **Filtros** de rango de fechas (épocas como atajos, o un rango propio) y de servicio. Aplican a tráfico, mezcla, la serie de latencia y el patrón; cada vista dice si aplican.
- **Las seis vistas de la guía:** tráfico diario con los días pico, picos de inscripción, mezcla de peticiones, calidad en los picos, embudo y patrón horario y semanal.
- **Cuatro hallazgos** cuyas cifras se calculan en el navegador a partir de los agregados.
- **Por vista:** tabla para ver los valores sin pasar el mouse, tooltip y tema claro y oscuro.

## Política de redacción

`redaction_policy.json`:

```json
{"permitidos": {"<MÉTODO> <ruta normalizada>": [campos]}, "prohibidos": [...], "prohibidos_si_contiene": [...]}
```

Cómo se aplica, en este orden:

1. Se toman del cuerpo solo los campos listados para `"<method> <route>"`. Un
   endpoint que no está en la política queda con cuerpo vacío (`{}`).
2. En cualquier nivel (incluidos objetos y listas dentro de un campo permitido)
   se elimina toda llave prohibida. La comparación ignora mayúsculas, `_` y `-`:
   `fecha_nacimiento` equivale a `fechaNacimiento`. `prohibidos_si_contiene`
   también atrapa variantes como `nuevaClave`, `refresh_token` o
   `correoInstitucional`. Lo prohibido gana sobre lo permitido.
3. Todo texto que tenga forma de correo pasa a `<redactado>`.

Criterio: guardar el **mínimo necesario para analizar**. Sí entran ids y datos
de negocio. Nunca entran datos personales ni secretos. Los textos libres
tampoco, porque pueden traer cualquier cosa.

Endpoints con cuerpo, sacados de las rutas reales de los 5 repos (el gateway
reenvía las mismas rutas de los módulos):

| Endpoint | Campos permitidos | Razón |
|---|---|---|
| `POST /api/auth/login` | — | El cuerpo trae usuario y clave; los módulos ya lo registran `<omitido>` |
| `POST /api/estudiantes` | programa, programaId, estado | El cuerpo real trae nombre, apellido, correo, fecha_nacimiento y contacto{telefono, direccion, ciudad}: todo personal. Solo el programa y el estado sirven para el análisis |
| `PUT /api/estudiantes/:id` | programa, programaId, estado | Igual (cambios de estado ACTIVO/INACTIVO) |
| `POST /api/estudiantes/:id/fotografia` | — | Multipart: siempre llega `<no-json>` |
| `POST /api/estudiantes/programas`, `PUT .../programas/:id` | codigo, facultad | El `nombre` del programa no es personal, pero la regla global prohíbe `nombre` y el código basta |
| `POST /api/estudiantes/documentos`, `PUT .../documentos/:id` | tipo, estudiante, estudianteId | `numero` es el número de documento: nunca entra |
| `POST /api/materias`, `PUT /api/materias/:id` | creditos, programa, programaId | `nombre` y `descripcion` (texto libre) quedan fuera; el id va en la ruta |
| `POST /api/materias/:id/contenido-tematico` | — | Multipart (PDF) |
| `POST /api/materias/cursos`, `PUT .../cursos/:id` | materiaId, docenteId, periodo, cupo, modalidad, estado | Necesarios para analizar oferta y cupos. `horario` y `aula` quedan fuera por mínimo necesario (ver "Para revisar") |
| `POST /api/materias/docentes`, `PUT .../docentes/:id` | especialidad, activo | nombres, apellidos y correoInstitucional son personales |
| `POST /api/inscripciones`, `PUT /api/inscripciones/:id` | estudianteId, cursoId, periodo, estado | Necesarios para el embudo, q7 (cursoId) y la idempotencia |
| `POST /api/inscripciones/:id/notas`, `PUT .../notas/:id` | tipo, valor | Datos académicos de negocio, ligados a un id seudónimo |
| `POST /api/inscripciones/:id/historial`, `PUT .../historial/:id` | estadoAnterior, estadoNuevo | `motivo` es texto libre: fuera |

No necesitan entrada en la política porque no llevan cuerpo: los GET, los
DELETE, `POST /api/materias/cursos/:id/reservar-cupo`, `.../liberar-cupo`,
`GET /api/estudiantes/:id/detalle`, `GET /api/cursos/:id/detalle` y
`/api/cache/estadisticas` del gateway.

**Prohibidos en cualquier nivel:** nombre, nombres, apellido, apellidos, correo,
correoInstitucional, email, telefono, celular, direccion, ciudad, contacto,
fechaNacimiento, fecha_nacimiento, documento, numero, numeroDocumento, usuario,
username, password, contrasena, clave, token, accessToken, refreshToken,
authorization y secret. **Prohibidos si la llave contiene:** password,
contrasena, clave, token, authorization, secret, correo y email.

## Operación con datos reales

Así lo indica la guía (sección 6), en un contenedor o tarea programada:

```bash
python collector.py --root datalake        # JSONL -> Parquet limpio
python compact.py --root datalake          # una vez al día (une archivos pequeños)
python upload.py --root datalake --cloud aws --bucket logs-datalake --prune
```

`--cloud` puede ser aws, azure, gcp o ibm (solo aws está implementado). Las
credenciales van en variables de entorno; la lista aparece en
`python upload.py --help`. Hay que subir siempre con `--prune` después de
compactar; si no, en el bucket quedan los archivos viejos junto a los nuevos.

## Práctica

```bash
pip install -r requirements.txt
python generate_requests.py --root datalake --start 2026-11-16 --days 3 --seed 7
python collector.py --root datalake --chunk-rows 300 --keep-processed
python report.py --root datalake
python compact.py --root datalake --today 2026-11-19
python report.py --root datalake
python queries.py --root datalake
```

`--keep-processed` es solo para esta práctica. Con datos reales, el RAW se elimina.

Salida obtenida (seed 7, sin `DLK_HASH_SALT`):

```text
RAW generado en datalake/raw
  archivos: 459  líneas DLK: 23999 (con prefijo: 11940)  trazas: 9260
  ruido: 490  inválidas: 2
  por servicio: auth=1208, estudiantes=3435, gateway=9260, inscripciones=3087, materias=7009

Resumen del colector
  Archivos RAW leídos                              459
  Líneas válidas                                   22962
  Líneas inválidas (a cuarentena)                  2
  OPTIONS (preflight) descartadas                  1037
  Líneas que no son DLK (ignoradas)                490
  Archivos Parquet escritos                        471
  Archivos de cuarentena escritos                  2
  RAW procesado: movido a processed/
```

`report.py` antes de compactar: 471 archivos, 22962 filas, 2.8 MB, 6.2 KB por
archivo. Son muchos y pequeños porque cada RAW horario da al menos un bloque
propio. Después: 15 archivos (uno por partición), 22962 filas, 595.6 KB,
39.7 KB por archivo. Al correr `compact.py` otra vez, no compacta ninguna
partición.

```text
== q3: Embudo de inscripción (usuarios distintos por user_hash)
1. login 200                    287   100.0
2. consulta materias o cursos   287   100.0
3. POST /api/inscripciones 201  224    78.0

== q9: Verificación de privacidad (esperado: 0)
request_body con password/clave/token/authorization/correo/email/telefono/documento o @  0
query con valor sensible sin redactar o @                                                0
columna user_id en el lago                                                               0
q9 OK: todas las verificaciones dan 0 (resultado esperado: 0).

== Traza a9df7878aa1e7d73 (5 líneas)   (un ESTUDIANTE en la apertura)
ts_utc                   service        method  route                                   status  latency_ms  error_type
2026-11-16 13:02:30.136  gateway        POST    /api/inscripciones                      409     73          CupoAgotado
2026-11-16 13:02:30.139  inscripciones  POST    /api/inscripciones                      409     66          CupoAgotado
2026-11-16 13:02:30.142  estudiantes    GET     /api/estudiantes/:id                    200     42          -
2026-11-16 13:02:30.142  materias       GET     /api/materias/cursos/:id                200     14          -
2026-11-16 13:02:30.186  materias       POST    /api/materias/cursos/:id/reservar-cupo  409     9           CupoAgotado
```

En una máquina real conviene definir la sal antes de recolectar:
`export DLK_HASH_SALT=<valor secreto y estable>`. Si la sal cambia, los
`user_hash` de días distintos dejan de coincidir.

## Tests

```bash
python -m pytest -q
```

Cubren la normalización de rutas, la limpieza (las llaves prohibidas nunca
pasan en ningún endpoint de la política, ni anidadas en objetos o listas, ni
dentro de un campo permitido), la limpieza de la query, el hash de usuario y la
sal, la cuarentena (JSON cortado, tipos, obligatorios, `ts` mal formado,
marcador desconocido, `service` con `../`), el ruido y los OPTIONS, el esquema
y la ausencia de `user_id`, `.gz`, `--chunk-rows`, `--keep-processed`,
`--min-age-seconds`, la reanudación tras una interrupción entre escribir y
borrar el RAW (sin filas duplicadas), los nombres `part-<hash>-<n>`,
`--purge-quarantine-days`, la compactación idempotente y con datos tardíos,
`upload --dry-run` sin `raw/`, `quarantine/` ni `processed/`, `--prune` con un
S3 falso, la reproducibilidad del generador, la política de roles en los datos
generados (el ESTUDIANTE solo escribe en inscribir y cancelar las suyas, y el
resto termina en 403), q9 = 0 sobre datos generados y `--trace`
reconstruyendo una inscripción en 4 servicios.

## Decisiones y límites

- **Reanudación y compactación**: la sobrescritura evita duplicados mientras los
  `part-<hash>-<n>` del RAW sigan en el lago. Si entre la interrupción y la
  reanudación se compacta esa partición, los bloques ya quedaron dentro del
  `part-compact-*` y reprocesar el RAW sí duplicaría. En la práctica no pasa,
  porque `compact.py` solo toca días anteriores a hoy y el colector corre antes;
  igual conviene no compactar con RAW pendientes en `raw/`.
- **Un RAW que crece después de procesado** (un servicio que se reinicia y
  escribe en la misma hora) llega con otro tamaño, otro hash y archivos nuevos:
  solo trae las líneas nuevas, porque el RAW anterior ya se borró.
- **Cuarentena**: guarda la línea limpia (sin contraseñas, tokens, correos ni
  JWT) y recortada a 2000 caracteres. Aun así, `upload.py` nunca la sube y el
  colector la purga a los `--purge-quarantine-days` días.
- **Starter del profesor**: la comparación script por script y las diferencias
  de esquema están en `docs/COMPARACION_STARTER.md`.
- **path**: se conserva junto a `route`. Solo contiene ids (ObjectId o
  numéricos), no datos personales.
- **Memoria**: el colector tiene en memoria un RAW a la vez (un archivo por
  servicio, instancia y hora).
