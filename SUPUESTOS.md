# Supuestos del simulador del semestre

Este documento acompaña a `generate_semestre.py` (paso 7, sección 10 de
[docs/guia_datalake.pdf](docs/guia_datalake.pdf)). **Todos los datos son
simulados**: los ids son sintéticos (estudiantes con 24 hex, cursos numéricos)
y no hay datos reales. Los valores salen de la tabla `PARAMS` al inicio del
script; si se cambia allí, hay que actualizar este documento.

```bash
python generate_semestre.py --root datalake_sim --start 2026-02-01 --days 181 --students 3000 --seed 42
python collector.py --root datalake_sim --min-age-seconds 0
python compact.py --root datalake_sim --today 2026-08-01
python upload.py --root datalake_sim --cloud aws --bucket logs-datalake --prefix simulado --prune
```

## Calendario académico (hora de Colombia, UTC-5)

En el lago todo queda en UTC: las 08:00 de Colombia son las 13:00 UTC.

| Época | Fechas (2026) | Qué pasa |
|---|---|---|
| Preinicio | 1 al 8 de febrero | Tráfico bajo: logins y consulta del catálogo. Las secretarías cargan estudiantes, documentos y fotos |
| Ventana de inscripción | 9 al 15 de febrero (hábiles 9 al 13) | **Apertura el lunes 9 a las 08:00.** Las primeras 2 o 3 horas concentran casi todas las inscripciones. **Repunte el viernes 13 de 14:00 a 18:00** |
| Adición y cancelación | 16 al 27 de febrero | Cancelaciones (DELETE), cambios (cancelar y luego inscribir otro curso) y reinscripciones en los cupos liberados |
| Clases | 28 de febrero al 30 de junio | Patrón semanal normal: consulta de cursos, inscripciones y contenido temático |
| Parciales | 23 al 27 de marzo, 4 al 8 de mayo, 15 al 19 de junio | Más consulta de notas (GET /api/inscripciones/:id), detalle del estudiante y descarga de contenido temático. Los docentes registran notas |
| Semana Santa | 30 de marzo al 5 de abril | Tráfico muy bajo |
| Cierre | 1 al 31 de julio | Notas finales e historial (aprobada/reprobada), con una caída progresiva: el 31 de julio queda el 15 % del tráfico del 1 |

Si dos reglas coinciden, gana la primera de la tabla de `PARAMS["calendario"]`:
Semana Santa y parciales se aplican antes que clases.

## Supuestos y por qué

| Supuesto | Valor | Por qué |
|---|---|---|
| Población | 3000 estudiantes (rol ESTUDIANTE), 120 docentes, 10 secretarías o administradores | El tamaño que pide la guía. Unos 25 estudiantes por docente, como en una sede pequeña |
| Rol de los docentes | **Se autentican con rol ADMIN** | Autenticación solo tiene los roles ADMIN y ESTUDIANTE, y el Gateway deja las demás escrituras (notas, historial) a ADMIN. En el lago se distinguen por su id (500000+) y por lo que hacen: registran notas y consultan sus cursos |
| Estudiantes inactivos | 3 % | Reciben 422 EstudianteInactivo y dejan de intentar. Ejercita la regla A1 de la guía de consistencia |
| Inscripciones deseadas por estudiante | 3 a 5 (uniforme): 12 007 en total con seed 42 | Una carga académica normal. Es la demanda que genera el pico |
| Cursos | 150, popularidad Zipf con exponente 0.7 | Pocos cursos concentran la demanda, como pasa con los horarios y docentes preferidos. Con 0.7, los 20 más pedidos reciben el 44 % de las primeras elecciones |
| Cupos | Los 20 más pedidos: 50 a 80. El resto: 65 a 120. Total: 13 221 con seed 42 | **La suma de cupos de los 20 más pedidos (1 326) es cuatro veces menor que su demanda esperada (unas 5 374)**: esos cursos se llenan en minutos y producen 409 CupoAgotado. En total sí alcanza para casi todos, así que quien recibe un 409 prueba otro curso y termina inscrito |
| Estado del cupo | Se lleva por curso durante todo el semestre | El 201 o el 409 salen de ese estado, no del azar: inscribir descuenta (reservar-cupo), cancelar libera (liberar-cupo) y el historial de cierre conserva el cupo |
| Participación en la apertura | El 85 % de los estudiantes entra el lunes 9 desde las 08:00 | Es el momento que todos esperan, con los cupos más pedidos en juego |
| Forma del pico | La mitad entra con un retraso exponencial de media 4 min y la otra mitad con media 45 min (máximo 3 h). Dentro de la sesión, cada intento llega 1 a 6 s después del anterior | Produce miles de POST por minuto en los primeros minutos y concentra la mayoría de las inscripciones en las primeras 2 o 3 horas, como pide la guía |
| Repunte | El viernes 13 entre 14:00 y 18:00, el 60 % de quienes no completaron sus inscripciones vuelve a intentar | El "último día" de la ventana. Lo pide la guía |
| Sesiones por semana (estudiante) | Preinicio 1.2 · inscripción 3 · adición 2.5 · clases 2 · parciales 4 · Semana Santa 0.3 · cierre 2 (con caída) | Cada época con un nivel distinto. Las sesiones de un día se sortean con una Poisson de media `sesiones_semana × peso del día / suma de pesos` |
| Usuarios activos por semana | Preinicio 70 % · inscripción 95 % · adición 92 % · clases 86 % · parciales 98 % · Semana Santa 26 % · cierre 86 % al inicio y 26 % al final | Se deriva de lo anterior: 1 − e^(−sesiones por semana) |
| Sesiones por semana (docentes y secretarías) | Docentes: 1 a 2, con 5 en parciales, 4 en cierre y 0.2 en Semana Santa. Secretarías: 8 (1 en Semana Santa) | Los docentes trabajan sobre todo en parciales y cierre; las secretarías, de forma estable |
| Acciones por sesión | 2 a 6 (3 a 7 en parciales, 1 a 4 en Semana Santa), más el login | Sesiones cortas de consulta |
| Mezcla de peticiones | Tabla `mezcla` por época y rol en `PARAMS` (ver abajo) | Cada época pide cosas distintas |
| Perfil horario (Colombia) | 0 a 6 h: 0.5 % del tráfico. Picos de 9 a 11 h (24 %) y de 19 a 21 h (25 %) | Clases de mañana y estudio de noche |
| Día de la semana | Lunes a jueves 1.0, viernes 0.9, sábado 0.35, domingo 0.3 | El fin de semana tiene un tercio del tráfico de un día hábil |
| Réplicas (arquitectura actual) | **Fijas todo el semestre, sin autoescalado:** gateway 2, materias 2, inscripciones 1, estudiantes 1, auth 1. Se configuran en `PARAMS["replicas"]` | Es la arquitectura que existe hoy. El simulador no escala por su cuenta: **la recomendación de escalar sale del análisis** (hallazgo 1 del dashboard), no del modelo |
| Capacidad por réplica | Gateway 1500 · auth 900 · estudiantes 1500 · materias 1000 · inscripciones 700 peticiones por minuto | Lo que una réplica atiende sin degradarse. Inscripciones es el cuello de botella (escritura con validación en dos módulos) |
| Capacidad efectiva | **réplicas × capacidad por réplica**: gateway 3000, materias 2000, inscripciones 700 peticiones por minuto | La latencia, los 503 y los 502 se calculan con esta capacidad. Las réplicas reparten las líneas en el campo `instance` |
| Latencia con carga | `latencia = base × (1 + 1.5 × carga/capacidad efectiva) × ruido`, con ruido lognormal σ = 0.08 y la carga del minuto anterior | La latencia crece con la cola de trabajo. Usar el minuto anterior modela que la saturación tarda en notarse (colas) |
| Umbral del 503 | Si la carga de Inscripciones pasa de 1.0 veces su capacidad efectiva: P(503) = 0.2 % + 0.3 × (carga − 1), con un máximo de 40 %. Fuera del pico: 0.2 % | Por encima de la capacidad, el cliente HTTP de Inscripciones agota su tiempo (2.5 a 3 s) y responde 503 ServicioNoDisponible |
| Umbral del 502 | Si la carga del gateway pasa de 1.3 veces su capacidad efectiva: P(502) = 0.08 × (carga − 1.3), con un máximo de 10 % | Gateway saturado: la petición no llega al módulo (502 ModuloNoDisponible, solo la línea del gateway) |
| Sesiones sin catálogo | El 12 % de las sesiones (entre el 8 y el 15 % que pide el análisis) no consulta el catálogo: va directo a inscribirse en la apertura, o a sus inscripciones y notas | Hay estudiantes que ya saben qué cursos quieren. Por eso el paso 2 del embudo (consulta antes de su primera inscripción) no queda en 100 % |
| Caché del gateway | Igual que el sistema real: GET de Materias con TTL de 120 s y 90 % de aciertos mientras está tibio | Con un acierto solo queda la línea del gateway (1 a 3 ms), así que el catálogo es más rápido |
| Reintentos del cliente | Tras un 409 CupoAgotado, otro curso (80 %). Tras un 502/503, la misma Idempotency-Key (85 %). Doble clic en el 4 % de los 201 | El comportamiento del frontend de la guía de consistencia (una clave por intento, reintento seguro) |
| Ruido | 1 % de líneas de morgan, Spring o eventos JSON; la mitad de las líneas con el prefijo `DLK ` | El mismo formato que capturan los middlewares reales |
| `--scale` | Multiplica estudiantes, docentes, secretarías, cursos y capacidad por el mismo factor (mínimo 10 cursos; si ese mínimo pesa, se achican los cupos para conservar la relación oferta/demanda) | Así la carga relativa, los picos y los 409 tienen la misma forma con menos volumen |

### Mezcla de peticiones del estudiante por época (pesos relativos)

| Acción | Preinicio | Inscripción | Adición | Clases y Semana Santa | Parciales | Cierre |
|---|---|---|---|---|---|---|
| listar materias | 3 | — | — | 1 | — | — |
| listar cursos | 4 | 3 | 2 | — | — | — |
| ver curso | 4 | 3 | 2 | 2 | 1 | — |
| detalle de curso | 2 | 1.5 | — | — | — | — |
| detalle del estudiante | 1 | — | 1 | 1.5 | 3 | 2 |
| ver inscripciones | — | 3 | 3 | 2 | 3 | 3 |
| ver inscripción y notas | — | — | — | 1.5 | 4 | 4 |
| descargar PDF (contenido temático) | 0.5 | — | — | 2.5 | 4 | 0.5 |
| inscribir | — | 5 | 2 | — | — | — |
| cancelar | — | — | 0.5 | 0.05 | — | — |
| cambio (cancelar + inscribir) | — | — | 0.6 | — | — | — |
| token expirado (401) | 0.1 | 0.1 | 0.1 | 0.1 | 0.1 | — |
| escritura de ADMIN (403) | 0.1 | — | — | 0.05 | — | — |
| módulo caído (502) | — | — | — | 0.02 | — | — |

"Inscribir" solo ocurre si el estudiante no completó sus 3 a 5 inscripciones;
si ya las tiene, la acción se cambia por "ver inscripciones". Según la política
del Gateway, el estudiante puede inscribirse y cancelar las suyas. Subir fotos y
el resto de escrituras quedan a las secretarías (ADMIN).

Docentes: detalle de sus cursos 3, lista de inscritos 2, listar cursos 1. En
clases agregan 1 de notas; en parciales, notas 6 y lista de inscritos 2; en
cierre, nota final 5, historial 3 y lista 1.

Secretarías: en preinicio crean estudiantes, documentos, fotos y cursos. En
inscripción y adición inscriben y cancelan por estudiantes. En clases buscan
estudiantes, suben fotos y documentos. En el cierre registran historial.

## Qué produce los picos (para la sustentación)

1. **Demanda sincronizada:** el 85 % de los estudiantes entra el lunes 9 a las
   08:00, y la mitad de ellos en los primeros minutos (media de 4 min). Cada uno
   lanza varias inscripciones seguidas, de 1 a 6 s entre una y otra.
2. **Escasez de cupos:** los 20 cursos más pedidos tienen cerca de un cuarto de
   los cupos que les piden. Se llenan en minutos, y cada 409 genera otro intento
   en otro curso: el pico de POST es mayor que la demanda misma.
3. **Realimentación por la carga:** con la arquitectura actual (1 réplica de
   Inscripciones, 700 peticiones por minuto, sin autoescalado), la apertura supera
   la capacidad y aparecen 503 y 502. El cliente reintenta con la misma
   Idempotency-Key, lo que suma más POST mientras la latencia sube.
4. **Repunte:** el último día de la ventana, quienes no completaron vuelven a la
   tarde.
5. **Ritmo normal:** el perfil horario, el día de la semana y las épocas
   (parciales arriba, Semana Santa abajo, caída en julio) dan el resto de la
   forma.

## Resultados medidos (seed 42, escala 1.0)

Arquitectura actual: réplicas fijas, sin autoescalado. Las salidas completas
están en `evidencias/simulacion/`; la cadena se repite con `correr_semestre.sh`.

| Medida | Valor |
|---|---|
| Población generada | 3000 estudiantes, 120 docentes, 10 secretarías, 150 cursos. Cupos: 13 221 para una demanda de 12 007; los 20 más pedidos tienen 1 326 cupos para una demanda esperada de unas 5 374 |
| RAW | 2 887 029 líneas en 26 017 archivos, 870.9 MB. Generación: 248 s |
| Colector | 2 805 966 filas válidas, 0 inválidas, 81 063 OPTIONS descartadas, 28 703 líneas de ruido. 982 s |
| Lago antes de compactar | 910 particiones, 26 006 archivos, 181.6 MB, 7.1 KB por archivo |
| Lago después de compactar (`--today 2026-08-02`) | 910 archivos (uno por partición), 60.3 MB, 67.8 KB por archivo |
| Réplicas | Las mismas todo el semestre: gateway 2, inscripciones 1, materias 2, auth 1 y estudiantes 1 instancias, tanto en la apertura como en clases |
| Pico por minuto | **1461 POST /api/inscripciones por minuto** el lunes 9 de febrero a las 08:03 (Colombia): 678 con 201, 212 con 409 y 545 con 502/503. Inscripciones recibe 1644 peticiones por minuto: 2,3 veces su capacidad efectiva (700) |
| Pico frente al promedio | 412 veces el promedio de la ventana del 9 al 13 de febrero (3.55 POST por minuto) |
| Hora pico | 9 de febrero, de 08:00 a 09:00: 23 565 peticiones en el gateway, 393 por minuto |
| Concentración de la apertura | El 86.4 % de las inscripciones exitosas de la ventana (10 093 de 11 676) ocurre entre las 08:00 y las 11:00 del día 9 |
| Repunte del día 13 | De 14:00 a 18:00 hay 571 inscripciones exitosas, frente a 42 el día 12 en las mismas horas |
| Calidad en el pico | POST /api/inscripciones del 9 de febrero de 08:00 a 11:00: p50 72 ms, p95 2886 ms, 35.0 % de 409 y 12.3 % de 5xx. El resto del semestre: p50 46 ms, p95 115 ms y 0.12 % de 5xx |
| Embudo (estudiantes, ordenado) | Semestre: 3000 inician sesión → 2844 consultan el catálogo antes de su primera inscripción (94.8 %) → 2743 se inscriben (91.4 % del login). Ventana del 9 al 13 de febrero: 2990 → 2528 (84.5 %) → 2411 (80.6 %) |
| Semana frente a fin de semana (clases) | 5 630 frente a 1 880 peticiones por día: 0.33 |
| Privacidad | q9 da 0 en las tres verificaciones |

Inscripciones en el gateway por época:

| Época | Días | Peticiones por día (gateway) | 201 | 409 | 502/503 | Cancelaciones | Notas | Historial |
|---|---|---|---|---|---|---|---|---|
| Preinicio | 8 | 2 277 | 0 | 0 | 0 | 0 | 0 | 0 |
| Inscripción | 7 | 11 253 | 11 709 | 10 765 | 2 494 | 47 | 0 | 0 |
| Adición | 12 | 6 691 | 5 169 | 3 633 | 9 | 5 840 | 0 | 0 |
| Clases | 101 | 4 367 | 0 | 0 | 0 | 1 688 | 2 110 | 0 |
| Parciales | 15 | 13 527 | 0 | 0 | 0 | 0 | 5 129 | 0 |
| Semana Santa | 7 | 486 | 0 | 0 | 0 | 7 | 0 | 0 |
| Cierre | 31 | 2 517 | 0 | 0 | 0 | 0 | 2 370 | 1 701 |

Los 201 incluyen las repeticiones por Idempotency-Key (doble clic): la misma
respuesta, sin descontar otro cupo. La recomendación de capacidad (4 réplicas
de Inscripciones solo en la hora de la apertura) y las demás están en el
dashboard (`dashboard/index.html`), calculadas con estos datos.
