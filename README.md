# RunCycle Store · Plataforma de datos de pedidos

Pipeline de datos sobre **Databricks** y **Unity Catalog** que convierte los ficheros de pedidos y clientes de RunCycle Store en tablas fiables para negocio. La carga es incremental: cada lote nuevo se integra con `MERGE INTO`, los registros erróneos se aíslan en una cuarentena con su motivo y un Lakeflow Job orquesta y verifica cada ejecución.

| | |
|---|---|
| **Plataforma** | Databricks (Free Edition; compatible con Azure Databricks) |
| **Gobierno** | Unity Catalog: catálogo `runcycle_dp750`, esquemas bronze · silver · gold |
| **Almacenamiento** | Delta Lake, tablas y volumen administrados |
| **Procesamiento** | PySpark y Spark SQL sobre cómputo serverless |
| **Orquestación** | Lakeflow Jobs |
| **Calidad** | 5 reglas de validación y tabla de cuarentena |
| **Ingeniería** | Código modular en `src/`, 44 pruebas `pytest`, Databricks Asset Bundles |

---

## Índice

1. [Contexto de negocio](#contexto-de-negocio)
2. [Objetivos de la solución](#objetivos-de-la-solución)
3. [Arquitectura](#arquitectura)
4. [Componentes](#componentes)
5. [Modelo de datos](#modelo-de-datos)
6. [Calidad del dato](#calidad-del-dato)
7. [Carga incremental](#carga-incremental)
8. [Seguridad y gobierno](#seguridad-y-gobierno)
9. [Despliegue](#despliegue)
10. [Operación y monitorización](#operación-y-monitorización)
11. [Pruebas](#pruebas)
12. [Resultados](#resultados)
13. [Rendimiento](#rendimiento)
14. [Decisiones técnicas](#decisiones-técnicas)
15. [Estructura del repositorio](#estructura-del-repositorio)
16. [Evolución prevista](#evolución-prevista)
17. [Anexo: correspondencia con DP-750](#anexo-correspondencia-con-dp-750)

---

## Contexto de negocio

**RunCycle Store** es una tienda online de material deportivo para running y ciclismo, dirigida a particulares en España. Vende zapatillas, ropa técnica, accesorios (cascos, luces, bidones) y recambios de bicicleta, con tallas y variantes por color. Su misión es ayudar a deportistas amateur a encontrar el equipamiento adecuado a su talla y nivel, con una experiencia de compra sencilla.

El área de operaciones recibe cada pocos días una exportación de clientes y pedidos desde la plataforma de comercio electrónico. Hasta ahora esos ficheros se revisaban a mano, lo que provocaba tres problemas:

- **Devoluciones por talla** frecuentes que nadie medía por producto.
- **Pedidos que cambian de estado** (pendiente, enviado, entregado, devuelto) y que acababan duplicados o desactualizados en los informes.
- **Informes tardíos**: la dirección no veía ventas y devoluciones por categoría hasta que alguien preparaba la hoja de cálculo.

## Objetivos de la solución

1. Centralizar los datos de clientes y pedidos en un catálogo gobernado, con capas de calidad creciente.
2. Integrar cada nuevo lote sin duplicar pedidos y reflejando sus cambios de estado.
3. Impedir que datos incorrectos lleguen a los informes, sin perderlos: se guardan aparte con su motivo.
4. Publicar tablas de negocio listas para consultar: ventas diarias por categoría, devoluciones por producto e ingresos por cliente.
5. Ejecutar el proceso de forma automática, con reintentos y una verificación final que detenga la cadena si algo no cuadra.
6. Poder reproducir todo el entorno desde el repositorio.

Los datos del proyecto son sintéticos y reproducibles; no contienen datos personales reales.

---

## Arquitectura

![Arquitectura de la plataforma](docs/arquitectura.png)

El informe técnico completo, con las capturas de las ejecuciones, está en [`docs/proyecto.pdf`](docs/proyecto.pdf).

```mermaid
flowchart LR
    subgraph ORIGEN["Origen"]
        GEN["Exportación de la tienda<br/>(generador sintético)<br/>lote_1 y lote_2"]
        CSV1["clientes.csv"]
        CSV2["pedidos.csv"]
        GEN --> CSV1
        GEN --> CSV2
    end

    subgraph UC["Unity Catalog: catálogo runcycle_dp750"]
        VOL[("Volumen<br/>bronze.landing<br/>/lote_1 y /lote_2")]

        subgraph BRONZE["Esquema bronze"]
            B1["clientes_raw"]
            B2["pedidos_raw"]
        end

        subgraph SILVER["Esquema silver"]
            Q{"Reglas de<br/>calidad"}
            S1["clientes"]
            S2["pedidos"]
            QT["pedidos_quarantine<br/>(motivo de rechazo)"]
        end

        subgraph GOLD["Esquema gold"]
            G1["ventas_diarias_categoria"]
            G2["devoluciones_producto"]
            G3["ingresos_cliente"]
        end
    end

    CSV1 --> VOL
    CSV2 --> VOL
    VOL -->|"lectura + metadatos<br/>batch_id, load_date"| B1
    VOL --> B2
    B1 -->|"limpieza + MERGE INTO"| S1
    B2 --> Q
    Q -->|"válidos: MERGE INTO<br/>por pedido_id"| S2
    Q -->|"inválidos"| QT
    S1 --> G1
    S2 --> G1
    S2 --> G2
    S1 --> G3
    S2 --> G3

    subgraph JOB["Lakeflow Job: runcycle_pipeline (serverless)<br/>parámetros: load_date, batch_id · reintentos: 2"]
        T1["Paso 1: ingesta_bronze"] --> T2["Paso 2: calidad_y_merge_silver"] --> T3["Paso 3: agregados_gold"] --> T4["Paso 4: verificacion"]
    end

    JOB -.orquesta.-> UC
```

Los ficheros de cada lote llegan a un volumen de Unity Catalog. El job los carga sin modificar en **bronze**, los valida y limpia hacia **silver** (integrándolos con `MERGE INTO` y enviando los rechazos a cuarentena), recalcula los agregados de **gold** y termina con una tarea de verificación.

---

## Componentes

### Unity Catalog

| Objeto | Función |
|---|---|
| **Catálogo `runcycle_dp750`** | Contenedor de todos los objetos de la plataforma. Los aísla del resto del workspace y permite conceder permisos en un solo punto. |
| **Volumen `bronze.landing`** | Zona de aterrizaje de los ficheros, con una carpeta por lote (`/Volumes/runcycle_dp750/bronze/landing/lote_1/`). El acceso lo gobierna Unity Catalog, sin credenciales en el código. |
| **Esquema `bronze`** | Copia fiel de lo recibido, todo como texto, con columnas de auditoría (`batch_id`, `load_date`, `source_file`, `ingested_at`). No se limpia: es la fuente para reprocesar. |
| **Esquema `silver`** | Datos limpios, tipados y sin duplicados. Se actualiza con `MERGE INTO` por clave de negocio, de modo que reprocesar un lote no duplica filas. |
| **Tabla `silver.pedidos_quarantine`** | Filas que incumplen alguna regla, con el motivo, el lote y los valores originales. Nada se descarta en silencio y la calidad de cada lote es medible. |
| **Esquema `gold`** | Tablas de negocio listas para consulta o para un cuadro de mando. |

Todas las tablas y el volumen son **administrados** por Unity Catalog: la plataforma gestiona la ubicación, el ciclo de vida y el mantenimiento de Delta, y no hace falta configurar almacenamiento externo ni credenciales.

**Convención de nombres:** minúsculas y `snake_case`; sufijo `_raw` en bronze; nombres de negocio en silver y gold. En el código, los nombres completos de tres niveles (`catalogo.esquema.tabla`) se construyen a partir de parámetros en `src/runcycle/config.py`.

### Cómputo

| Opción | Uso | Motivo |
|---|---|---|
| **Serverless (notebooks y jobs)** | Tareas del Lakeflow Job y notebooks | Arranca en segundos, escala solo y no requiere dimensionar ni apagar clústeres. Es el cómputo de Databricks Free Edition. |
| **SQL Warehouse serverless** | Consultas de verificación, seguridad y análisis de gold | Optimizado para SQL analítico y cuadros de mando. |
| **Job compute clásico** | No se usa | No disponible en Free Edition. En Azure Databricks sería una alternativa para jobs programados con coste controlado. |

### Orquestación

| Tarea del Lakeflow Job | Función | Depende de |
|---|---|---|
| `ingesta_bronze` | Lee los CSV del lote indicado y los añade a bronze con sus metadatos. Si el lote no existe, falla con un mensaje explícito. | — |
| `calidad_y_merge_silver` | Aplica las reglas de calidad, envía los rechazos a cuarentena e integra los válidos en silver con `MERGE INTO`. | `ingesta_bronze` |
| `agregados_gold` | Recalcula las tablas de gold a partir de silver. | `calidad_y_merge_silver` |
| `verificacion` | Comprueba que bronze = válidos + cuarentena, que todos los válidos están en silver, que no hay duplicados, que la cuarentena coincide con el `resumen.json` del lote y que gold no está vacío. Si algo falla, el job termina en _Failed_. | `agregados_gold` |

- **Parámetros:** `catalogo`, `batch_id` (`lote_1`, `lote_2`, …) y `load_date` (`AAAA-MM-DD`). Llegan a cada notebook como widgets; rutas y nombres de tabla se derivan de ellos.
- **Reintentos:** 2 por tarea con 1 minuto de espera; la verificación no se reintenta porque repetirla no cambia el resultado.
- **Aislamiento de fallos:** si una tarea falla tras los reintentos, las siguientes quedan en _Upstream failed_; gold nunca se calcula sobre un silver incompleto.
- **Concurrencia:** `max_concurrent_runs: 1` con cola activa, para que dos lotes no ejecuten `MERGE` a la vez.

Un segundo job, `runcycle_generar_datos`, deposita los ficheros de los lotes en el volumen.

---

## Modelo de datos

### Ficheros de origen

`clientes.csv`

| Columna | Descripción |
|---|---|
| `cliente_id` | Identificador del cliente (`C0001`) |
| `nombre` | Nombre |
| `email` | Correo electrónico (puede venir nulo) |
| `ciudad` | Ciudad de España |
| `fecha_alta` | Fecha de alta (formatos mixtos) |

`pedidos.csv`

| Columna | Descripción |
|---|---|
| `pedido_id` | Identificador del pedido (`P000001`) |
| `cliente_id` | Cliente que compra |
| `fecha_pedido` | Fecha del pedido (formatos mixtos: `2026-11-24`, `24/11/2026`) |
| `producto` | Nombre del producto |
| `categoria` | `zapatillas`, `ropa`, `accesorios`, `recambios` |
| `talla` | Talla o variante (puede venir nula en accesorios) |
| `cantidad` | Unidades |
| `importe` | Importe total (a veces con texto, como `"89,90 EUR"`) |
| `estado` | Estado del pedido |

### Tablas por capa

| Capa | Tabla | Clave | Contenido |
|---|---|---|---|
| bronze | `clientes_raw` | — | Clientes tal cual llegan + metadatos de carga |
| bronze | `pedidos_raw` | — | Pedidos tal cual llegan + metadatos de carga |
| silver | `clientes` | `cliente_id` | Clientes limpios, emails en minúsculas, fecha tipada |
| silver | `pedidos` | `pedido_id` | Pedidos válidos, tipados (`DATE`, `DECIMAL(10,2)`, `INT`), con `updated_at` y `batch_id` |
| silver | `pedidos_quarantine` | — | Filas rechazadas + `motivo_rechazo`, `batch_id`, `load_date` |
| gold | `ventas_diarias_categoria` | `fecha`, `categoria` | Pedidos, unidades e ingresos por día y categoría (sin cancelados ni devueltos) |
| gold | `devoluciones_producto` | `producto` | Pedidos entregados, devueltos y tasa de devolución por producto |
| gold | `ingresos_cliente` | `cliente_id` | Número de pedidos, ingresos totales y ticket medio por cliente |

---

## Calidad del dato

Los ficheros de origen mezclan dos tipos de problemas, y el pipeline los trata de forma distinta:

| Tipo | Ejemplos | Tratamiento |
|---|---|---|
| **Ruido de formato** | Importes `"89,90 EUR"`, fechas `24/11/2026`, estados `ENTREGADO` o `" enviado "`, emails en mayúsculas, talla vacía en accesorios | Se **normaliza** en silver; no es motivo de rechazo. |
| **Errores de calidad** | `cliente_id` o `pedido_id` vacío, importe `-89.90`, `0.00` o `N/D`, fecha `31/02/2026` o futura, estado `perdido`, filas repetidas | Se **rechaza** a `pedidos_quarantine` con su motivo. |

Reglas aplicadas a cada pedido antes de pasar a silver:

| # | Regla | Condición para ser válido | Motivo en cuarentena |
|---|---|---|---|
| R1 | Identificadores obligatorios | `pedido_id` y `cliente_id` no nulos ni vacíos | `ID_NULO` |
| R2 | Importe válido | `importe` convertible a número y `> 0` (se admite coma decimal y se elimina el texto `EUR`) | `IMPORTE_INVALIDO` |
| R3 | Fecha válida | `fecha_pedido` interpretable (`AAAA-MM-DD` o `DD/MM/AAAA`) y no posterior a `load_date` | `FECHA_INVALIDA` |
| R4 | Estado permitido | `estado` dentro de {`pendiente`, `enviado`, `entregado`, `devuelto`, `cancelado`} | `ESTADO_INVALIDO` |
| R5 | Sin duplicados | Una sola fila por `pedido_id` dentro del lote; las copias sobrantes se rechazan | `DUPLICADO` |

- Una fila que incumple varias reglas registra todos los motivos (por ejemplo, `IMPORTE_INVALIDO;DUPLICADO`).
- Se cumple siempre que `filas del lote en bronze = válidas + cuarentena`; la tarea de verificación lo comprueba en cada ejecución.
- Un `pedido_id` que ya existe en silver no es un duplicado, sino una actualización (por ejemplo, de `enviado` a `entregado`), y la resuelve el `MERGE INTO`.

---

## Carga incremental

Los datos llegan en lotes. El proyecto trabaja con dos:

| Lote | Contenido |
|---|---|
| `lote_1` (`load_date` 2026-11-20) | Carga inicial con el histórico de 2026 (del 1 de enero al 19 de noviembre): 2.010 filas de clientes (2.000 clientes y 10 repetidos) y 15.120 filas de pedidos (15.000 pedidos y 120 copias duplicadas), con 340 errores de calidad. 460 rechazos esperados (3 %). |
| `lote_2` (`load_date` 2026-11-24) | Del 20 al 23 de noviembre: 180 filas de clientes (150 nuevos y 30 que cambian de ciudad) y 2.995 filas de pedidos: 2.500 pedidos nuevos, 400 cambios de estado de pedidos del lote 1, 50 pedidos reenviados sin cambios y 45 copias duplicadas, con 50 errores de calidad. 95 rechazos esperados. |

Cada lote incluye un `resumen.json` con los errores, los cambios de estado y los rechazos esperados, que la verificación usa para confirmar que la cuarentena recoge exactamente esas filas. Con la misma semilla (`750`) los lotes son siempre idénticos.

El `MERGE INTO` sobre `silver.pedidos` por `pedido_id`:

- **WHEN MATCHED** y algún campo ha cambiado (comparación con `<=>`, que trata los nulos) → actualiza el pedido.
- **WHEN NOT MATCHED** → inserta el pedido nuevo.
- Los pedidos reenviados sin cambios no se reescriben, y reprocesar un lote no altera el resultado: la carga es **idempotente**.

La cuarentena se reescribe por lote (`replaceWhere batch_id = …`) y gold se recalcula completo en cada ejecución. `DESCRIBE HISTORY` deja una versión de `silver.pedidos` por carga, con las filas insertadas y actualizadas.

---

## Seguridad y gobierno

**Principios**

- Sin contraseñas, tokens ni claves en el código o en el repositorio. La CLI de Databricks se autentica con un perfil local (`databricks auth login`) que queda fuera del control de versiones.
- Los ficheros se leen desde volúmenes de Unity Catalog, sin cadenas de conexión.
- Catálogo, esquemas y rutas llegan como parámetros.
- Datos 100 % sintéticos.

**Control de acceso por rol.** Dos grupos de Unity Catalog, creados en *Settings → Identity and access → Groups* sin permisos de administración del workspace, con los privilegios de [`sql/03_seguridad.sql`](sql/03_seguridad.sql):

| Grupo | Privilegios | Alcance |
|---|---|---|
| `runcycle_admins` | `ALL PRIVILEGES` en el catálogo `runcycle_dp750` | Gestión de objetos y permisos de la plataforma. |
| `runcycle_analistas` | `USE CATALOG` en el catálogo; `USE SCHEMA` y `SELECT` en `gold` | Lectura de las tablas de negocio. Sin acceso a bronze, silver ni a la cuarentena. |

`SHOW GRANTS ON SCHEMA runcycle_dp750.silver` devuelve únicamente `runcycle_admins`, lo que confirma que los analistas no acceden a silver. El workspace de Free Edition tiene una sola identidad, por lo que el efecto se verifica sobre los privilegios aplicados y no con un segundo usuario.

**Metadatos.** Cada tabla tiene un comentario que describe su contenido y su forma de carga, y su propietario se consulta en `information_schema.tables`. Unity Catalog registra además el linaje entre tablas.

---

## Despliegue

### Requisitos

- Workspace de **Databricks Free Edition** o **Azure Databricks** con Unity Catalog y cómputo serverless.
- Para el despliegue con bundles y las pruebas en local: [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) v0.218 o superior, Python 3.10+ y Java 17 con `JAVA_HOME` definido (para pyspark; ver [Pruebas](#pruebas)).

### 1. Unity Catalog

En el **SQL Editor**, con el SQL Warehouse serverless, ejecutar [`sql/01_catalogo_y_tablas.sql`](sql/01_catalogo_y_tablas.sql). Crea el catálogo `runcycle_dp750`, los esquemas `bronze`, `silver` y `gold` y el volumen `bronze.landing`. Es idempotente.

> Si el workspace no permite crear catálogos, puede usarse el catálogo `workspace`: sustituir `runcycle_dp750` en el SQL y pasar `catalogo=workspace` a los notebooks o al bundle (`--var catalogo=workspace`).

### 2a. Con Databricks Asset Bundles

Desde la raíz del repositorio:

```bash
databricks auth login --host https://<workspace>.cloud.databricks.com
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run -t dev runcycle_generar_datos
databricks bundle run -t dev runcycle_pipeline --params batch_id=lote_1,load_date=2026-11-20
databricks bundle run -t dev runcycle_pipeline --params batch_id=lote_2,load_date=2026-11-24
```

El bundle sube `notebooks/` y `src/` y crea los dos jobs (en el destino `dev` aparecen como `[dev <usuario>] runcycle_pipeline`). Para otro catálogo: `--var catalogo=<nombre>`.

### 2b. Desde la interfaz del workspace

1. Importar `notebooks/`, `src/runcycle/`, `sql/`, `jobs/` y `databricks.yml` en `/Workspace/Users/<usuario>/RunCycle-DP750/` (o crear un *Git folder* con la URL del repositorio).
2. En **Jobs & Pipelines → Create job → ⋮ → Edit as YAML**, pegar [`jobs/workspace_ui/runcycle_pipeline.job.yml`](jobs/workspace_ui/runcycle_pipeline.job.yml) y, en otro job, `runcycle_generar_datos.job.yml`, sustituyendo `<tu_usuario>`.
3. Lanzar `runcycle_generar_datos` y después `runcycle_pipeline` por lote con **Run now with different settings**.

El detalle está en [`jobs/configuracion.md`](jobs/configuracion.md).

### 3. Seguridad

Crear los grupos `runcycle_admins` y `runcycle_analistas` y ejecutar [`sql/03_seguridad.sql`](sql/03_seguridad.sql) tras la primera carga.

---

## Operación y monitorización

- **Estado de las ejecuciones:** *Jobs & Pipelines → runcycle_pipeline → Runs*, con el grafo de tareas, la duración, los intentos y la salida de cada notebook.
- **Comprobaciones de datos:** [`sql/02_consultas.sql`](sql/02_consultas.sql) muestra filas por lote y capa, rechazos por motivo, unicidad de `pedido_id`, `DESCRIBE HISTORY` y la comparación entre cargas con *time travel* (`VERSION AS OF`).
- **Gestión de fallos:** al lanzar el pipeline con un lote inexistente (`batch_id=lote_3`), `ingesta_bronze` falla con `No existe el lote lote_3`, se reintenta dos veces y el job termina en _Failed_; el resto de tareas queda en _Upstream failed_ y las tablas no cambian.
- **Historial de operaciones:** cada ejecución en el workspace (fecha, artefacto, parámetros y resultado) se registra en [`docs/ejecuciones/registro.md`](docs/ejecuciones/registro.md).
- **Coherencia con el repositorio:** el notebook de control `notebooks/99_verificar_workspace.py` calcula el SHA-256 de cada artefacto desplegado y muestra la definición real de los jobs, para detectar diferencias con el repositorio.

---

## Pruebas

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
pytest
```

44 pruebas sobre una SparkSession local: normalización del ruido de formato, cada regla R1-R5, separación de válidos y cuarentena, clientes, los tres agregados de gold y una prueba de integración que genera los lotes completos y comprueba que los rechazos coinciden con `resumen.json`.

Las reglas y transformaciones son expresiones de PySpark, así que las pruebas necesitan Spark en local:

- **Java 17** (JDK) instalado y la variable `JAVA_HOME` apuntando a él. Comprobación: `java -version`.
- **Python 3.10 o superior**, con el entorno virtual activado antes de `pytest`.
- `tests/conftest.py` indica a Spark que use el mismo intérprete Python que ejecuta `pytest` (`PYSPARK_PYTHON`).

Las 44 pruebas se han verificado en Linux (Python 3.13, pyspark 3.5.3, Java 21). En Windows, Spark necesita además `winutils.exe` y la variable `HADOOP_HOME`.

**Ejecución en Windows (PowerShell):**

1. Instalar Java 17 y definir `JAVA_HOME`:
   ```powershell
   $env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.<versión>-hotspot"
   $env:Path = "$env:JAVA_HOME\bin;$env:Path"
   ```
2. Descargar `winutils.exe` para Hadoop 3.3, dejarlo en `C:\hadoop\bin` y definir `HADOOP_HOME`:
   ```powershell
   $env:HADOOP_HOME = "C:\hadoop"
   $env:Path = "$env:HADOOP_HOME\bin;$env:Path"
   ```
3. Ejecutar con el Python del entorno virtual: `.\.venv\Scripts\python.exe -m pytest`.

**Alternativa en WSL (Ubuntu):** instalar `sudo apt install openjdk-17-jdk python3-venv` y usar los mismos comandos de Linux de arriba.

Los lotes pueden generarse también en local:

```bash
python src/runcycle/generador_datos.py --salida data/sample
```

---

## Resultados

Ejecución en Databricks Free Edition (cómputo serverless) el 24 de noviembre de 2026. Las cifras coinciden con las obtenidas en local con pyspark 3.5 y Delta Lake 3.2 sobre la misma lógica.

| Ejecución | Run | Resultado |
|---|---|---|
| Generación de lotes | `runcycle_generar_datos`, 50 s | `lote_1` y `lote_2` escritos en `/Volumes/runcycle_dp750/bronze/landing/` |
| Carga 1 (`lote_1`, 2026-11-20) | 760857686601066 | bronze 15.120 · válidos 14.660 · cuarentena 460 · `silver.pedidos` 14.660 insertadas · `silver.clientes` 2.000 |
| Carga 2 (`lote_2`, 2026-11-24) | 915414946493806 | bronze 2.995 · válidos 2.900 · cuarentena 95 · `silver.pedidos` 2.450 insertadas y 400 actualizadas (17.110 en total) · `silver.clientes` 150 insertadas y 30 actualizadas |
| Carga 2 repetida | 934304680029624 | 0 insertadas y 0 actualizadas en `silver.pedidos` y `silver.clientes` |
| Lote inexistente (`lote_3`) | 1099908674466524 | _Failed_ tras 3 intentos de `ingesta_bronze`; resto de tareas en _Upstream failed_; tablas sin cambios |

**Calidad por lote** (rechazos por motivo):

| Motivo | `lote_1` | `lote_2` |
|---|---|---|
| `IMPORTE_INVALIDO` | 120 | 17 |
| `DUPLICADO` | 118 | 43 |
| `ID_NULO` | 85 | 10 |
| `FECHA_INVALIDA` | 80 | 14 |
| `ESTADO_INVALIDO` | 55 | 9 |
| Dos motivos a la vez | 2 | 2 |
| **Total** | **460** | **95** |

**Evolución de `silver.pedidos` por estado**, tras la carga 1 → tras la carga 2: cancelado 958 → 1.124 · devuelto 1.184 → 1.634 · entregado 8.140 → 9.328 · enviado 2.933 → 3.376 · pendiente 1.445 → 1.648 (total 14.660 → 17.110).

- Ningún `pedido_id` repetido en `silver.pedidos`.
- `DESCRIBE HISTORY silver.pedidos`: v0 `CREATE TABLE`, v1 `MERGE` (carga 1), v2 `MERGE` (carga 2).
- De los 22 artefactos desplegados en el workspace, 21 coinciden byte a byte con el repositorio; `05_optimizacion` solo suma los 78 bytes que añade el editor de notebooks al abrirlo.

---

## Rendimiento

Estudio de `gold.ingresos_cliente` en `notebooks/05_optimizacion.py` (solo lectura, serverless con Photon, tras la segunda carga). Datos: `silver.pedidos` 17.110 filas en 2 ficheros (114 KB) y `silver.clientes` 2.150 filas en 2 ficheros (33 KB).

| Versión | Filas al join | Mediana (s) | Mín.-máx. (s) |
|---|---:|---:|---:|
| Original: join de las tablas completas y después agregación | 14.352 | 1,115 | 0,979-1,354 |
| Revisada (pipeline): agregación por cliente y después join | 2.089 | 1,035 | 0,952-1,258 |

Las dos versiones devuelven el mismo resultado. La revisada reduce un 85 % las filas que entran al join, pero el tiempo apenas cambia: el plan físico de la original muestra que Photon ya agrega antes del join y difunde `clientes`, así que el optimizador aplica por su cuenta casi toda la mejora. Se mantiene la versión revisada porque hace explícito el plan y escala mejor con más pedidos por cliente. `OPTIMIZE` no aporta nada: cada tabla ocupa 2 ficheros.

---

## Decisiones técnicas

| Decisión | Alternativa descartada | Motivo |
|---|---|---|
| Bronze guarda todo como texto | Inferir tipos al leer | Ningún fichero mal formado se pierde en la ingesta; el tipado y la validación ocurren en silver, donde se pueden explicar. |
| Cuarentena con motivo en vez de descartar | Filtrar filas inválidas | El negocio puede revisar y corregir los rechazos, y la calidad de cada lote se mide. |
| `MERGE INTO` con detección de cambios `<=>` | Sobrescribir silver en cada carga | Conserva el histórico, refleja cambios de estado y evita escrituras cuando el registro no cambia. |
| `MERGE` escrito en SQL | API `DeltaTable` de Python | Más legible y fácil de revisar; la misma sentencia sirve en el SQL Editor. |
| Lógica en `src/`, notebooks finos | Todo en notebooks | Permite probar con `pytest` sin Databricks y reutilizar el código. |
| Tablas y volumen administrados | Ubicaciones externas | No requiere credenciales de almacenamiento y delega el mantenimiento de Delta en la plataforma. |
| Verificación como tarea del job | Revisión manual posterior | Un lote inconsistente detiene la cadena y queda visible en el historial del job. |
| Despliegue por bundle y por interfaz | Solo uno de ellos | El bundle automatiza; la definición `workspace_ui/` permite desplegar sin CLI ni tokens. |

---

## Estructura del repositorio

```text
.
├── README.md
├── databricks.yml                    # Databricks Asset Bundle (variables y destino dev)
├── requirements.txt                  # pyspark y pytest para las pruebas en local
├── pytest.ini
├── .gitignore
├── docs/
│   ├── arquitectura.png              # Diagrama de arquitectura
│   ├── proyecto.md                   # Informe técnico del proyecto (fuente del PDF)
│   ├── proyecto.pdf                  # Informe técnico en PDF
│   ├── capturas/                     # Capturas del workspace (C01-C20)
│   └── ejecuciones/registro.md       # Historial de operaciones en el workspace
├── data/sample/                      # Lotes de ejemplo (datos sintéticos)
├── notebooks/
│   ├── 00_generar_datos.py           # Deposita lote_1 y lote_2 en el volumen
│   ├── 01_ingesta.py                 # CSV a bronze
│   ├── 02_limpieza.py                # Reglas R1-R5, cuarentena y MERGE INTO silver
│   ├── 03_transformacion.py          # Agregados de gold
│   ├── 04_validacion.py              # Verificación del lote
│   ├── 05_optimizacion.py            # Estudio de rendimiento (solo lectura)
│   └── 99_verificar_workspace.py     # Control: artefactos desplegados frente al repositorio
├── presentacion/
│   └── dp750-project.pptx            # Presentación del proyecto
├── sql/
│   ├── 01_catalogo_y_tablas.sql      # Catálogo, esquemas y volumen
│   ├── 02_consultas.sql              # Comparación entre cargas, cuarentena, historial
│   └── 03_seguridad.sql              # Permisos por grupo y metadatos
├── src/runcycle/
│   ├── config.py                     # Nombres de tablas y rutas a partir del catálogo
│   ├── generador_datos.py            # Datos sintéticos (solo librería estándar)
│   ├── ingesta.py                    # Bronze: lectura como texto y metadatos
│   ├── calidad.py                    # Normalización y reglas R1-R5
│   ├── transformaciones.py           # Clientes (silver) y agregados de gold
│   ├── optimizacion.py               # Versión original y revisada de ingresos_cliente, medición
│   └── delta_utils.py                # MERGE INTO, cuarentena y escritura de gold
├── jobs/
│   ├── configuracion.md              # Creación y ejecución de los jobs
│   ├── runcycle_jobs.yml             # Jobs para el Asset Bundle
│   └── workspace_ui/                 # Misma definición para "Edit as YAML"
└── tests/
    ├── conftest.py                   # SparkSession local
    ├── test_calidad.py               # Normalización y reglas
    ├── test_transformaciones.py      # Clientes y gold
    ├── test_generador.py             # Generador + reglas = rechazos esperados
    └── test_optimizacion.py          # Mismo resultado y menos filas al join
```

---

## Evolución prevista

- **Automatización:** programación diaria del job y notificaciones por correo ante fallos.
- **Calidad declarativa:** migrar las reglas a *expectations* de Lakeflow Declarative Pipelines.
- **Consumo:** cuadro de mando sobre las tablas de gold para la dirección.

---

## Anexo: correspondencia con DP-750

El proyecto se desarrolló como caso práctico de la certificación **Microsoft DP-750: Implementing Data Engineering Solutions using Azure Databricks**. Áreas que cubre:

| Área | Dónde se aplica |
|---|---|
| Entorno y Unity Catalog | [Componentes](#componentes): catálogo, esquemas, volumen, objetos administrados y elección de cómputo |
| Seguridad y gobierno | [Seguridad y gobierno](#seguridad-y-gobierno): permisos por grupo, metadatos y propietarios |
| Ingesta, limpieza y transformación | [Calidad del dato](#calidad-del-dato) y [Modelo de datos](#modelo-de-datos) |
| Delta Lake e ingesta incremental | [Carga incremental](#carga-incremental) |
| Calidad de datos | [Calidad del dato](#calidad-del-dato) y la tarea `verificacion` |
| Orquestación | [Orquestación](#orquestación) y [Operación y monitorización](#operación-y-monitorización) |
| Optimización y rendimiento | [Rendimiento](#rendimiento) |
| Desarrollo y despliegue reproducible | [Despliegue](#despliegue), [Pruebas](#pruebas) y [Estructura del repositorio](#estructura-del-repositorio) |
