# RunCycle Store · Plataforma de datos de pedidos

**Informe técnico del proyecto**

Pipeline incremental de clientes y pedidos sobre Databricks, Unity Catalog y Delta Lake

| | |
|---|---|
| **Fecha** | Noviembre de 2026 |
| **Entorno** | Databricks Free Edition · Unity Catalog · cómputo serverless |

<!-- Fuente de docs/proyecto.pdf. Las imágenes están en docs/arquitectura.png y docs/capturas/. -->

---

## Índice

1. Portada
2. Objetivo del proyecto
3. Caso de uso y fuentes de datos
4. Diagrama de arquitectura
5. Modelo y estructura de los datos
6. Bloques DP-750 implementados
7. Código, consultas y configuración clave
8. Calidad, seguridad y automatización
9. Ejecuciones y resultados
10. Problemas encontrados y soluciones
11. Conclusiones

Anexo. Relación de capturas

---

## 1. Portada

La portada de este documento recoge el título del proyecto, la fecha y el entorno de ejecución.

## 2. Objetivo del proyecto

RunCycle Store necesita convertir las exportaciones periódicas de su tienda online en información fiable para la toma de decisiones. El proyecto construye una plataforma de datos sobre Databricks que:

- centraliza clientes y pedidos en un catálogo gobernado con Unity Catalog, organizado en capas bronze, silver y gold;
- integra cada nuevo lote de forma incremental, sin duplicar pedidos y reflejando sus cambios de estado;
- aísla los registros erróneos en una cuarentena con el motivo del rechazo, en lugar de descartarlos;
- publica tablas de negocio de ventas, devoluciones e ingresos por cliente;
- se ejecuta de forma automática con un Lakeflow Job que reintenta, se detiene ante errores y verifica cada carga;
- puede reproducirse por completo desde el repositorio de código.

## 3. Caso de uso y fuentes de datos

### 3.1 La empresa

RunCycle Store es una tienda online de material de running y ciclismo dirigida a particulares en España: zapatillas, ropa técnica, accesorios y recambios de bicicleta, con tallas y variantes. El negocio tiene tres necesidades de información:

- **Devoluciones por talla.** Son frecuentes y no se medían por producto.
- **Seguimiento de pedidos.** Un pedido pasa por varios estados (pendiente, enviado, entregado, devuelto o cancelado) y los informes deben mostrar siempre el último.
- **Visión diaria de ventas.** La dirección quiere ventas y devoluciones por categoría sin esperar a un informe manual.

### 3.2 Fuentes de datos

La tienda exporta dos ficheros CSV por lote: `clientes.csv` y `pedidos.csv`. Para el proyecto se generan con un generador propio (`src/runcycle/generador_datos.py`) que reproduce los problemas de una exportación real y, con la semilla 750, produce siempre los mismos datos. Todos los datos son sintéticos.

| Lote | Fecha de carga | Contenido |
|---|---|---|
| `lote_1` | 2026-11-20 | Histórico del 1 de enero al 19 de noviembre: 2.010 filas de clientes y 15.120 de pedidos |
| `lote_2` | 2026-11-24 | Del 20 al 23 de noviembre: 180 filas de clientes (150 nuevos y 30 cambios de ciudad) y 2.995 de pedidos (2.500 nuevos, 400 cambios de estado, 50 reenvíos sin cambios y 45 copias duplicadas) |

Los ficheros presentan dos clases de problemas:

- **Ruido de formato**, que se corrige: importes como `"89,90 EUR"`, fechas `DD/MM/AAAA`, estados en mayúsculas o con espacios.
- **Errores de calidad**, que se rechazan: identificadores vacíos, importes negativos, nulos o no numéricos, fechas imposibles o futuras, estados desconocidos y filas repetidas.

Cada lote incluye un `resumen.json` con los errores y rechazos esperados, que sirve como referencia para verificar el resultado.

![C01 · Volumen bronze.landing con una carpeta por lote](capturas/c01_volumen_landing.png)

*C01. Volumen administrado `bronze.landing` con las carpetas `lote_1` y `lote_2`.*

## 4. Diagrama de arquitectura

![Arquitectura de la plataforma](arquitectura.png)

*Figura de arquitectura. Flujo de los datos desde el origen hasta gold, orquestación y repositorio.*

La arquitectura sigue el patrón medallion dentro del catálogo `runcycle_dp750`:

1. **Aterrizaje.** Los ficheros de cada lote se depositan en el volumen administrado `bronze.landing`, en una carpeta por lote.
2. **Bronze.** Se cargan sin modificar, como texto, con columnas de auditoría (`batch_id`, `load_date`, `source_file`, `ingested_at`). Es la fuente para reprocesar.
3. **Silver.** Se normaliza el formato, se aplican cinco reglas de calidad y los registros válidos se integran con `MERGE INTO` por clave de negocio. Los inválidos van a `pedidos_quarantine` con su motivo.
4. **Gold.** Se recalculan tres tablas de negocio a partir de silver.
5. **Orquestación.** Un Lakeflow Job encadena ingesta, calidad, agregación y verificación, con parámetros por lote y reintentos.

Todo el procesamiento se ejecuta en cómputo serverless: arranca en segundos, no requiere dimensionar clústeres y es el cómputo disponible en Databricks Free Edition. Las consultas de análisis y control se ejecutan en un SQL Warehouse serverless. Ambos se detienen solos cuando no hay carga, de modo que no quedan recursos encendidos ni costes sin uso. Los objetos se consultan siempre con su nombre completo de tres niveles (`catalogo.esquema.tabla`) y el catálogo llega como parámetro, por lo que el mismo código sirve en otro catálogo sin cambios.

## 5. Modelo y estructura de los datos

| Capa | Tabla | Clave | Contenido |
|---|---|---|---|
| bronze | `clientes_raw` | — | Clientes tal cual llegan + metadatos de carga |
| bronze | `pedidos_raw` | — | Pedidos tal cual llegan + metadatos de carga |
| silver | `clientes` | `cliente_id` | Clientes limpios, emails en minúsculas, fecha tipada |
| silver | `pedidos` | `pedido_id` | Pedidos válidos y tipados (`DATE`, `DECIMAL(10,2)`, `INT`), con `updated_at` y `batch_id` |
| silver | `pedidos_quarantine` | — | Filas rechazadas + `motivo_rechazo`, `batch_id`, `load_date` |
| gold | `ventas_diarias_categoria` | `fecha`, `categoria` | Pedidos, unidades e ingresos por día y categoría (sin cancelados ni devueltos) |
| gold | `devoluciones_producto` | `producto` | Pedidos entregados, devueltos y tasa de devolución |
| gold | `ingresos_cliente` | `cliente_id` | Número de pedidos, ingresos totales y ticket medio |

Todas las tablas y el volumen son administrados por Unity Catalog, de modo que la plataforma gestiona su ubicación y mantenimiento sin credenciales de almacenamiento. Los nombres siguen `snake_case`, con sufijo `_raw` en bronze y nombres de negocio en silver y gold.

![C02 · Catálogo runcycle_dp750 con sus tres esquemas y ocho tablas](capturas/c02_catalogo_tablas.png)

*C02. Catálogo `runcycle_dp750`: esquemas bronze, silver y gold con sus 8 tablas y el volumen de aterrizaje.*

El código se organiza en el repositorio y se despliega con la misma estructura en el workspace:

| Carpeta | Contenido |
|---|---|
| `src/runcycle/` | Paquete Python con la lógica: configuración, ingesta, reglas de calidad, transformaciones y escritura Delta |
| `notebooks/` | Un notebook por tarea del job (`00_generar_datos` a `04_validacion`), el estudio de rendimiento (`05_optimizacion`) y un notebook de control |
| `sql/` | Catálogo y tablas, consultas de análisis y seguridad |
| `jobs/` | Definición de los jobs para el Asset Bundle y para el editor YAML del workspace |
| `tests/` | 44 pruebas `pytest` |

![C03 · Carpeta del proyecto en el workspace](capturas/c03_workspace_repo.png)

*C03. Carpeta del proyecto en el workspace con la misma estructura que el repositorio.*

## 6. Bloques DP-750 implementados

| Bloque | Implementación |
|---|---|
| A. Configuración del entorno y Unity Catalog | Catálogo, tres esquemas, volumen y tablas administradas; convención de nombres; cómputo serverless |
| B. Seguridad y gobierno | Grupos por rol (administradores y analistas), privilegios mínimos por esquema, comentario y propietario de cada tabla, linaje |
| C. Ingesta, limpieza y transformación | Lectura de CSV a bronze, normalización y tipado en silver, agregaciones y join en gold |
| D. Delta Lake e ingesta incremental | `MERGE INTO` por clave de negocio, historial de versiones y comparación entre cargas |
| E. Calidad de datos y control de errores | Cinco reglas, cuarentena con motivo, verificación automática y aislamiento de fallos |
| F. Orquestación y automatización | Lakeflow Job de cuatro tareas con parámetros, reintentos, tiempos máximos y cola |
| G. Optimización y rendimiento | Estudio de `gold.ingresos_cliente`: tamaño de los datos, plan de ejecución, versión original y revisada con el mismo resultado, filas que entran al join y tiempos medidos |
| H. Desarrollo, pruebas y despliegue reproducible | Código modular en `src/`, 44 pruebas, configuración separada del código, Asset Bundle y verificación por SHA-256 entre repositorio y workspace |

## 7. Código, consultas y configuración clave

### 7.1 Estructura en Unity Catalog

`sql/01_catalogo_y_tablas.sql` crea el catálogo, los esquemas y el volumen, cada uno con su comentario descriptivo.

```sql
CREATE CATALOG IF NOT EXISTS runcycle_dp750
  COMMENT 'RunCycle Store: pipeline de pedidos de la tienda online de running y ciclismo.';

CREATE SCHEMA IF NOT EXISTS runcycle_dp750.bronze
  COMMENT 'Capa bronze: datos tal cual llegan de los CSV, con metadatos de carga.';
CREATE SCHEMA IF NOT EXISTS runcycle_dp750.silver
  COMMENT 'Capa silver: clientes y pedidos limpios, tipados y deduplicados, y la cuarentena.';
CREATE SCHEMA IF NOT EXISTS runcycle_dp750.gold
  COMMENT 'Capa gold: tablas de negocio para informes.';

CREATE VOLUME IF NOT EXISTS runcycle_dp750.bronze.landing
  COMMENT 'Ficheros CSV crudos de RunCycle Store, una carpeta por lote.';
```

### 7.2 Reglas de calidad

`src/runcycle/calidad.py` evalúa las cinco reglas sobre cada fila. Cada regla añade su motivo y una fila es válida si no acumula ninguno.

```python
motivos = F.array(
    F.when(F.col("pedido_id").isNull() | F.col("cliente_id").isNull(), F.lit("ID_NULO")),
    F.when(F.col("importe").isNull() | (F.col("importe") <= 0), F.lit("IMPORTE_INVALIDO")),
    F.when(F.col("fecha_pedido").isNull() | (F.col("fecha_pedido") > fecha_carga), F.lit("FECHA_INVALIDA")),
    F.when(F.col("estado").isNull() | ~F.col("estado").isin(*ESTADOS_VALIDOS), F.lit("ESTADO_INVALIDO")),
    F.when(F.col("pedido_id").isNotNull() & (F.col("_ocurrencia") > 1), F.lit("DUPLICADO")),
)
df.withColumn("motivo_rechazo", F.concat_ws(";", F.filter(motivos, lambda m: m.isNotNull())))
```

### 7.3 Integración incremental

`src/runcycle/delta_utils.py` integra los registros válidos con `MERGE INTO`. Solo se actualiza un registro si alguno de sus campos ha cambiado; la comparación `<=>` trata correctamente los nulos, de modo que repetir un lote no modifica nada.

```python
hay_cambio = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in columnas_cambio)
spark.sql(f"""
    MERGE INTO {tabla} AS t
    USING {vista} AS s
    ON t.{clave} = s.{clave}
    WHEN MATCHED AND ({hay_cambio}) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
```

La cuarentena se reescribe por lote con `replaceWhere` (`batch_id = '<lote>'`) y las tablas gold se recalculan completas en cada ejecución.

### 7.4 Orquestación

`jobs/runcycle_jobs.yml` define el job del Asset Bundle: parámetros, una sola ejecución simultánea con cola, y reintentos y tiempo máximo por tarea.

```yaml
runcycle_pipeline:
  name: runcycle_pipeline
  parameters:
    - name: catalogo
      default: ${var.catalogo}
    - name: batch_id
      default: lote_1
    - name: load_date
      default: "2026-11-20"
  max_concurrent_runs: 1
  queue:
    enabled: true
  tasks:
    - task_key: ingesta_bronze
      notebook_task:
        notebook_path: ../notebooks/01_ingesta.py
      max_retries: 2
      min_retry_interval_millis: 60000
      timeout_seconds: 1800
    - task_key: calidad_y_merge_silver
      depends_on:
        - task_key: ingesta_bronze
      # ... agregados_gold y verificacion siguen el mismo patrón
```

### 7.5 Consultas de control

`sql/02_consultas.sql` comprueba el resultado de cada carga. Por ejemplo, los rechazos por lote y motivo:

```sql
SELECT batch_id, motivo_rechazo, COUNT(*) AS filas
FROM runcycle_dp750.silver.pedidos_quarantine
GROUP BY batch_id, motivo_rechazo
ORDER BY batch_id, filas DESC;
```

## 8. Calidad, seguridad y automatización

### 8.1 Calidad del dato

| Regla | Condición para ser válido | Motivo |
|---|---|---|
| R1 | `pedido_id` y `cliente_id` informados | `ID_NULO` |
| R2 | Importe numérico y mayor que cero | `IMPORTE_INVALIDO` |
| R3 | Fecha interpretable y no posterior a la fecha de carga | `FECHA_INVALIDA` |
| R4 | Estado en {pendiente, enviado, entregado, devuelto, cancelado} | `ESTADO_INVALIDO` |
| R5 | Una sola fila por `pedido_id` dentro del lote | `DUPLICADO` |

Una fila que incumple varias reglas registra todos los motivos. Al final de cada carga, la tarea de verificación comprueba que las filas del lote en bronze sean exactamente las válidas más las de cuarentena, que no haya `pedido_id` repetidos en silver, que la cuarentena coincida con el `resumen.json` del lote y que gold contenga datos. Si alguna comprobación falla, el job se detiene y queda en _Failed_.

![C09 · Rechazos por lote y motivo](capturas/c09_consultas_cuarentena.png)

*C09. Rechazos por lote y motivo en `silver.pedidos_quarantine`.*

### 8.2 Seguridad y gobierno

El acceso se organiza por rol mediante dos grupos sin permisos de administración del workspace:

| Grupo | Privilegios | Alcance |
|---|---|---|
| `runcycle_admins` | `ALL PRIVILEGES` en el catálogo | Gestión de objetos y permisos |
| `runcycle_analistas` | `USE CATALOG`; `USE SCHEMA` y `SELECT` en `gold` | Solo lectura de las tablas de negocio |

`SHOW GRANTS` sobre el esquema silver devuelve únicamente el grupo de administradores, lo que confirma que los analistas no acceden a datos intermedios ni a la cuarentena. Al disponer el entorno de una única identidad, la verificación se basa en los privilegios efectivamente aplicados. Cada tabla incluye además un comentario descriptivo, su propietario es consultable en `information_schema.tables` y Unity Catalog registra el linaje entre tablas.

No hay contraseñas, tokens ni claves en el código; los ficheros se leen desde volúmenes gobernados y los nombres de catálogo y rutas llegan como parámetros.

![C13 · Grupos del proyecto](capturas/c13_grupos.png)

*C13. Grupos `runcycle_admins` y `runcycle_analistas`.*

![C14 · Privilegios aplicados](capturas/c14_show_grants.png)

*C14. `SHOW GRANTS` sobre gold: administradores con todos los privilegios heredados del catálogo y analistas con `USE SCHEMA` y `SELECT`.*

![C17 · Linaje de silver.pedidos](capturas/c17_linaje.png)

*C17. Linaje de `silver.pedidos` registrado por Unity Catalog: procede de `bronze.pedidos_raw` a través del notebook `02_limpieza` y alimenta las tres tablas de gold, el notebook de validación y las consultas de control.*

### 8.3 Automatización

El Lakeflow Job `runcycle_pipeline` ejecuta cuatro tareas en serie: `ingesta_bronze`, `calidad_y_merge_silver`, `agregados_gold` y `verificacion`. Recibe el catálogo, el lote y la fecha de carga como parámetros. Cada tarea se reintenta dos veces con un minuto de espera, salvo la verificación, y el job admite una sola ejecución simultánea con cola, para que dos lotes no integren datos a la vez. Un segundo job, `runcycle_generar_datos`, deposita los lotes en el volumen.

![C04 · Grafo del job](capturas/c04_job_grafo.png)

*C04. Grafo de las cuatro tareas de `runcycle_pipeline`.*

![C05 · Definición del job](capturas/c05_job_yaml.png)

*C05. Definición del job: reintentos, tiempos máximos, cola y parámetros.*

El estado de cada ejecución se observa en el historial del job, con la duración, los intentos y el resultado de cada tarea, y en la salida de cada notebook.

![C18 · Historial de ejecuciones del job](capturas/c18_historial_job.png)

*C18. Historial de `runcycle_pipeline`: carga 1, carga 2, carga 2 repetida y la ejecución fallida con un lote inexistente.*

### 8.4 Reproducción desde el repositorio

La solución completa se reproduce desde el repositorio en tres pasos:

1. **Unity Catalog.** Ejecutar `sql/01_catalogo_y_tablas.sql` en el SQL Editor. Crea el catálogo, los esquemas y el volumen, y es idempotente.
2. **Código y jobs.** Con la CLI de Databricks, `databricks bundle deploy -t dev` sube `notebooks/` y `src/` y crea los dos jobs a partir de `databricks.yml` y `jobs/runcycle_jobs.yml`. Sin CLI, se importan las carpetas en el workspace y los jobs se crean pegando `jobs/workspace_ui/*.job.yml` en *Edit as YAML*.
3. **Ejecución.** Lanzar `runcycle_generar_datos` y después `runcycle_pipeline` con `lote_1` y con `lote_2`. Las tablas bronze, silver y gold se crean en la primera carga.

Configuración del workspace que se crea a mano, porque no forma parte del código:

| Elemento | Cómo se crea | Evidencia |
|---|---|---|
| Grupos `runcycle_admins` y `runcycle_analistas` | Settings → Identity and access → Groups → Add group, sin miembros ni permisos de administración | C13 |
| Privilegios y comentarios de las tablas | `sql/03_seguridad.sql` tras la primera carga | C14 |
| Jobs, si no se usa la CLI | *Edit as YAML* con los ficheros de `jobs/workspace_ui/` | C05 |

El notebook de control `notebooks/99_verificar_workspace.py` compara después cada artefacto desplegado con el repositorio.

### 8.5 Rendimiento

Se ha estudiado el agregado `gold.ingresos_cliente`, la única operación del pipeline que combina un join con una agregación. El estudio está en `notebooks/05_optimizacion.py` y en `src/runcycle/optimizacion.py`, solo lee las tablas de silver y se ejecutó en cómputo serverless (Photon) tras la segunda carga.

**Estado inicial.** `silver.pedidos` tiene 17.110 filas y 12 columnas en 2 ficheros (114 KB) y `silver.clientes`, 2.150 filas y 8 columnas en 2 ficheros (33 KB). La versión original unía las dos tablas completas y agregaba después, de modo que al join llegaban todas las filas de pedidos que son venta.

**Optimización.** La versión que usa el pipeline (`transformaciones.ingresos_cliente`) lee solo las columnas necesarias, agrega por `cliente_id` y une el resultado con `clientes`. Al join llega una fila por cliente. Las dos versiones devuelven exactamente las mismas filas; dos pruebas de `tests/test_optimizacion.py` lo comprueban, junto con la reducción de filas.

| Versión | Filas que entran al join | Mediana (s) | Mín. (s) | Máx. (s) |
|---|---:|---:|---:|---:|
| Original: join y después agregación | 14.352 | 1,115 | 0,979 | 1,354 |
| Revisada: agregación y después join | 2.089 | 1,035 | 0,952 | 1,258 |

*Tiempo de traer el resultado completo, mediana de 5 ejecuciones tras una de calentamiento.*

![C19 · Comparación de las dos versiones](capturas/c19_optimizacion_resultado.png)

*C19. Mismo resultado en las dos versiones, filas que entran al join y tiempos medidos.*

**Resultado.** La versión revisada reduce un 85 % las filas que entran al join, pero el tiempo apenas cambia (unos 80 ms, dentro de la variación entre ejecuciones). El plan físico de la versión original explica por qué: el optimizador ya inserta una agregación parcial (`PhotonGroupingAgg`) antes del `PhotonBroadcastHashJoin` y difunde la tabla pequeña, así que aplica por su cuenta casi toda la mejora. Con este volumen la ganancia no es significativa. Se mantiene la versión revisada porque hace explícito el plan, no depende de que el optimizador lo deduzca y escala mejor si crece el número de pedidos por cliente. No se aplicaron `OPTIMIZE` ni *liquid clustering*: cada tabla ocupa 2 ficheros y no hay nada que compactar.

![C20 · Plan físico de la versión original](capturas/c20_optimizacion_plan.png)

*C20. Plan físico de la versión original: Photon agrega antes del join aunque la consulta no lo pida.*

## 9. Ejecuciones y resultados

La plataforma se desplegó y ejecutó en Databricks Free Edition el 24 de noviembre de 2026. Cada ejecución quedó registrada en el historial de operaciones del proyecto (`docs/ejecuciones/registro.md`).

| Ejecución | Resultado |
|---|---|
| Generación de lotes | `lote_1` y `lote_2` depositados en el volumen en 50 s |
| Carga 1 (`lote_1`) | bronze 15.120 · válidos 14.660 · cuarentena 460 · 14.660 pedidos insertados · 2.000 clientes |
| Carga 2 (`lote_2`) | bronze 2.995 · válidos 2.900 · cuarentena 95 · 2.450 pedidos insertados y 400 actualizados (17.110 en total) · 150 clientes insertados y 30 actualizados |
| Carga 2 repetida | 0 filas insertadas y 0 actualizadas: la carga es idempotente |
| Lote inexistente | _Failed_ tras 3 intentos de la ingesta; resto de tareas en _Upstream failed_; tablas sin cambios |

![C06 · Generación de lotes](capturas/c06_generar_datos_ok.png)

*C06. Ejecución correcta del job `runcycle_generar_datos`.*

![C07 · Carga 1](capturas/c07_carga1_ok.png)

*C07. Carga 1: las cuatro tareas terminan correctamente.*

![C08 · Carga 2](capturas/c08_carga2_merge.png)

*C08. Carga 2: el `MERGE` inserta 2.450 pedidos y actualiza 400.*

Las cargas 1 y 2 se ejecutaron con los nombres iniciales de los notebooks (`01_ingesta_bronze`, `02_silver_calidad_merge`, etc.), que después se alinearon con la estructura final del repositorio sin cambiar su contenido. La carga 2 repetida y la prueba de fallo ya usan los nombres finales.

![C16 · Carga 2 repetida](capturas/c16_carga2_repetida.png)

*C16. Carga 2 repetida: 0 insertadas y 0 actualizadas.*

**Calidad por lote.** Los rechazos coinciden exactamente con los esperados en el `resumen.json` de cada lote:

| Motivo | `lote_1` | `lote_2` |
|---|---|---|
| `IMPORTE_INVALIDO` | 120 | 17 |
| `DUPLICADO` | 118 | 43 |
| `ID_NULO` | 85 | 10 |
| `FECHA_INVALIDA` | 80 | 14 |
| `ESTADO_INVALIDO` | 55 | 9 |
| Dos motivos a la vez | 2 | 2 |
| **Total** | **460** | **95** |

**Evolución de los pedidos.** Tras la segunda carga, los estados reflejan la actividad de la semana: cancelado 958 → 1.124, devuelto 1.184 → 1.634, entregado 8.140 → 9.328, enviado 2.933 → 3.376 y pendiente 1.445 → 1.648. No hay ningún `pedido_id` repetido en silver. El historial de la tabla tiene cinco versiones: la creación, un `MERGE` por cada carga, el `MERGE` de la carga 2 repetida (Delta lo registra aunque no inserte ni actualice filas) y el comentario descriptivo añadido al aplicar la configuración de gobierno.

![C10 · Historial de silver.pedidos](capturas/c10_describe_history.png)

*C10. `DESCRIBE HISTORY silver.pedidos`: 0 CREATE TABLE AS SELECT, 1 MERGE (carga 1), 2 MERGE (carga 2), 3 MERGE (carga 2 repetida) y 4 SET TBLPROPERTIES.*

**Gestión de fallos.** Al lanzar el pipeline con un lote que no existe, la ingesta falla con un mensaje explícito, se reintenta dos veces y el resto de tareas no llega a ejecutarse. Gold nunca se calcula sobre datos incompletos.

![C11 · Ejecución fallida](capturas/c11_fallo_grafo.png)

*C11. `ingesta_bronze` falla tras 3 intentos y el resto de tareas queda en _Upstream failed_.*

![C12 · Mensaje de error](capturas/c12_fallo_error.png)

*C12. Mensaje de error del último intento: `No existe el lote lote_3`.*

**Calidad del código y despliegue.** Las 44 pruebas automáticas se han verificado en Linux (Python 3.13, pyspark 3.5.3, Java 21). En Windows, Spark necesita además `winutils.exe` y la variable `HADOOP_HOME`; los pasos están en el README. El notebook de control `99_verificar_workspace` compara por SHA-256 los 22 artefactos desplegados en el workspace con el repositorio: 21 coinciden byte a byte y `05_optimizacion` tiene 78 bytes más, los que añade el editor de notebooks al abrir un notebook en el workspace (le ocurre igual al propio notebook de control).

## 10. Problemas encontrados y soluciones

| Problema | Solución adoptada |
|---|---|
| Desplegar sin crear tokens personales ni configurar la CLI en el entorno de trabajo | Se mantienen dos definiciones equivalentes de los jobs: el Asset Bundle para despliegues automatizados y una versión para el editor YAML del workspace, que permite desplegar desde la interfaz sin credenciales. |
| La importación del proyecto completo como archivo comprimido no se completaba | Importación por artefacto respetando la estructura de carpetas del repositorio. |
| Los notebooks necesitan importar el paquete `runcycle` | Cada notebook añade `../src` al `sys.path`, de modo que funcionan igual en el workspace y en un *Git folder*. |
| Riesgo de diferencias entre lo desplegado y lo versionado | Historial de operaciones y un notebook de control que compara por SHA-256 cada artefacto del workspace con el repositorio. |
| Renombrar notebooks deja jobs apuntando a rutas antiguas | La definición del job se mantiene en el repositorio y se vuelve a aplicar tras cada cambio; una nueva ejecución confirma las rutas. |
| Formatos mezclados en los ficheros de origen | Se separa el ruido de formato (se normaliza) de los errores de calidad (se rechazan), para no perder datos válidos. |
| Reprocesar un lote podía duplicar información | `MERGE INTO` por clave de negocio y cuarentena reescrita por lote: repetir una carga no altera el resultado. |
| El control de acceso requiere identidades | Creación de grupos por rol sin permisos de administración y concesión de privilegios mínimos por esquema. |
| La primera medición de rendimiento comparaba resultados con `exceptAll`, que fallaba en serverless | Comparación por filas ordenadas tras traer el resultado, válida con cualquier tipo de columna. |
| Las pruebas locales dependen de Spark | Java 17 y el intérprete del entorno virtual fijado en `tests/conftest.py`; en Windows se documenta además `winutils.exe` y `HADOOP_HOME`. |

**Incidencias habituales al reproducir el proyecto**

- *No se puede crear el catálogo:* usar el catálogo `workspace` y pasar `catalogo=workspace`.
- *`No existe el lote …`:* falta ejecutar antes la generación de lotes o el `batch_id` es incorrecto.
- *La verificación falla:* revisar si un lote se cargó con otra fecha; la salida de la tarea indica qué comprobación no se cumple.

## 11. Conclusiones

La plataforma convierte ficheros heterogéneos y con errores en tablas de negocio fiables. La carga es incremental e idempotente: la segunda carga integró 2.450 pedidos nuevos y 400 cambios de estado, y repetirla no modificó ningún registro. Ningún dato erróneo llega a los informes y ninguno se pierde: los 555 rechazos de ambos lotes quedan en cuarentena con su motivo y coinciden con lo esperado. El job detiene la cadena ante cualquier error y deja constancia en su historial.

Desde el punto de vista técnico, separar la lógica en un paquete Python probado de forma independiente, escribir la integración en SQL legible y mantener la configuración versionada hacen que la solución sea fácil de revisar, de desplegar y de mantener.

**Líneas de evolución**

- Programar el job a diario y añadir notificaciones ante fallos.
- Migrar las reglas a *expectations* de Lakeflow Declarative Pipelines.
- Construir un cuadro de mando sobre gold para la dirección.

---

## Anexo. Relación de capturas

Capturas tomadas en el workspace de Databricks el 24 de noviembre de 2026 y guardadas en `docs/capturas/`. En todas se oculta el correo del usuario.

| Id | Fichero | Contenido | Apartado |
|---|---|---|---|
| C01 | `c01_volumen_landing.png` | Volumen `bronze.landing` con las carpetas `lote_1` y `lote_2` | 3.2 |
| C02 | `c02_catalogo_tablas.png` | Esquemas bronze, silver y gold con sus 8 tablas | 5 |
| C03 | `c03_workspace_repo.png` | Carpetas `jobs`, `notebooks`, `sql` y `src` y `databricks.yml` en el workspace | 5 |
| C04 | `c04_job_grafo.png` | Grafo de las 4 tareas de `runcycle_pipeline` | 8.3 |
| C05 | `c05_job_yaml.png` | Reintentos, tiempos máximos, cola y parámetros del job | 8.3 |
| C06 | `c06_generar_datos_ok.png` | Ejecución *Succeeded* de `runcycle_generar_datos` | 9 |
| C07 | `c07_carga1_ok.png` | Carga 1: las 4 tareas en verde | 9 |
| C08 | `c08_carga2_merge.png` | Carga 2: 2.450 insertadas y 400 actualizadas | 9 |
| C09 | `c09_consultas_cuarentena.png` | Rechazos por motivo y lote | 8.1 |
| C10 | `c10_describe_history.png` | `DESCRIBE HISTORY silver.pedidos` con 5 versiones | 9 |
| C11 | `c11_fallo_grafo.png` | `ingesta_bronze` *Failed* (3 intentos) y el resto *Upstream failed* | 9 |
| C12 | `c12_fallo_error.png` | Mensaje `No existe el lote lote_3` | 9 |
| C13 | `c13_grupos.png` | Grupos `runcycle_admins` y `runcycle_analistas` | 8.2 |
| C14 | `c14_show_grants.png` | `SHOW GRANTS` sobre gold | 8.2 |
| C15 | `c15_pytest.png` | No incluida: las pruebas usan Spark en local, que en Windows necesita `winutils.exe` y `HADOOP_HOME` | — |
| C16 | `c16_carga2_repetida.png` | Carga 2 repetida: 0 insertadas y 0 actualizadas | 9 |
| C17 | `c17_linaje.png` | Linaje de `silver.pedidos` en Unity Catalog | 8.2 |
| C18 | `c18_historial_job.png` | Historial de ejecuciones de `runcycle_pipeline` | 8.3 |
| C19 | `c19_optimizacion_resultado.png` | Comparación de rendimiento: mismo resultado, filas al join y tiempos | 8.5 |
| C20 | `c20_optimizacion_plan.png` | Plan físico de la versión original de `ingresos_cliente` | 8.5 |
