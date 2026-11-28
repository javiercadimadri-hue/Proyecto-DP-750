# Configuración de los jobs

El proyecto tiene dos jobs:

| Job | Qué hace | Parámetros |
|---|---|---|
| `runcycle_generar_datos` | Ejecuta `notebooks/00_generar_datos.py` y escribe `lote_1` y `lote_2` en `/Volumes/runcycle_dp750/bronze/landing/` | `catalogo`, `semilla` (750) |
| `runcycle_pipeline` | Lakeflow Job de 4 tareas: `ingesta_bronze` → `calidad_y_merge_silver` → `agregados_gold` → `verificacion` (notebooks 01 a 04) | `catalogo`, `batch_id`, `load_date` |

Configuración de `runcycle_pipeline`:

* Cómputo serverless (sin bloque de clúster).
* `max_concurrent_runs: 1`, para que dos cargas no se pisen en el MERGE.
* Reintentos: 2 en las tres primeras tareas, con 1 minuto entre intentos; 0 en `verificacion`.
* Timeout: 30 minutos por tarea (15 en `verificacion`).

## Ficheros

* `runcycle_jobs.yml`: definición para Databricks Asset Bundles (la incluye `databricks.yml`).
* `workspace_ui/*.job.yml`: la misma definición en el formato del editor **Edit as YAML** del workspace. Hay dos diferencias que ese editor exige: rutas absolutas a los notebooks y el catálogo escrito en lugar de `${var.catalogo}`.

## Opción 1. Con el bundle

```bash
databricks bundle deploy -t dev
databricks bundle run -t dev runcycle_generar_datos
databricks bundle run -t dev runcycle_pipeline --params batch_id=lote_1,load_date=2026-11-20
databricks bundle run -t dev runcycle_pipeline --params batch_id=lote_2,load_date=2026-11-24
```

## Opción 2. Desde la interfaz (sin CLI)

Así se desplegó en Databricks Free Edition:

1. Importa al workspace `notebooks/`, `src/runcycle/`, `sql/`, `jobs/` y `databricks.yml` en `/Workspace/Users/<tu_usuario>/RunCycle-DP750/`, con la misma estructura de carpetas. Los `.py` con la cabecera `# Databricks notebook source` se importan como notebooks y los módulos de `src/` como ficheros.
2. **Jobs & Pipelines → Create → Job → ⋮ → Edit as YAML**. Pega `workspace_ui/runcycle_generar_datos.job.yml`, sustituye `<tu_usuario>` y guarda.
3. Repite con `workspace_ui/runcycle_pipeline.job.yml` en otro job.
4. Lanza `runcycle_generar_datos` con **Run now**.
5. Lanza `runcycle_pipeline` con **Run now** (carga 1, valores por defecto) y después con **Run now with different settings**, cambiando `batch_id=lote_2` y `load_date=2026-11-24` (carga 2).

Cada ejecución se anota en `docs/ejecuciones/registro.md`.
