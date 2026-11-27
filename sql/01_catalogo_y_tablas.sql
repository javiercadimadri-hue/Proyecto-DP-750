-- =============================================================================
-- RunCycle Store · DP-750
-- 01_catalogo_y_tablas.sql
--
-- Crea la organización de Unity Catalog del proyecto:
--   catálogo  runcycle_dp750
--   esquemas  bronze, silver, gold
--   volumen   bronze.landing  (zona de aterrizaje de los CSV crudos)
--
-- Cómo ejecutarlo: SQL Editor de Databricks (con un SQL Warehouse serverless)
-- o un notebook con cómputo serverless. Es idempotente: se puede lanzar
-- varias veces sin error gracias a IF NOT EXISTS.
--
-- Seguridad: no hay credenciales ni rutas de almacenamiento externas.
-- Todo es administrado (managed) por Unity Catalog.
-- =============================================================================


-- -----------------------------------------------------------------------------
-- 1. Catálogo
-- -----------------------------------------------------------------------------
-- Un catálogo propio aísla el proyecto del resto del workspace y permite
-- dar permisos sobre todo el proyecto con una sola sentencia.
--
-- Si tu workspace no permite crear catálogos, usa el catálogo `workspace`
-- que trae Databricks Free Edition: sustituye runcycle_dp750 por workspace
-- en este fichero y en el parámetro `catalogo` de los notebooks.
-- Se usan nombres completos (catalogo.esquema.objeto) para no depender
-- del catálogo activo de la sesión.
CREATE CATALOG IF NOT EXISTS runcycle_dp750
  COMMENT 'RunCycle Store: pipeline de pedidos de la tienda online de running y ciclismo (proyecto DP-750).';


-- -----------------------------------------------------------------------------
-- 2. Esquemas de la arquitectura medallion
-- -----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS runcycle_dp750.bronze
  COMMENT 'Capa bronze: datos tal cual llegan de los CSV, como texto, con metadatos de carga (batch_id, load_date, source_file, ingested_at).';

CREATE SCHEMA IF NOT EXISTS runcycle_dp750.silver
  COMMENT 'Capa silver: clientes y pedidos limpios, tipados y deduplicados (MERGE INTO por clave de negocio) y la tabla de cuarentena.';

CREATE SCHEMA IF NOT EXISTS runcycle_dp750.gold
  COMMENT 'Capa gold: tablas de negocio para informes (ventas diarias, devoluciones por producto, ingresos por cliente).';


-- -----------------------------------------------------------------------------
-- 3. Volumen de aterrizaje (managed)
-- -----------------------------------------------------------------------------
-- Guarda los ficheros crudos con una carpeta por lote:
--   /Volumes/runcycle_dp750/bronze/landing/lote_1/clientes.csv
--   /Volumes/runcycle_dp750/bronze/landing/lote_1/pedidos.csv
--   /Volumes/runcycle_dp750/bronze/landing/lote_2/...
-- Es un volumen administrado: Unity Catalog decide dónde se almacena y
-- controla el acceso, así que no hace falta ninguna clave de almacenamiento.
CREATE VOLUME IF NOT EXISTS runcycle_dp750.bronze.landing
  COMMENT 'Ficheros CSV crudos de RunCycle Store, una carpeta por lote (lote_1, lote_2).';


-- -----------------------------------------------------------------------------
-- 4. Comprobaciones (para las capturas del informe)
-- -----------------------------------------------------------------------------
SHOW CATALOGS LIKE 'runcycle*';

SHOW SCHEMAS IN runcycle_dp750;

SHOW VOLUMES IN runcycle_dp750.bronze;

DESCRIBE VOLUME runcycle_dp750.bronze.landing;

-- Tras ejecutar el generador de datos (notebooks/00_generar_datos.py),
-- esta consulta lista los ficheros de cada lote:
-- LIST '/Volumes/runcycle_dp750/bronze/landing/lote_1/';
-- LIST '/Volumes/runcycle_dp750/bronze/landing/lote_2/';
