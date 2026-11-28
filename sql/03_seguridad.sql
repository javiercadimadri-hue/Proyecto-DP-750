-- =============================================================================
-- RunCycle Store · DP-750
-- 03_seguridad.sql
--
-- Bloque B (gobierno y seguridad). Dos medidas:
--   1. Permisos de Unity Catalog por grupo (GRANT):
--        runcycle_admins     gestión de objetos y privilegios del catálogo
--        runcycle_analistas  solo lectura de gold (no ven bronze ni silver)
--   2. Metadatos descriptivos y propietarios: comentario en cada tabla y
--      consulta de propietario y comentario en information_schema.
--
-- Requisito previo (manual, una vez): crear los grupos runcycle_admins y
-- runcycle_analistas en Settings → Identity and access → Groups → Add group.
-- Se ejecuta en el SQL Editor después de la Carga 1 (las tablas deben existir).
-- Cada ejecución se anota en docs/ejecuciones/registro.md.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Permisos por grupo
-- -----------------------------------------------------------------------------

-- Administradores: control completo del catálogo del proyecto.
GRANT ALL PRIVILEGES ON CATALOG runcycle_dp750 TO `runcycle_admins`;

-- Analistas: pueden ver el catálogo y leer solo las tablas de gold.
GRANT USE CATALOG ON CATALOG runcycle_dp750 TO `runcycle_analistas`;
GRANT USE SCHEMA  ON SCHEMA  runcycle_dp750.gold TO `runcycle_analistas`;
GRANT SELECT      ON SCHEMA  runcycle_dp750.gold TO `runcycle_analistas`;

-- -----------------------------------------------------------------------------
-- 2. Metadatos descriptivos de las tablas
-- -----------------------------------------------------------------------------

COMMENT ON TABLE runcycle_dp750.bronze.clientes_raw IS
  'Clientes tal cual llegan en clientes.csv, como texto, con batch_id, load_date, source_file e ingested_at.';
COMMENT ON TABLE runcycle_dp750.bronze.pedidos_raw IS
  'Pedidos tal cual llegan en pedidos.csv, como texto, con batch_id, load_date, source_file e ingested_at.';
COMMENT ON TABLE runcycle_dp750.silver.clientes IS
  'Clientes limpios, una fila por cliente_id (MERGE INTO por cliente_id).';
COMMENT ON TABLE runcycle_dp750.silver.pedidos IS
  'Pedidos válidos y tipados, una fila por pedido_id (MERGE INTO por pedido_id; actualiza cambios de estado).';
COMMENT ON TABLE runcycle_dp750.silver.pedidos_quarantine IS
  'Pedidos rechazados por las reglas R1-R5, con motivo_rechazo y batch_id.';
COMMENT ON TABLE runcycle_dp750.gold.ventas_diarias_categoria IS
  'Pedidos, unidades e ingresos por día y categoría.';
COMMENT ON TABLE runcycle_dp750.gold.devoluciones_producto IS
  'Pedidos y devoluciones por producto, con tasa de devolución.';
COMMENT ON TABLE runcycle_dp750.gold.ingresos_cliente IS
  'Pedidos e ingresos por cliente, con nombre y ciudad.';

-- -----------------------------------------------------------------------------
-- 3. Comprobación de lo aplicado
-- -----------------------------------------------------------------------------

-- Permisos: los analistas aparecen en el catálogo y en gold, pero no en silver.
SHOW GRANTS ON CATALOG runcycle_dp750;
SHOW GRANTS ON SCHEMA runcycle_dp750.gold;
SHOW GRANTS ON SCHEMA runcycle_dp750.silver;

-- Propietario y comentario de cada tabla del proyecto.
SELECT table_schema, table_name, table_owner, comment
FROM runcycle_dp750.information_schema.tables
WHERE table_schema IN ('bronze', 'silver', 'gold')
ORDER BY table_schema, table_name;
