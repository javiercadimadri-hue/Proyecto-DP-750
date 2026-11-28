-- =============================================================================
-- RunCycle Store · DP-750
-- 02_consultas.sql
--
-- Consultas para comprobar el resultado del pipeline y comparar la Carga 1
-- (lote_1) con la Carga 2 (lote_2). Ejecutar en el SQL Editor después de
-- lanzar el job con lote_1 y después con lote_2.
--
-- Si usas otro catálogo, sustituye runcycle_dp750 por el tuyo.
-- =============================================================================


-- 1. Filas por lote en cada capa ----------------------------------------------
SELECT 'bronze.pedidos_raw' AS tabla, batch_id, COUNT(*) AS filas
FROM runcycle_dp750.bronze.pedidos_raw GROUP BY batch_id
UNION ALL
SELECT 'silver.pedidos_quarantine', batch_id, COUNT(*)
FROM runcycle_dp750.silver.pedidos_quarantine GROUP BY batch_id
UNION ALL
SELECT 'silver.pedidos (último lote que lo modificó)', batch_id, COUNT(*)
FROM runcycle_dp750.silver.pedidos GROUP BY batch_id
ORDER BY tabla, batch_id;


-- 2. Rechazos por motivo y lote (regla de calidad incumplida) -----------------
SELECT batch_id, motivo_rechazo, COUNT(*) AS filas
FROM runcycle_dp750.silver.pedidos_quarantine
GROUP BY batch_id, motivo_rechazo
ORDER BY batch_id, filas DESC;


-- 3. Unicidad: no debe devolver filas -----------------------------------------
SELECT pedido_id, COUNT(*) AS veces
FROM runcycle_dp750.silver.pedidos
GROUP BY pedido_id
HAVING COUNT(*) > 1;


-- 4. Historial Delta: una versión por cada MERGE ------------------------------
-- En operationMetrics se ven numTargetRowsInserted y numTargetRowsUpdated:
-- la Carga 1 solo inserta; la Carga 2 inserta los nuevos y actualiza los
-- cambios de estado; relanzar un lote no inserta ni actualiza nada.
DESCRIBE HISTORY runcycle_dp750.silver.pedidos;


-- 5. Carga 1 frente a Carga 2 con time travel ---------------------------------
-- Versión 1 = estado tras la Carga 1 (la versión 0 es la creación de la tabla).
-- Ajusta el número de versión según lo que muestre DESCRIBE HISTORY.
SELECT 'tras carga 1' AS momento, estado, COUNT(*) AS pedidos
FROM runcycle_dp750.silver.pedidos VERSION AS OF 1
GROUP BY estado
UNION ALL
SELECT 'actual', estado, COUNT(*)
FROM runcycle_dp750.silver.pedidos
GROUP BY estado
ORDER BY estado, momento;


-- 6. Pedidos cuyo estado cambió en la Carga 2 ---------------------------------
SELECT antes.pedido_id, antes.estado AS estado_carga_1, ahora.estado AS estado_actual, ahora.updated_at
FROM runcycle_dp750.silver.pedidos VERSION AS OF 1 AS antes
JOIN runcycle_dp750.silver.pedidos AS ahora USING (pedido_id)
WHERE antes.estado <> ahora.estado
ORDER BY antes.pedido_id
LIMIT 20;


-- 7. Gold -------------------------------------------------------------------
SELECT * FROM runcycle_dp750.gold.ventas_diarias_categoria ORDER BY fecha DESC, categoria LIMIT 20;
SELECT * FROM runcycle_dp750.gold.devoluciones_producto;
SELECT * FROM runcycle_dp750.gold.ingresos_cliente LIMIT 20;
