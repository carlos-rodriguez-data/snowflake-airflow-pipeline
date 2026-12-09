-- =====================================================================
-- Día 5 · Performance y costos
-- Se practicó: comparar tamaños de warehouse con la misma consulta,
-- leer el query profile y calcular el costo en créditos.
--
-- Conclusiones:
--  * TPCH_SF10 (60M filas, agregación simple): XS ~1,0 s vs S ~1,3 s.
--    Consulta liviana: agrandar el warehouse no ayuda y cuesta el doble.
--  * TPCH_SF100 (600M filas, COUNT DISTINCT): XS 43-46 s vs S 9-11 s.
--    El query profile en XS mostró 7,99 GB "spilled to local storage" en el
--    nodo Aggregate (62,6 % del tiempo). Con S hubo memoria suficiente.
--    Costo: XS 1 cr/h x 45 s = 45 cr-s; S 2 cr/h x 10 s = 20 cr-s.
--    => S fue 4x más rápido Y más barato.
--  * Regla: mirar el query profile (spilling, pruning, nodo más caro)
--    antes de decidir el tamaño del warehouse.
-- =====================================================================

USE WAREHOUSE mi_wh;

-- Apagar la caché de resultados para que cada corrida se ejecute de verdad
ALTER SESSION SET USE_CACHED_RESULT = FALSE;

-- ---------------------------------------------------------------------
-- Prueba 1: consulta liviana (TPCH_SF10, ~60M filas)
-- ---------------------------------------------------------------------
SELECT COUNT(*) FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF10.LINEITEM;

ALTER WAREHOUSE mi_wh SET WAREHOUSE_SIZE = 'XSMALL';   -- 1 crédito/hora

SELECT l_returnflag, l_linestatus,
       SUM(l_quantity)      AS cantidad,
       SUM(l_extendedprice) AS monto,
       AVG(l_discount)      AS desc_prom,
       COUNT(*)             AS filas
FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF10.LINEITEM
GROUP BY 1, 2
ORDER BY 1, 2;
-- XS: ~1,0 s

ALTER WAREHOUSE mi_wh SET WAREHOUSE_SIZE = 'SMALL';    -- 2 créditos/hora
-- (misma consulta) S: ~1,3 s -> sin mejora

-- ---------------------------------------------------------------------
-- Prueba 2: consulta pesada (TPCH_SF100, ~600M filas)
-- ---------------------------------------------------------------------
ALTER WAREHOUSE mi_wh SET WAREHOUSE_SIZE = 'XSMALL';

SELECT l_suppkey,
       COUNT(DISTINCT l_orderkey) AS pedidos,
       SUM(l_extendedprice)       AS monto
FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF100.LINEITEM
GROUP BY l_suppkey
ORDER BY monto DESC
LIMIT 10;
-- XS: 43 s y 46 s. Query profile: 1022/1022 particiones leídas (sin
-- pruning, no hay WHERE), 5,33 GB leídos, 7,99 GB de spilling a disco local.

ALTER WAREHOUSE mi_wh SET WAREHOUSE_SIZE = 'SMALL';
-- (misma consulta, dos veces) S: 11 s y 8,7 s

-- Estadísticas del query profile por SQL (correr justo después de la consulta)
-- SELECT operator_type, operator_statistics, execution_time_breakdown
-- FROM TABLE(GET_QUERY_OPERATOR_STATS(LAST_QUERY_ID()));

-- ---------------------------------------------------------------------
-- Siempre volver a XS al terminar
-- ---------------------------------------------------------------------
ALTER WAREHOUSE mi_wh SET WAREHOUSE_SIZE = 'XSMALL';
SHOW WAREHOUSES;   -- size = X-Small

-- ---------------------------------------------------------------------
-- Resource monitor: tope de créditos con alertas (solo ACCOUNTADMIN)
-- ---------------------------------------------------------------------
USE ROLE ACCOUNTADMIN;

CREATE OR REPLACE RESOURCE MONITOR rm_practica
  WITH CREDIT_QUOTA = 10
       FREQUENCY = MONTHLY
       START_TIMESTAMP = IMMEDIATELY
  TRIGGERS
    ON 50  PERCENT DO NOTIFY
    ON 80  PERCENT DO NOTIFY
    ON 100 PERCENT DO SUSPEND             -- deja terminar lo que corre
    ON 110 PERCENT DO SUSPEND_IMMEDIATE;  -- corta todo

ALTER WAREHOUSE mi_wh SET RESOURCE_MONITOR = rm_practica;

SHOW RESOURCE MONITORS;          -- used_credits arranca en 0: cuenta desde que se crea
SHOW WAREHOUSES LIKE 'MI_WH';    -- columna resource_monitor = RM_PRACTICA
