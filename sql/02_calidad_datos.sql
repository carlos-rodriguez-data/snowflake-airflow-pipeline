-- =====================================================================
-- Día 12 · Calidad de datos
-- Cada control busca datos MALOS: si devuelve 0 filas, pasa.
-- (mismo patrón que los tests de dbt)
-- Estos controles también corren en Airflow, en la tarea controles_calidad,
-- y el DAG falla si alguno devuelve filas.
-- Resultado al 09/12/2026: los 5 controles en 0 filas.
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE mi_wh;
USE SCHEMA practica.demo;

-- 1) Nulos donde no puede haber
SELECT * FROM dolar_cotizaciones
WHERE casa IS NULL OR actualizado IS NULL OR compra IS NULL OR venta IS NULL;

-- 2) Precios imposibles (cero o negativos)
SELECT * FROM dolar_cotizaciones
WHERE compra <= 0 OR venta <= 0;

-- 3) Compra mayor que venta
SELECT * FROM dolar_cotizaciones
WHERE compra > venta;

-- 4) Casas inesperadas (la API agregó o renombró algo)
SELECT DISTINCT casa FROM dolar_cotizaciones
WHERE casa NOT IN ('oficial','blue','bolsa','contadoconliqui','mayorista','cripto','tarjeta');

-- 5) Saltos de más del 10 % respecto del precio anterior de la misma casa
--    LAG trae la fila anterior dentro de cada casa (PARTITION BY) ordenada por fecha;
--    ABS toma subas y bajas; QUALIFY filtra después de calcular la ventana.
SELECT casa, actualizado, venta,
       LAG(venta) OVER (PARTITION BY casa ORDER BY actualizado) AS venta_anterior,
       ROUND(100 * (venta / venta_anterior - 1), 2)            AS variacion_pct
FROM dolar_cotizaciones
QUALIFY ABS(variacion_pct) > 10;

-- LAG sin PARTITION BY compara casas distintas entre sí (mal):
-- SELECT casa, actualizado, venta, LAG(venta) OVER (ORDER BY actualizado) FROM dolar_cotizaciones;
