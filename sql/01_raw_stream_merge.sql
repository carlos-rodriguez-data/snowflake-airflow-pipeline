-- =====================================================================
-- Día 10 · Mini proyecto (parte 1): de la capa raw a una tabla limpia
-- RAW_DOLAR (una "foto" de la API por carga, JSON en VARIANT)
--   -> STREAM (solo las cargas nuevas)
--   -> MERGE  (una fila por casa + fechaActualizacion, sin duplicados)
--   -> DOLAR_COTIZACIONES
--
-- Resultado: 4+ cargas (28+ filas crudas) quedaron en 11 precios reales.
-- Prueba de idempotencia: una carga nueva sin cambios de precio
-- -> stream = 1, MERGE inserta 0 (solo actualiza ultima_carga), tabla sigue en 11.
-- =====================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE mi_wh;
USE SCHEMA practica.demo;

CREATE TABLE IF NOT EXISTS dolar_cotizaciones (
    casa          STRING,
    nombre        STRING,
    compra        NUMBER(12,2),
    venta         NUMBER(12,2),
    actualizado   TIMESTAMP_TZ,
    primera_carga TIMESTAMP_LTZ,   -- primera vez que se vio este precio
    ultima_carga  TIMESTAMP_LTZ    -- última vez que se vio
);

-- APPEND_ONLY: la capa raw solo recibe INSERT.
-- SHOW_INITIAL_ROWS: la primera lectura incluye las cargas que ya existían.
CREATE OR REPLACE STREAM raw_dolar_stream ON TABLE raw_dolar
    APPEND_ONLY = TRUE
    SHOW_INITIAL_ROWS = TRUE;

SELECT COUNT(*) FROM raw_dolar_stream;

-- MERGE: FLATTEN abre el array (una fila por dólar), QUALIFY deja una fila
-- por casa + actualización dentro del lote, y el MERGE inserta solo lo nuevo.
MERGE INTO dolar_cotizaciones t
USING (
    WITH filas AS (
        SELECT f.value:casa::STRING                     AS casa,
               f.value:nombre::STRING                   AS nombre,
               f.value:compra::NUMBER(12,2)             AS compra,
               f.value:venta::NUMBER(12,2)              AS venta,
               f.value:fechaActualizacion::TIMESTAMP_TZ AS actualizado,
               s.cargado_en
        FROM raw_dolar_stream s,
             LATERAL FLATTEN(input => s.payload) f
    )
    SELECT casa, nombre, compra, venta, actualizado,
           MIN(cargado_en) OVER (PARTITION BY casa, actualizado) AS primera_carga,
           MAX(cargado_en) OVER (PARTITION BY casa, actualizado) AS ultima_carga
    FROM filas
    QUALIFY ROW_NUMBER() OVER (PARTITION BY casa, actualizado ORDER BY cargado_en DESC) = 1
) n
ON t.casa = n.casa AND t.actualizado = n.actualizado
WHEN MATCHED THEN UPDATE SET
    t.ultima_carga = GREATEST(t.ultima_carga, n.ultima_carga)
WHEN NOT MATCHED THEN INSERT
    (casa, nombre, compra, venta, actualizado, primera_carga, ultima_carga)
    VALUES (n.casa, n.nombre, n.compra, n.venta, n.actualizado, n.primera_carga, n.ultima_carga);

SELECT COUNT(*) FROM raw_dolar_stream;   -- 0: el MERGE (DML) consumió el stream

-- Cuántos precios distintos tuvo cada casa
SELECT casa, COUNT(*) AS precios,
       MIN(actualizado) AS desde, MAX(actualizado) AS hasta,
       MIN(primera_carga) AS primera_vez, MAX(ultima_carga) AS ultima_vez
FROM dolar_cotizaciones
GROUP BY casa
ORDER BY precios DESC, casa;
