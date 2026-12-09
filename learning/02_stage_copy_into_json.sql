-- =====================================================================
-- Día 2 · Stage, COPY INTO y JSON con VARIANT
-- Se practicó: file format CSV, stage interno, carga con COPY INTO,
-- idempotencia de COPY INTO y datos semi-estructurados con VARIANT.
-- =====================================================================

USE WAREHOUSE mi_wh;
USE SCHEMA practica.demo;

-- ---------------------------------------------------------------------
-- 1. File format y stage interno
-- ---------------------------------------------------------------------
CREATE OR REPLACE FILE FORMAT csv_fmt TYPE = CSV SKIP_HEADER = 1;
CREATE OR REPLACE STAGE mi_stage FILE_FORMAT = csv_fmt;

-- (el CSV se subió al stage desde la interfaz de Snowsight)
LIST @mi_stage;

-- ---------------------------------------------------------------------
-- 2. Cargar el archivo a la tabla
-- ---------------------------------------------------------------------
COPY INTO clientes FROM @mi_stage;
SELECT * FROM clientes;

-- Segunda vez: 0 archivos procesados.
-- COPY INTO guarda metadatos de carga por tabla (nombre del archivo y
-- su checksum) durante 64 días. Reconoce el ARCHIVO, no las filas: si el
-- mismo archivo se vuelve a subir sin cambios, lo saltea.
-- Para forzar la recarga existe FORCE = TRUE (ojo: duplica filas).
COPY INTO clientes FROM @mi_stage;
SELECT COUNT(*) FROM clientes;

-- ---------------------------------------------------------------------
-- 3. JSON con VARIANT
-- ---------------------------------------------------------------------
CREATE OR REPLACE TABLE eventos (data VARIANT);

INSERT INTO eventos
  SELECT PARSE_JSON('{"cliente":"Ana","accion":"login","detalle":{"canal":"app","monto":1500}}');

-- Navegar el JSON con : y . y castear con ::
SELECT
  data:cliente::STRING        AS cliente,
  data:accion::STRING         AS accion,
  data:detalle.canal::STRING  AS canal,
  data:detalle.monto::NUMBER  AS monto
FROM eventos;

SELECT * FROM eventos;
