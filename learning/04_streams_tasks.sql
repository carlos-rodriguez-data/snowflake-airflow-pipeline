-- =====================================================================
-- Día 4 · STREAMS y TASKS
-- Sigue con lo del día 3: clientes_novedades -> MERGE -> clientes.
-- Ahora el MERGE toma solo lo que cambió (stream) y corre solo (task).
-- El stream decide QUÉ procesar; la task decide CUÁNDO.
-- =====================================================================

-- ---------------------------------------------------------------------
-- 0. Contexto
-- ---------------------------------------------------------------------
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE mi_wh;
USE SCHEMA practica.demo;

SELECT * FROM clientes ORDER BY id;
SELECT * FROM clientes_novedades ORDER BY id;   -- ids 1 y 7 del día 3

-- ---------------------------------------------------------------------
-- 1. Crear el STREAM sobre la tabla de novedades
--    Registra cambios desde ESTE momento: las filas que ya estaban
--    (ids 1 y 7) NO aparecen.
-- ---------------------------------------------------------------------
CREATE OR REPLACE STREAM clientes_novedades_stream ON TABLE clientes_novedades;

SELECT * FROM clientes_novedades_stream;   -- 0 filas
SHOW STREAMS;

-- ---------------------------------------------------------------------
-- 2. Cambios en novedades: un INSERT, un UPDATE y un DELETE
-- ---------------------------------------------------------------------
INSERT INTO clientes_novedades VALUES (10, 'Diego', 'Tarjeta', 45000.00);
UPDATE clientes_novedades SET saldo = 140000.00 WHERE id = 7;
DELETE FROM clientes_novedades WHERE id = 1;

-- ---------------------------------------------------------------------
-- 3. Mirar el stream
--    METADATA$ACTION   -> 'INSERT' o 'DELETE'
--    METADATA$ISUPDATE -> TRUE si la fila es parte de un UPDATE
--    Resultado: 4 filas
--      id 10  INSERT  FALSE   (alta nueva)
--      id 7   DELETE  TRUE    (valor viejo: 125000)  } un UPDATE se ve
--      id 7   INSERT  TRUE    (valor nuevo: 140000)  } como DELETE + INSERT
--      id 1   DELETE  FALSE   (borrado)
-- ---------------------------------------------------------------------
SELECT id, nombre, saldo, METADATA$ACTION, METADATA$ISUPDATE
  FROM clientes_novedades_stream
 ORDER BY id, METADATA$ACTION;

-- Un SELECT NO consume el stream
SELECT COUNT(*) FROM clientes_novedades_stream;   -- 4

-- ---------------------------------------------------------------------
-- 4. Consumir el stream con el MERGE
--    Decisión de diseño: clientes_novedades es una tabla de entrada.
--    Borrar ahí es limpieza, NO una baja del cliente, así que se toman
--    solo las filas INSERT (altas y valor nuevo de los UPDATE).
--    Al usar el stream en un DML, el offset avanza y el stream se vacía.
-- ---------------------------------------------------------------------
MERGE INTO clientes AS destino
USING (
    SELECT id, nombre, producto, saldo
      FROM clientes_novedades_stream
     WHERE METADATA$ACTION = 'INSERT'
) AS origen
  ON destino.id = origen.id
WHEN MATCHED THEN UPDATE SET
    destino.nombre   = origen.nombre,
    destino.producto = origen.producto,
    destino.saldo    = origen.saldo
WHEN NOT MATCHED THEN INSERT (id, nombre, producto, saldo)
    VALUES (origen.id, origen.nombre, origen.producto, origen.saldo);
-- Resultado: 1 row inserted (id 10), 1 row updated (id 7)

SELECT COUNT(*) FROM clientes_novedades_stream;   -- 0 (consumido)
SELECT * FROM clientes ORDER BY id;               -- id 1 sigue igual (175000)

-- ---------------------------------------------------------------------
-- 5. Automatizar con una TASK
--    WHEN SYSTEM$STREAM_HAS_DATA: si el stream está vacío, la corrida
--    se saltea (SKIPPED) y NO prende el warehouse.
--    Las tasks se crean suspendidas: hay que hacer RESUME.
-- ---------------------------------------------------------------------
CREATE OR REPLACE TASK clientes_merge_task
    WAREHOUSE = mi_wh
    SCHEDULE  = '1 MINUTE'
    WHEN SYSTEM$STREAM_HAS_DATA('CLIENTES_NOVEDADES_STREAM')
AS
MERGE INTO clientes AS destino
USING (
    SELECT id, nombre, producto, saldo
      FROM clientes_novedades_stream
     WHERE METADATA$ACTION = 'INSERT'
) AS origen
  ON destino.id = origen.id
WHEN MATCHED THEN UPDATE SET
    destino.nombre   = origen.nombre,
    destino.producto = origen.producto,
    destino.saldo    = origen.saldo
WHEN NOT MATCHED THEN INSERT (id, nombre, producto, saldo)
    VALUES (origen.id, origen.nombre, origen.producto, origen.saldo);

ALTER TASK clientes_merge_task RESUME;
SHOW TASKS;   -- state = started

-- ---------------------------------------------------------------------
-- 6. Probar la task: cargar una novedad y esperar ~1 minuto
-- ---------------------------------------------------------------------
INSERT INTO clientes_novedades VALUES (11, 'Elena', 'Prestamo', 210000.00);

SELECT * FROM clientes ORDER BY id;   -- aparece Elena (id 11)

-- Historial: SUCCEEDED cuando hubo datos, SKIPPED cuando el stream estaba vacío
SELECT name, state, scheduled_time, completed_time, error_message
  FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'CLIENTES_MERGE_TASK'))
 ORDER BY scheduled_time DESC
 LIMIT 10;

-- ---------------------------------------------------------------------
-- 7. Suspender la task al terminar, para no gastar créditos
-- ---------------------------------------------------------------------
ALTER TASK clientes_merge_task SUSPEND;
SHOW TASKS;   -- state = suspended
