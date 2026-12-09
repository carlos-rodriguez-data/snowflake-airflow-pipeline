-- =====================================================================
-- Día 3 · MERGE y cargas incrementales
-- Se practicó: tabla de novedades y MERGE (upsert): actualiza si el id
-- existe e inserta si es nuevo.
-- =====================================================================

USE WAREHOUSE mi_wh;
USE SCHEMA practica.demo;

-- 1. Tabla de novedades, con la misma estructura que clientes
CREATE OR REPLACE TABLE clientes_novedades (
  id INT, nombre STRING, producto STRING, saldo NUMBER(12,2)
);

-- 2. Dos filas: el id 1 ya existe (saldo cambiado) y el id 7 es nuevo
INSERT INTO clientes_novedades VALUES
  (1, 'Ana',   'Tarjeta',  175000.00),
  (7, 'Carla', 'Prestamo', 125000.00);

SELECT * FROM clientes_novedades;

-- 3. MERGE: actualiza si el id existe, inserta si es nuevo
MERGE INTO clientes AS destino
USING clientes_novedades AS origen
  ON destino.id = origen.id
WHEN MATCHED THEN UPDATE SET
  destino.nombre   = origen.nombre,
  destino.producto = origen.producto,
  destino.saldo    = origen.saldo
WHEN NOT MATCHED THEN INSERT (id, nombre, producto, saldo)
  VALUES (origen.id, origen.nombre, origen.producto, origen.saldo);
-- Resultado: 1 row inserted (id 7), 1 row updated (id 1)

-- 4. Verificar
SELECT * FROM clientes ORDER BY id;
SELECT COUNT(*) FROM clientes;
