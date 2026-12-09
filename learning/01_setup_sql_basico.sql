-- =====================================================================
-- Día 1 · Cuenta, warehouse, base de datos y SQL básico
-- Se practicó: crear un warehouse XS con auto-suspend/auto-resume,
-- base y schema, una tabla, INSERT y agregaciones con GROUP BY.
-- =====================================================================

-- Warehouse chico que se apaga solo a los 60 s sin uso y se prende solo
CREATE WAREHOUSE IF NOT EXISTS mi_wh
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND   = 60
  AUTO_RESUME    = TRUE;

USE WAREHOUSE mi_wh;

CREATE DATABASE IF NOT EXISTS practica;
CREATE SCHEMA   IF NOT EXISTS practica.demo;
USE SCHEMA practica.demo;

-- Tabla de clientes
CREATE OR REPLACE TABLE clientes (
  id       INT,
  nombre   STRING,
  producto STRING,
  saldo    NUMBER(12,2)
);

INSERT INTO clientes VALUES
  (1, 'Ana',   'Tarjeta',  150000.50),
  (2, 'Luis',  'Prestamo', 320000.00),
  (3, 'Marta', 'Tarjeta',   98000.75);

SELECT * FROM clientes;

-- Cantidad y saldo total por producto
SELECT producto, COUNT(*) AS cantidad, SUM(saldo) AS total
FROM clientes
GROUP BY producto;

-- Metadatos
SHOW TABLES;
DESC TABLE clientes;
