-- =====================================================================
-- Día 8 · Python + API a Snowflake
-- Se practicó: conexión desde Python con key-pair (sin contraseña),
-- lectura de una API (dolarapi.com) y carga del JSON crudo en VARIANT.
-- Scripts de Python en la carpeta python/:
--   generar_claves.py  -> par de claves RSA
--   conexion.py        -> conexión reutilizable leyendo el .env
--   test_conexion.py   -> prueba de conexión
--   cargar_api.py      -> API -> tabla RAW_DOLAR (VARIANT)
--
-- Notas:
--  * Windows Smart App Control bloqueó el módulo nativo del conector 5.x:
--    se usa Python 3.14 + snowflake-connector-python 4.8.
--  * Capa raw: se guarda la respuesta tal cual; la limpieza va en SQL.
--    Cada corrida es una "foto": los valores que no cambiaron se repiten
--    (se deduplica más adelante con MERGE).
-- =====================================================================

-- Registrar la clave pública generada con generar_claves.py
USE ROLE ACCOUNTADMIN;
-- ALTER USER CHARLY0001 SET RSA_PUBLIC_KEY = '<clave pública>';
DESC USER CHARLY0001;   -- RSA_PUBLIC_KEY_FP = SHA256:...

-- Account identifier para el .env
SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME();

-- Hora de Buenos Aires (la cuenta trial viene en hora de California)
ALTER USER CHARLY0001 SET TIMEZONE = 'America/Argentina/Buenos_Aires';

USE WAREHOUSE mi_wh;
USE SCHEMA practica.demo;

-- Tabla que crea cargar_api.py
-- CREATE TABLE IF NOT EXISTS raw_dolar (
--     payload    VARIANT,
--     fuente     STRING,
--     cargado_en TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
-- );

-- Crudo: una fila por carga, el JSON completo adentro
SELECT * FROM raw_dolar;

-- Limpio: FLATTEN abre el array, una fila por cotización
SELECT
    r.cargado_en,
    f.value:casa::STRING                     AS casa,
    f.value:nombre::STRING                   AS nombre,
    f.value:compra::NUMBER(12,2)             AS compra,
    f.value:venta::NUMBER(12,2)              AS venta,
    f.value:fechaActualizacion::TIMESTAMP_TZ AS actualizado
FROM raw_dolar r,
     LATERAL FLATTEN(input => r.payload) f
ORDER BY r.cargado_en DESC, casa;
