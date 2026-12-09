-- =====================================================================
-- Día 6 · Time Travel, clones y roles (RBAC)
-- Se practicó: consultar la tabla en el pasado (AT / BEFORE), recuperar
-- una fila borrada, DROP/UNDROP y zero-copy clone.
-- Después: roles de sistema, rol propio de solo lectura, GRANT, USE ROLE,
-- roles secundarios y future grants.
-- =====================================================================

USE WAREHOUSE mi_wh;
USE SCHEMA practica.demo;

-- Cómo estaba la tabla hace 5 minutos
SELECT * FROM clientes AT(OFFSET => -60*5);

-- "Error" a propósito y vista de la tabla justo antes del DELETE
DELETE FROM clientes WHERE id = 7;
SELECT * FROM clientes BEFORE(STATEMENT => LAST_QUERY_ID());

-- Recuperar una tabla borrada
DROP TABLE clientes_novedades;
UNDROP TABLE clientes_novedades;

-- Zero-copy clone: copia instantánea que no duplica almacenamiento
CREATE TABLE clientes_bkp CLONE clientes;
SELECT * FROM clientes_bkp;

-- Recuperar solo la fila borrada desde Time Travel
-- (el OFFSET es relativo al momento en que se corre: ajustarlo para
--  apuntar a antes del DELETE; más preciso: BEFORE(STATEMENT => '<query_id>'))
SELECT * FROM clientes AT(OFFSET => -60*20) WHERE id = 7;

-- NOT EXISTS hace que se pueda correr varias veces sin duplicar
INSERT INTO clientes
SELECT * FROM clientes AT(OFFSET => -60*40)
WHERE id = 7
  AND NOT EXISTS (SELECT 1 FROM clientes WHERE id = 7);

SELECT * FROM clientes ORDER BY id;

-- Control de duplicados: no debe devolver filas
SELECT id, COUNT(*) FROM clientes
GROUP BY id
HAVING COUNT(*) > 1;

-- =====================================================================
-- Parte 2 · Roles y permisos (RBAC)
-- Los permisos se dan a ROLES y los roles a USUARIOS.
-- Jerarquía de sistema (el de arriba hereda lo de abajo):
--   ACCOUNTADMIN
--    ├── SECURITYADMIN → administra grants
--    │    └── USERADMIN → crea usuarios y roles
--    └── SYSADMIN      → crea warehouses, bases, tablas
--         └── roles propios (buena práctica: colgarlos de SYSADMIN)
--   PUBLIC → lo tienen todos
-- =====================================================================

-- Qué rol y usuario tengo, y qué roles me asignaron
SELECT CURRENT_ROLE(), CURRENT_USER();
SHOW ROLES;
SHOW GRANTS;                   -- roles del usuario actual (SHOW no acepta CURRENT_USER())
SHOW GRANTS OF ROLE SYSADMIN;  -- aparece ACCOUNTADMIN: la jerarquía

-- Crear un rol de solo lectura y asignarlo
USE ROLE USERADMIN;
CREATE ROLE IF NOT EXISTS analista_practica
  COMMENT = 'Rol de solo lectura sobre PRACTICA.DEMO';
GRANT ROLE analista_practica TO ROLE SYSADMIN;
GRANT ROLE analista_practica TO USER CHARLY0001;

-- Para leer una tabla hacen falta 4 permisos encadenados
USE ROLE SECURITYADMIN;
GRANT USAGE ON WAREHOUSE mi_wh                     TO ROLE analista_practica;
GRANT USAGE ON DATABASE practica                   TO ROLE analista_practica;
GRANT USAGE ON SCHEMA practica.demo                TO ROLE analista_practica;
GRANT SELECT ON ALL TABLES IN SCHEMA practica.demo TO ROLE analista_practica;
SHOW GRANTS TO ROLE analista_practica;   -- 7 filas; granted_by = ACCOUNTADMIN (dueño)

-- Probar el rol
USE ROLE analista_practica;
USE WAREHOUSE mi_wh;

-- Hallazgo: con DEFAULT_SECONDARY_ROLES = ('ALL') (valor por defecto),
-- los permisos de mis otros roles (ACCOUNTADMIN) se suman para DML,
-- y el DELETE no falló. CREATE usa solo el rol principal.
SELECT CURRENT_ROLE(), CURRENT_SECONDARY_ROLES();
USE SECONDARY ROLES NONE;

SELECT * FROM practica.demo.clientes LIMIT 5;      -- OK
DELETE FROM practica.demo.clientes WHERE 1 = 0;    -- Insufficient privileges
CREATE TABLE practica.demo.prueba_rol (id INT);    -- Insufficient privileges
SHOW RESOURCE MONITORS;                            -- vacío: SHOW muestra solo lo visible

-- Future grants: las tablas nuevas quedan cubiertas sin GRANT manual
USE ROLE SECURITYADMIN;
GRANT SELECT ON FUTURE TABLES IN SCHEMA practica.demo TO ROLE analista_practica;
SHOW FUTURE GRANTS IN SCHEMA practica.demo;

USE ROLE ACCOUNTADMIN;
CREATE TABLE practica.demo.prueba_futura (id INT);
INSERT INTO practica.demo.prueba_futura VALUES (1), (2);

USE ROLE analista_practica;
USE SECONDARY ROLES NONE;
SELECT * FROM practica.demo.prueba_futura;          -- OK por el future grant

-- Limpieza (el rol analista_practica se conserva para el mini proyecto)
USE ROLE ACCOUNTADMIN;
DROP TABLE practica.demo.prueba_futura;
USE SECONDARY ROLES ALL;
