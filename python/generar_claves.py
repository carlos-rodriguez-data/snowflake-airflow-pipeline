"""Genera un par de claves RSA para autenticarse en Snowflake sin contraseña.

- rsa_key.p8 (clave privada): queda en esta carpeta y NO se sube a GitHub.
- La clave pública se imprime para pegarla en Snowflake con ALTER USER.
"""
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

ARCHIVO_PRIVADA = Path("rsa_key.p8")

if ARCHIVO_PRIVADA.exists():
    raise SystemExit(f"{ARCHIVO_PRIVADA} ya existe: no la piso para no perder la clave actual.")

clave = rsa.generate_private_key(public_exponent=65537, key_size=2048)

ARCHIVO_PRIVADA.write_bytes(
    clave.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),  # en producción: con passphrase
    )
)

publica_pem = clave.public_key().public_bytes(
    encoding=serialization.Encoding.PEM,
    format=serialization.PublicFormat.SubjectPublicKeyInfo,
).decode()

# Snowflake quiere solo el contenido, sin las líneas BEGIN/END ni saltos de línea
publica = "".join(l for l in publica_pem.splitlines() if "-----" not in l)

print(f"Clave privada guardada en {ARCHIVO_PRIVADA.resolve()}\n")
print("Corré esto en Snowflake (como ACCOUNTADMIN):\n")
print(f"ALTER USER CHARLY0001 SET RSA_PUBLIC_KEY = '{publica}';")
