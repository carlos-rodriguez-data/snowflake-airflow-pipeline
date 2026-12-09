# Setup: Airflow 3.4 en WSL + Snowflake

Orquestar la carga de la API del dólar con **Airflow 3.4**, corriendo en mi PC.

- DAG: [airflow/dags/dolar_a_snowflake.py](../airflow/dags/dolar_a_snowflake.py)
- Flujo: `crear_objetos → extraer → cargar → validar_raw → hay_novedades → transformar → validar_limpia → controles_calidad`, de lunes a viernes a las 11, 14 y 17 hs (hora de Buenos Aires), con 2 reintentos.
- Conexión de Airflow `snowflake_default` con key-pair (sin contraseña).

## Instalación (Windows + WSL)

Airflow no corre directo en Windows. Usé **WSL (Ubuntu)** y `airflow standalone`, que es más liviano que Docker.

```bash
# En PowerShell como administrador (una vez, y reiniciar)
wsl --install -d Ubuntu

# En Ubuntu
sudo apt update && sudo apt install -y python3-venv python3-pip
mkdir -p ~/airflow-snowflake && cd ~/airflow-snowflake
python3 -m venv .venv && source .venv/bin/activate

echo 'export AIRFLOW_HOME=~/airflow-snowflake/airflow' >> ~/.bashrc
echo 'export AIRFLOW__CORE__LOAD_EXAMPLES=False' >> ~/.bashrc
# los DAGs quedan en la carpeta del repo (en Windows), para editarlos en VS Code
echo 'export AIRFLOW__CORE__DAGS_FOLDER=/mnt/c/Users/<usuario>/Documents/Proyectos/snowflake-practica/airflow/dags' >> ~/.bashrc
source ~/.bashrc

PYV=$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
pip install "apache-airflow==3.4.0" apache-airflow-providers-snowflake requests \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-${PYV}.txt"

airflow standalone   # UI en http://localhost:8080
```

## Conexión a Snowflake

```bash
cp <ruta>/rsa_key.p8 ~/airflow-snowflake/ && chmod 600 ~/airflow-snowflake/rsa_key.p8

airflow connections add snowflake_default --conn-type snowflake \
  --conn-login <USUARIO> --conn-schema DEMO \
  --conn-extra '{"account": "<ORG-CUENTA>", "warehouse": "MI_WH", "database": "PRACTICA",
                 "role": "ACCOUNTADMIN", "authenticator": "SNOWFLAKE_JWT",
                 "private_key_file": "/home/<usuario>/airflow-snowflake/rsa_key.p8"}'
```

## Lo que aprendí

- **`authenticator: SNOWFLAKE_JWT` es obligatorio con key-pair:** sin eso, el provider manda el autenticador por defecto (`snowflake`) junto con la clave, y el conector 5.x lo rechaza: *Cannot specify basic authenticator together with private key parameters*.
- **Los reintentos sirven:** arreglé la conexión y la tarea fallida pasó a verde sola en el reintento siguiente, sin relanzar nada.
- **`catchup=False` igual corre el último intervalo:** al activar el DAG un lunes, Airflow lanzó solo la corrida del viernes 18:00 (la última programada), además de la manual.
- **`extraer` no depende de Snowflake:** corre en paralelo con `crear_tabla`; `cargar` espera a las dos.
- En WSL no aplica Smart App Control de Windows, así que ahí funciona el conector 5.x.
