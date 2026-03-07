# Weather Data Integration Pipeline (GCP & Airflow)

## 1. Estructura del Proyecto
El repositorio está organizado de la siguiente manera:
* `data_ingestion/main.py`: Contiene la lógica para descargar datos de la API Open-Meteo y subirlos a Google BigQuery.
* `sql/transform.sql`: Archivo con la lógica `MERGE` para refinar los datos evitando duplicados.
* `dags/test_dag.py`: Definición del DAG de Airflow con operadores personalizados y lógica de dependencias.

---

## 2. Implementación Técnica

### Parte 2: Python + GCP + BQ
El script de ingesta utiliza dos clases principales para separar responsabilidades:
* `APIDownloader`: Conecta con la **API de Open-Meteo** para obtener 100 registros horarios (temperatura, humedad).
* `BigQueryUploader`: Gestiona la conexión con GCP y carga los datos crudos en el dataset `SANDBOX_meteo`.

### Parte 2.3: SQL
El script `sql/transform.sql` mueve los datos de la capa **Sandbox** a la capa **Integration**.
* **Data Parsing:** Convierte el timestamp tipo STRING (`2026-03-01T14:00`) en un objeto `TIMESTAMP` real de BigQuery.
* **Tabla incremental:** Utiliza una sentencia `MERGE`. Esto garantiza que si el pipeline se ejecuta varias veces, los registros existentes se actualicen y no se generen duplicados.

> **Nota sobre GCP Free Tier:** Debido a las restricciones de la versión gratuita de Google Cloud (sin facturación activa), y a que ya utilicé 90 días gratuitos asociados a mi cuenta de google, las operaciones DML como `MERGE` no pueden ser ejecutadas, por lo que no he podido hacer pruebas de esta query.

### Parte 3: Airflow
El DAG llamado `test` está configurado con:
* **Schedule:** Ejecución diaria a las 03:00 UTC.
* **Operador Personalizado:** `TimeDiffOperator`, que calcula la diferencia entre una fecha dada y el momento de ejecución.
* **Dependencias Complejas:** Implementa un patrón donde las tareas **pares** dependen de la finalización de todas las tareas **impares**.

---

## 3. Conceptos de Airflow (Pregunta 5)
* **¿Qué es una Conexión (Connection)?**: Es un registro de metadatos en Airflow que almacena credenciales (host, login, password). Son las variables guardadas en el apartado de connection a las que va a llamar el Hook.
* **¿Qué es un Hook?**: Es una interfaz de alto nivel que utiliza una Conexión para interactuar con sistemas externos (como BigQuery). Es el "cómo" realizamos la acción.
