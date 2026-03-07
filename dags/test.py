from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import BaseOperator
from airflow.operators.empty import EmptyOperator

# ── ¿Qué es una Conexión y qué es un Hook? ────────────────────────────────────
#
# CONEXIÓN (Connection)
#   La conexión contiene el host, puerto, usuario, contraseña, etc. 
#   de una base de datos, una API, un servidor FTP... Se guarda en Airflow en Admin > Connections 
#   con un nombre únicollamado conn_id, por ejemplo: "mi_base_de_datos".
#   La conexión por sí sola no hace nada — solo almacena los datos de acceso.
#
# HOOK
#   Es el "intermediario" que usa esa conexión para hablar con el sistema
#   externo. Sabe cómo conectarse, cómo hacer consultas, cómo cerrar la
#   conexión, etc. Por ejemplo, PostgresHook sabe hablar con PostgreSQL,
#   S3Hook sabe hablar con Amazon S3.
#   Tú le dices: "usa la conexión llamada mi_base_de_datos" y él se encarga
#   de todo lo técnico.
#
# ¿CUÁNDO SE USA CADA UNO?
#   - Las Conexiones se configuran una vez en la UI o en variables de entorno.
#   - Los Hooks se usan dentro del código de los operadores para acceder a
#     sistemas externos. De hecho, la mayoría de operadores de Airflow
#     (PostgresOperator, S3Operator...) usan un Hook internamente.
#
# EJEMPLO DE USO EN CÓDIGO:
#   from airflow.providers.postgres.hooks.postgres import PostgresHook
#   hook = PostgresHook(postgres_conn_id="mi_base_de_datos")
#   resultados = hook.get_records("SELECT * FROM mi_tabla")
#
# ─────────────────────────────────────────────────────────────────────────────

# ── Default args ──────────────────────────────────────────────────────────────

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(1900, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(seconds=5),
}

# ── Custom operator ───────────────────────────────────────────────────────────

class TimeDiffOperator(BaseOperator):
    """Muestra la diferencia entre diff_date y el momento de ejecución."""

    def __init__(self, diff_date: datetime, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.diff_date = diff_date

    def execute(self, context):
        now = datetime.utcnow()
        diff = now - self.diff_date
        self.log.info(
            "Diferencia entre %s y ahora (%s): %s",
            self.diff_date,
            now,
            diff,
        )
        return str(diff)

# ── DAG ───────────────────────────────────────────────────────────────────────

N = 6  # número de tareas dummy task_n

with DAG(
    dag_id='test',
    default_args=default_args,
    schedule='0 3 * * *',  # cada día a las 3:00 UTC
    catchup=False,
) as dag:

    # 1. Tareas start y end
    start = EmptyOperator(task_id='start')
    end   = EmptyOperator(task_id='end')
    start >> end

    # 2. Lista de N tareas dummy (task_0 … task_N-1)
    dummy_tasks = [EmptyOperator(task_id=f'task_{n}') for n in range(N)]

    odd_tasks  = [t for n, t in enumerate(dummy_tasks) if n % 2 != 0]
    even_tasks = [t for n, t in enumerate(dummy_tasks) if n % 2 == 0]

    # Cada tarea par depende de todas las impares
    for even_task in even_tasks:
        odd_tasks >> even_task

    # 3. Tarea con el operador personalizado
    time_diff = TimeDiffOperator(
        task_id='time_diff',
        diff_date=datetime(2024, 1, 1),
    )
