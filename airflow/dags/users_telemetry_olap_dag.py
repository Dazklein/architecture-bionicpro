from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 12, 1),
}

def extract_users(**context):
    ti = context["ti"]
    hook = PostgresHook(postgres_conn_id="crm-db")
    records = hook.get_records("""
                               SELECT u.id, u."Username", u."FirstName", u."LastName", u."Age", u."Gender"
                               FROM public.\"User\" u;
                               """)
    
    ti.xcom_push(key="users_data", value=records)
    
def extract_telemetry(**context):
    ti = context["ti"]
    hook = PostgresHook(postgres_conn_id="api-db")
    records = hook.get_records("""
                               SELECT t.id, t."SensorId", s."ModelName", t."UserId", t."BatteryUsage", t."Mileage", t."Data"
                               FROM public."Telemetry" t
                               LEFT JOIN public."Sensor" s ON t."SensorId" = s.id;
                               """)
    
    ti.xcom_push(key="telemetry_data", value=records)

def transform_and_load_data(**context):
    ti = context["ti"]
    users = ti.xcom_pull(task_ids="extract_users", key="users_data")
    telemetry = ti.xcom_pull(task_ids="extract_telemetry", key="telemetry_data")
    
    users = users or []
    telemetry = telemetry or []
    
    telemetry_by_user = {}
    for user_id in {row[3] for row in telemetry}:
        telemetry_by_user[user_id] = [row for row in telemetry if row[3] == user_id]

    data_showcase = [
        (
            user_row[0], # userId
            user_row[1], # Username
            user_row[2], # FirstName
            user_row[3], # LastName
            user_row[4], # Age
            user_row[5], # Gender
            tel_row[0], # TelelemetryId
            tel_row[1], # SensorId
            tel_row[2], # ModelName
            tel_row[4], # BatteryUsage
            tel_row[5], # Mileage
            tel_row[6], # Data
        )
        for user_row in users
        for tel_row in telemetry_by_user.get(user_row[0], [])
    ]
    
    if data_showcase:
        load_hook = PostgresHook(postgres_conn_id="api-db")
        load_hook.insert_rows(
            table='public."UsersTelemetry"',
            rows=data_showcase,
            target_fields=["\"UserId\"", "\"Username\"", "\"FirstName\"", "\"LastName\"", "\"Age\"", "\"Gender\"", "\"TelemetryId\"", "\"SensorId\"", "\"ModelName\"", "\"BatteryUsage\"", "\"Mileage\"", "\"Data\""]
        )

with DAG('users_telemtry_olap_dag',
    default_args=default_args,
    schedule_interval='@once',
    catchup=False) as dag:

    extract_users_task = PythonOperator(
        task_id="extract_users",
        python_callable=extract_users,
        provide_context=True
    )
    
    extract_telemetry_task = PythonOperator(
        task_id="extract_telemetry",
        python_callable=extract_telemetry,
        provide_context=True
    )
    
    transform_and_load_task = PythonOperator(
        task_id="transform_and_load",
        python_callable=transform_and_load_data,
        provide_context=True
    )
    
    [extract_users_task, extract_telemetry_task] >> transform_and_load_task