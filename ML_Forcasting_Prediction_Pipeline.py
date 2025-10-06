from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from datetime import datetime
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sensors.external_task import ExternalTaskSensor   # wait for ETL

def get_snowflake_cursor():
    hook = SnowflakeHook(snowflake_conn_id="snowflake_conn")
    return hook.get_conn().cursor()

@task
def train(train_input_table, train_view, forecast_function_name):
    cur = get_snowflake_cursor()

    create_view_sql = f"""
        CREATE OR REPLACE VIEW {train_view} AS
        SELECT DATE, CLOSE, SYMBOL
        FROM {train_input_table}
        WHERE DATE >= DATEADD('day', -180, CURRENT_DATE());
    """

    create_model_sql = f"""
        CREATE OR REPLACE SNOWFLAKE.ML.FORECAST {forecast_function_name} (
            INPUT_DATA => SYSTEM$REFERENCE('VIEW', '{train_view}'),
            SERIES_COLNAME => 'SYMBOL',
            TIMESTAMP_COLNAME => 'DATE',
            TARGET_COLNAME => 'CLOSE',
            CONFIG_OBJECT => {{ 'ON_ERROR': 'SKIP' }}
        );
    """

    cur.execute(create_view_sql)
    cur.execute(create_model_sql)

@task
def predict(forecast_function_name, train_input_table, forecast_table, final_table):
    cur = get_snowflake_cursor()

    make_prediction_sql = f"""
    BEGIN
        CALL {forecast_function_name}!FORECAST(FORECASTING_PERIODS => 7);
        LET x := SQLID;
        CREATE OR REPLACE TABLE {forecast_table} AS
        SELECT * FROM TABLE(RESULT_SCAN(:x));
    END;
    """

    create_final_table_sql = f"""
        CREATE OR REPLACE TABLE {final_table} AS
        SELECT SYMBOL, DATE, CLOSE AS actual, NULL AS forecast
        FROM {train_input_table}
        UNION ALL
        SELECT REPLACE(series, '"', ''), CAST(ts AS DATE), NULL, forecast
        FROM {forecast_table};
    """

    cur.execute(make_prediction_sql)
    cur.execute(create_final_table_sql)

with DAG(
    dag_id="lab1_train_predict",
    start_date=datetime.today(),   # <-- use current date dynamically
    catchup=False,
    schedule="30 2 * * *",         # run at 02:30 daily
    tags=["ML"],
) as dag:

    # Airflow Variables
    train_input_table      = Variable.get("train_input_table")      
    train_view             = Variable.get("train_view")             
    forecast_table         = Variable.get("forecast_table")         
    forecast_function_name = Variable.get("forecast_function_name") 
    final_table            = Variable.get("final_table")            

    # Wait for ETL DAG’s load task
    wait_for_etl = ExternalTaskSensor(
        task_id="wait_for_etl",
        external_dag_id="StockPrice_Prediction_YFinance_Snowflake",
        external_task_id="load",     # ETL task name
        allowed_states=["success"],
        failed_states=["failed"],
        mode="reschedule",
        poke_interval=60,
        timeout=3600,
    )

    train_task = train(train_input_table, train_view, forecast_function_name)
    predict_task = predict(forecast_function_name, train_input_table, forecast_table, final_table)

    wait_for_etl >> train_task >> predict_task
