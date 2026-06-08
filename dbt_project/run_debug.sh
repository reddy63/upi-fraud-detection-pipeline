#!/bin/bash
exec > /opt/airflow/dbt_project/dbt_debug_out.txt 2>&1
dbt debug --project-dir /opt/airflow/dbt_project --profiles-dir /opt/airflow/dbt_project
echo "EXIT: $?"
