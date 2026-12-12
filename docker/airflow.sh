#!/bin/bash
set -eu
airflow db migrate
if ! airflow users list --output json | grep -q '"admin"'; then
  airflow users create -u admin -p "$ADMIN_PASSWORD" -f Local -l Operator -r Admin -e demo@example.invalid
fi
