#!/bin/bash
# Creates the data warehouse role and database.
# Runs once, on the first start of the container (empty data volume),
# as the PostgreSQL superuser. Credentials come from environment variables.
set -e

psql -v ON_ERROR_STOP=1 \
     --username "$POSTGRES_USER" \
     --dbname postgres \
     --set=wh_db="$WAREHOUSE_DB" \
     --set=wh_user="$WAREHOUSE_USER" \
     --set=wh_password="$WAREHOUSE_PASSWORD" <<-'EOSQL'
	create role :"wh_user" with login password :'wh_password';
	create database :"wh_db" owner :"wh_user";
	revoke all on database :"wh_db" from public;
EOSQL

echo "Warehouse database '$WAREHOUSE_DB' created, owned by '$WAREHOUSE_USER'."
