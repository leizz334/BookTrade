#!/bin/sh
set -eu

create_service_db() {
    role_name="$1"
    db_name="$2"
    role_password="$3"

    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
        -v role_name="$role_name" \
        -v db_name="$db_name" \
        -v role_password="$role_password" <<'EOSQL'
SELECT format(
    'CREATE ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD %L',
    :'role_name', :'role_password'
)
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'role_name')
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'db_name', :'role_name')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'db_name')
\gexec

SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', :'db_name') \gexec
SELECT format('GRANT CONNECT, TEMP ON DATABASE %I TO %I', :'db_name', :'role_name') \gexec
EOSQL

    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$db_name" \
        -v role_name="$role_name" <<'EOSQL'
REVOKE ALL ON SCHEMA public FROM PUBLIC;
SELECT format('GRANT ALL ON SCHEMA public TO %I', :'role_name') \gexec
EOSQL
}

create_service_db "bt3_compat"    "compat_db"    "${BT3_COMPAT_DB_PASSWORD:?Set BT3_COMPAT_DB_PASSWORD}"
create_service_db "bt3_auth"      "auth_db"      "${BT3_AUTH_DB_PASSWORD:?Set BT3_AUTH_DB_PASSWORD}"
create_service_db "bt3_catalog"   "catalog_db"   "${BT3_CATALOG_DB_PASSWORD:?Set BT3_CATALOG_DB_PASSWORD}"
create_service_db "bt3_trade"     "trade_db"     "${BT3_TRADE_DB_PASSWORD:?Set BT3_TRADE_DB_PASSWORD}"
create_service_db "bt3_inventory" "inventory_db" "${BT3_INVENTORY_DB_PASSWORD:?Set BT3_INVENTORY_DB_PASSWORD}"
create_service_db "bt3_order"     "order_db"     "${BT3_ORDER_DB_PASSWORD:?Set BT3_ORDER_DB_PASSWORD}"
