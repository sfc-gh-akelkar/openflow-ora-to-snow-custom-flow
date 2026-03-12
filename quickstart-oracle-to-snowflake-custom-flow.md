# Quickstart: Oracle to Snowflake Custom Flow in Openflow

Build a custom Openflow flow that reads data from an Oracle database via JDBC, applies
transformations (date standardization, state code decode, phone normalization), and loads
it into a Snowflake table on a nightly schedule.

---

## Table of Contents

1. [Overview](#1-overview)
2. [Install Tooling](#2-install-tooling)
3. [Create Deployment & Runtime (Control Plane UI)](#3-create-deployment--runtime-control-plane-ui)
4. [Network Access (SPCS Only)](#4-network-access-spcs-only)
5. [Discover Infrastructure & Create Profile](#5-discover-infrastructure--create-profile)
6. [Snowflake Destination Setup](#6-snowflake-destination-setup)
7. [Upload Oracle JDBC Driver](#7-upload-oracle-jdbc-driver)
8. [Build the Flow (Python Script)](#8-build-the-flow-python-script)
9. [Verify & Start](#9-verify--start)
10. [Export as Importable Flow](#10-export-as-importable-flow)
11. [Troubleshooting](#11-troubleshooting)

---

## 1. Overview

### What You Will Build

A custom Openflow (NiFi) flow that:

- **Reads** from an Oracle database using a JDBC connection, executing a query that joins
  6 tables (customers, orders, order items, products, addresses, payments)
- **Transforms** the data:
  - Standardizes date fields to `yyyy-MM-dd` ISO format
  - Decodes state abbreviations (`IL`, `TX`, `OH`, `IN`) to full state names
  - Normalizes phone numbers to `(XXX) XXX-XXXX` format
- **Loads** into a Snowflake staging table via Snowpipe Streaming
- **Runs nightly** at 10 PM UTC, Monday through Friday, on a CRON schedule

### Flow Architecture

```
┌─────────────────────┐
│   Oracle Database    │
│  (6-table JOIN via   │
│   JDBC / ojdbc8)     │
└─────────┬───────────┘
          │
          ▼
┌─────────────────────┐
│  ExecuteSQLRecord    │  ← Source: runs the JOIN query on CRON schedule
│  (CRON: weeknights   │
│   10 PM UTC)         │
└─────────┬───────────┘
          │
          ▼
┌─────────────────────┐
│    UpdateRecord      │  ← Transform: standardize ORDER_DATE, PAYMENT_DATE
│  (Date formatting)   │     from Oracle format to yyyy-MM-dd
└─────────┬───────────┘
          │
          ▼
┌─────────────────────┐
│    QueryRecord       │  ← Transform: decode STATE_CODE → full name,
│  (State + Phone)     │     normalize PHONE_NUMBER → (XXX) XXX-XXXX
└─────────┬───────────┘
          │
          ▼
┌─────────────────────┐
│ PutSnowpipeStreaming │  ← Sink: write to Snowflake table
│  (Snowflake dest)    │
└─────────────────────┘
```

### Controller Services

| Service | Purpose |
|---------|---------|
| `DBCPConnectionPool` | Oracle JDBC connection (ojdbc8 driver) |
| `JsonTreeReader` | Read records from ExecuteSQLRecord output |
| `JsonRecordSetWriter` | Write records with explicit Avro schema (logicalType for dates) |
| `SnowflakeConnectionService` | Snowflake destination authentication |

### Prerequisites

- [ ] Snowflake account with ACCOUNTADMIN or equivalent role
- [ ] Oracle database accessible over the network (host, port, service name)
- [ ] Oracle JDBC driver (`ojdbc8.jar`) downloaded from Oracle
- [ ] Python 3.10+ installed (or willingness to install via `uv`)
- [ ] Openflow enabled in your Snowflake account

---

## 2. Install Tooling

Three tools are required: `snow` (Snowflake CLI), `python3`, and `nipyapi` (NiFi API client).

### Install uv (Python Package Manager)

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

### Install Python (if not already installed)

```bash
uv python install 3.12
```

### Install Snowflake CLI

```bash
uv tool install snowflake-cli
```

### Install nipyapi

```bash
uv tool install "nipyapi[cli]>=1.2.0"
```

### Configure Snowflake Connection

```bash
snow connection add
```

Follow the prompts to enter your account identifier, username, and authentication details.

### Verify

```bash
snow --version
nipyapi -V
python3 --version
```

All three should return version numbers. If `nipyapi` shows `Cannot find key: --profile`,
upgrade with `uv tool install --force "nipyapi[cli]>=1.2.0"`.

---

## 3. Create Deployment & Runtime (Control Plane UI)

Deployment and Runtime creation are performed in the Openflow Control Plane UI. There is
no CLI for these operations.

### Step 1: Open the Openflow Control Plane

1. Log in to **Snowsight**
2. Navigate to **Data Engineering → Openflow**
3. You will see the Openflow Control Plane

### Step 2: Create a Deployment (if none exists)

1. Click **"+ Create Deployment"**
2. Enter a name (e.g., `custom-flows-deployment`)
3. Select the deployment type:
   - **SPCS** (Snowflake-managed) — Snowflake handles compute; requires EAI for external
     network access (see Section 4)
   - **BYOC** (Bring Your Own Cloud) — runs in your cloud account; has direct network
     access
4. Configure region and confirm
5. Wait for the deployment to reach **"Active"** status

### Step 3: Create a Runtime

1. Within your deployment, click **"+ Create Runtime"**
2. Enter a name (e.g., `oracle-etl-runtime`)
3. Configure resources:
   - **Size:** Medium (minimum recommended for JDBC workloads)
   - **Min nodes:** 1
   - **Max nodes:** 1
4. Click **Create**
5. Wait for the runtime to reach **"Running"** status — this may take a few minutes

### Step 4: Note the Runtime URL

Once the runtime is running, note the runtime URL. You will need this for creating
the nipyapi profile in Section 5. The URL is visible in the runtime details or can be
derived from the integration metadata.

---

## 4. Network Access (SPCS Only)

> **Skip this section if you are using BYOC.** BYOC deployments have direct network
> access and do not require External Access Integrations.

SPCS deployments run inside Snowflake's network. To connect to your Oracle database,
you must create a Network Rule and External Access Integration (EAI).

### Step 1: Create Network Rule

Replace `<oracle-host>` with your Oracle database hostname and `<port>` with the
port (default: 1521).

```sql
USE ROLE SECURITYADMIN;

CREATE NETWORK RULE oracle_custom_flow_network_rule
  TYPE = HOST_PORT
  MODE = EGRESS
  VALUE_LIST = ('<oracle-host>:<port>');
```

### Step 2: Verify Network Rule

```sql
DESCRIBE NETWORK RULE oracle_custom_flow_network_rule;
```

Confirm the `VALUE_LIST` shows your Oracle host and port.

### Step 3: Create External Access Integration

```sql
USE ROLE SECURITYADMIN;

CREATE EXTERNAL ACCESS INTEGRATION oracle_custom_flow_eai
  ALLOWED_NETWORK_RULES = (oracle_custom_flow_network_rule)
  ENABLED = TRUE
  COMMENT = 'EAI for Openflow custom Oracle JDBC flow';
```

### Step 4: Verify EAI

```sql
DESCRIBE INTEGRATION oracle_custom_flow_eai;
```

### Step 5: Grant USAGE to Runtime Role

Find your runtime role (it will look like `RUNTIMEROLE_<service_name>`):

```bash
snow sql -c <CONNECTION> -q "SHOW GRANTS TO ROLE <runtime_role>;" --format json
```

Grant USAGE:

```sql
GRANT USAGE ON INTEGRATION oracle_custom_flow_eai TO ROLE <runtime_role>;
```

### Step 6: Attach EAI to Runtime (UI)

1. Return to the **Openflow Control Plane**
2. Find your runtime in the list
3. Click the vertical **"..."** menu
4. Select **"External access integrations"**
5. Select `oracle_custom_flow_eai` from the dropdown
6. Click **Save**

No restart is required — the change takes effect immediately.

---

## 5. Discover Infrastructure & Create Profile

### Step 1: Discover Deployments and Runtimes

```bash
snow sql -c <CONNECTION> -q "SHOW OPENFLOW DATA PLANE INTEGRATIONS;" --format json
snow sql -c <CONNECTION> -q "SHOW OPENFLOW RUNTIME INTEGRATIONS;" --format json
```

From the runtime integration output, note the `OAUTH_REDIRECT_URI`. The runtime URL
is derived from it:

- Extract the host (e.g., `of--myaccount.snowflakecomputing.app` for SPCS)
- Extract the runtime key (path segment before `/login/oauth2/...`)
- The NiFi API URL is: `https://<host>/<runtime-key>/nifi-api`

### Step 2: Create a Personal Access Token (PAT)

1. In **Snowsight**, click your profile icon (bottom-left)
2. Go to **Personal Access Tokens**
3. Click **"+ Generate Token"**
4. Copy the token — you will need it in the next step

### Step 3: Create nipyapi Profile

Create the profile file if it does not exist:

```bash
mkdir -p ~/.nipyapi
```

Add your profile (replace placeholders):

```bash
cat >> ~/.nipyapi/profiles.yml << EOF
oracle_etl:
  nifi_url: "https://<host>/<runtime-key>/nifi-api"
  nifi_bearer_token: "<YOUR_PAT>"
EOF
```

> **Security:** Never echo your PAT to the console. Write it directly to the file.

### Step 4: Verify Connectivity

```bash
nipyapi --profile oracle_etl system get_nifi_version_info
```

| Result | Action |
|--------|--------|
| Returns NiFi version | Profile is working — continue |
| 401/403 error | PAT expired or invalid — regenerate |
| Connection refused | Runtime may not be running — check Control Plane UI |

---

## 6. Snowflake Destination Setup

### Create Target Database, Schema, and Table

```sql
-- Create the destination database and schema
CREATE DATABASE IF NOT EXISTS DEMO_DB;
CREATE SCHEMA IF NOT EXISTS DEMO_DB.ETL;

-- Create the staging table matching the transformed output
CREATE TABLE IF NOT EXISTS DEMO_DB.ETL.ORACLE_ORDERS_STAGING (
    CUSTOMER_ID       NUMBER,
    FIRST_NAME        VARCHAR(100),
    LAST_NAME         VARCHAR(100),
    PHONE_NUMBER      VARCHAR(50),
    PHONE_FORMATTED   VARCHAR(20),
    STATE_CODE        VARCHAR(2),
    STATE_NAME        VARCHAR(50),
    CITY              VARCHAR(100),
    ZIP_CODE          VARCHAR(10),
    ORDER_ID          NUMBER,
    ORDER_DATE        DATE,
    QUANTITY          NUMBER,
    UNIT_PRICE        NUMBER(10,2),
    PRODUCT_NAME      VARCHAR(200),
    CATEGORY          VARCHAR(100),
    PAYMENT_DATE      DATE,
    PAYMENT_AMOUNT    NUMBER(12,2),
    PAYMENT_METHOD    VARCHAR(50)
);
```

### Create a Role for the Flow

```sql
-- Create a dedicated role
CREATE ROLE IF NOT EXISTS OPENFLOW_CUSTOM_ROLE;

-- Grant required privileges
GRANT USAGE ON DATABASE DEMO_DB TO ROLE OPENFLOW_CUSTOM_ROLE;
GRANT USAGE ON SCHEMA DEMO_DB.ETL TO ROLE OPENFLOW_CUSTOM_ROLE;
GRANT CREATE TABLE ON SCHEMA DEMO_DB.ETL TO ROLE OPENFLOW_CUSTOM_ROLE;
GRANT INSERT ON TABLE DEMO_DB.ETL.ORACLE_ORDERS_STAGING TO ROLE OPENFLOW_CUSTOM_ROLE;
GRANT USAGE, OPERATE ON WAREHOUSE <YOUR_WAREHOUSE> TO ROLE OPENFLOW_CUSTOM_ROLE;
```

### Snowflake Authentication

**SPCS deployments:** Authentication is automatic via session token. Set the Snowflake
Authentication Strategy to `SNOWFLAKE_SESSION_TOKEN`. Leave Account Identifier, Username,
and Private Key empty.

**BYOC deployments:** Use key-pair authentication:

1. Generate a key pair:
   ```bash
   openssl genrsa 2048 | openssl pkcs8 -topk8 -v2 aes256 -inform PEM -out ~/.ssh/openflow_rsa_key.p8
   chmod 600 ~/.ssh/openflow_rsa_key.p8
   openssl rsa -in ~/.ssh/openflow_rsa_key.p8 -pubout -out ~/.ssh/openflow_rsa_key.pub
   ```
2. Assign the public key to a Snowflake service user:
   ```sql
   ALTER USER <service_user> SET RSA_PUBLIC_KEY = '<public_key_content>';
   ```
3. Upload the private key as a parameter asset (see Section 7 for the asset upload pattern)

---

## 7. Upload Oracle JDBC Driver

The Oracle JDBC driver (`ojdbc8.jar`) must be uploaded as a parameter asset so the
`DBCPConnectionPool` controller service can reference it.

### Step 1: Create Parameter Context

```python
import nipyapi
nipyapi.profiles.switch('oracle_etl')

ctx = nipyapi.parameters.create_parameter_context(
    name="Oracle Custom Flow Parameters",
    parameters=[
        {"name": "oracle.connection.url",
         "value": "jdbc:oracle:thin:@//<YOUR_HOST>:1521/<YOUR_SERVICE>",
         "description": "Oracle JDBC connection URL"},
        {"name": "oracle.username",
         "value": "<YOUR_USERNAME>",
         "description": "Oracle database username"},
        {"name": "oracle.password",
         "sensitive": True,
         "value": "<YOUR_PASSWORD>",
         "description": "Oracle database password"},
        {"name": "oracle.driver.class",
         "value": "oracle.jdbc.OracleDriver",
         "description": "JDBC driver class name"},
        {"name": "sf.database",
         "value": "DEMO_DB",
         "description": "Snowflake destination database"},
        {"name": "sf.schema",
         "value": "ETL",
         "description": "Snowflake destination schema"},
        {"name": "sf.table",
         "value": "ORACLE_ORDERS_STAGING",
         "description": "Snowflake destination table"},
        {"name": "sf.role",
         "value": "OPENFLOW_CUSTOM_ROLE",
         "description": "Snowflake role for writes"},
    ]
)

print(f"Parameter context created: {ctx.id}")
```

### Step 2: Upload the JDBC Driver

```bash
nipyapi ci upload_asset \
  --url "file:///path/to/ojdbc8.jar" \
  --context_id "<parameter-context-id>" \
  --param_name "Oracle JDBC Driver"
```

Replace `/path/to/ojdbc8.jar` with the actual path to your downloaded driver.

> **Where to get ojdbc8.jar:** Download from
> [Oracle's JDBC driver page](https://www.oracle.com/database/technologies/appdev/jdbc-downloads.html).
> Use the version matching your Oracle database version (19c, 21c, or 23c).

### Step 3: Verify

```bash
nipyapi parameters list_assets "<parameter-context-id>"
```

Confirm the `ojdbc8.jar` asset appears in the list.

---

## 8. Build the Flow (Python Script)

This script creates the complete flow programmatically using the nipyapi SDK. Run it
after completing Sections 2-7.

Save this as `build_oracle_to_snowflake_flow.py` and execute with
`python3 build_oracle_to_snowflake_flow.py`.

```python
#!/usr/bin/env python3
"""
Build an Oracle-to-Snowflake custom flow in Openflow.

Reads from Oracle via JDBC (6-table join), transforms dates/state codes/phone numbers,
and writes to a Snowflake staging table on a nightly CRON schedule.

Prerequisites:
  - nipyapi profile 'oracle_etl' configured and verified
  - Parameter context 'Oracle Custom Flow Parameters' created with ojdbc8.jar asset
  - Snowflake destination table and role created
"""

import nipyapi
import nipyapi.nifi
import nipyapi.layout as layout

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PROFILE = "oracle_etl"
FLOW_NAME = "Oracle to Snowflake - Nightly ETL"
PARAM_CONTEXT_NAME = "Oracle Custom Flow Parameters"

# The 6-table Oracle source query (dummy example)
ORACLE_QUERY = """
SELECT
    c.CUSTOMER_ID,
    c.FIRST_NAME,
    c.LAST_NAME,
    c.PHONE_NUMBER,
    a.STATE_CODE,
    a.CITY,
    a.ZIP_CODE,
    o.ORDER_ID,
    o.ORDER_DATE,
    oi.QUANTITY,
    oi.UNIT_PRICE,
    p.PRODUCT_NAME,
    p.CATEGORY,
    pay.PAYMENT_DATE,
    pay.PAYMENT_AMOUNT,
    pay.PAYMENT_METHOD
FROM SALES.CUSTOMERS c
    JOIN SALES.ORDERS o ON c.CUSTOMER_ID = o.CUSTOMER_ID
    JOIN SALES.ORDER_ITEMS oi ON o.ORDER_ID = oi.ORDER_ID
    JOIN SALES.PRODUCTS p ON oi.PRODUCT_ID = p.PRODUCT_ID
    JOIN SALES.ADDRESSES a ON c.CUSTOMER_ID = a.CUSTOMER_ID
        AND a.ADDRESS_TYPE = 'BILLING'
    JOIN SALES.PAYMENTS pay ON o.ORDER_ID = pay.ORDER_ID
WHERE o.ORDER_DATE >= TRUNC(SYSDATE) - 1
""".strip()

# State decode + phone normalization SQL for QueryRecord (Apache Calcite dialect)
TRANSFORM_SQL = """
SELECT
    CUSTOMER_ID,
    FIRST_NAME,
    LAST_NAME,
    PHONE_NUMBER,
    CASE STATE_CODE
        WHEN 'IL' THEN 'Illinois'
        WHEN 'TX' THEN 'Texas'
        WHEN 'OH' THEN 'Ohio'
        WHEN 'IN' THEN 'Indiana'
        ELSE STATE_CODE
    END AS STATE_NAME,
    STATE_CODE,
    CITY,
    ZIP_CODE,
    ORDER_ID,
    ORDER_DATE,
    QUANTITY,
    UNIT_PRICE,
    PRODUCT_NAME,
    CATEGORY,
    PAYMENT_DATE,
    PAYMENT_AMOUNT,
    PAYMENT_METHOD,
    '(' || SUBSTRING(REGEXP_REPLACE(PHONE_NUMBER, '[^0-9]', ''), 1, 3) || ') '
        || SUBSTRING(REGEXP_REPLACE(PHONE_NUMBER, '[^0-9]', ''), 4, 3) || '-'
        || SUBSTRING(REGEXP_REPLACE(PHONE_NUMBER, '[^0-9]', ''), 7, 4)
        AS PHONE_FORMATTED
FROM FLOWFILE
""".strip()

# Avro schema for the writer — ensures date fields get logicalType: date in Snowflake
AVRO_SCHEMA = """{
  "type": "record",
  "name": "OracleOrdersStaging",
  "fields": [
    {"name": "CUSTOMER_ID", "type": ["null", "long"]},
    {"name": "FIRST_NAME", "type": ["null", "string"]},
    {"name": "LAST_NAME", "type": ["null", "string"]},
    {"name": "PHONE_NUMBER", "type": ["null", "string"]},
    {"name": "STATE_CODE", "type": ["null", "string"]},
    {"name": "CITY", "type": ["null", "string"]},
    {"name": "ZIP_CODE", "type": ["null", "string"]},
    {"name": "ORDER_ID", "type": ["null", "long"]},
    {"name": "ORDER_DATE", "type": ["null", {"type": "int", "logicalType": "date"}]},
    {"name": "QUANTITY", "type": ["null", "long"]},
    {"name": "UNIT_PRICE", "type": ["null", "double"]},
    {"name": "PRODUCT_NAME", "type": ["null", "string"]},
    {"name": "CATEGORY", "type": ["null", "string"]},
    {"name": "PAYMENT_DATE", "type": ["null", {"type": "int", "logicalType": "date"}]},
    {"name": "PAYMENT_AMOUNT", "type": ["null", "double"]},
    {"name": "PAYMENT_METHOD", "type": ["null", "string"]},
    {"name": "STATE_NAME", "type": ["null", "string"]},
    {"name": "PHONE_FORMATTED", "type": ["null", "string"]}
  ]
}"""

# ---------------------------------------------------------------------------
# Connect
# ---------------------------------------------------------------------------
print(f"Switching to profile: {PROFILE}")
nipyapi.profiles.switch(PROFILE)

# ---------------------------------------------------------------------------
# Step 1: Create Process Group
# ---------------------------------------------------------------------------
print(f"\n--- Creating process group: {FLOW_NAME} ---")
pg = nipyapi.canvas.create_process_group(
    parent_pg="root",
    new_pg_name=FLOW_NAME,
    location=layout.suggest_pg_position("root")
)
print(f"Process group created: {pg.id}")

# ---------------------------------------------------------------------------
# Step 2: Bind Parameter Context
# ---------------------------------------------------------------------------
print("\n--- Binding parameter context ---")
# Find the parameter context by name
all_contexts = nipyapi.parameters.list_all_parameter_contexts()
param_ctx = next(
    (c for c in all_contexts if c.component.name == PARAM_CONTEXT_NAME),
    None
)
if param_ctx is None:
    raise RuntimeError(
        f"Parameter context '{PARAM_CONTEXT_NAME}' not found. "
        "Create it first (see Section 7 of the quickstart)."
    )

nipyapi.parameters.assign_context_to_process_group(pg, param_ctx.id)
print(f"Bound parameter context: {param_ctx.component.name}")

# ---------------------------------------------------------------------------
# Step 3: Create Controller Services
# ---------------------------------------------------------------------------
print("\n--- Creating controller services ---")

# 3a. DBCPConnectionPool (Oracle JDBC)
dbcp_type = nipyapi.canvas.get_controller_type('DBCPConnectionPool')
if isinstance(dbcp_type, list):
    dbcp_type = next(
        t for t in dbcp_type
        if 'DBCPConnectionPool' in t.type and 'HikariCP' not in t.type
    )
dbcp = nipyapi.canvas.create_controller(pg, dbcp_type, "Oracle JDBC Connection Pool")

dbcp_config = nipyapi.canvas.prepare_controller_config(dbcp, {
    'Database Connection URL': '#{oracle.connection.url}',
    'Database Driver Class Name': '#{oracle.driver.class}',
    'Database User': '#{oracle.username}',
    'Password': '#{oracle.password}',
    'database-driver-locations': '#{Oracle JDBC Driver}',
})
nipyapi.canvas.update_controller(dbcp, update=dbcp_config, auto_disable=True)
print(f"  Created: Oracle JDBC Connection Pool ({dbcp.id})")

# 3b. JsonTreeReader
reader_type = nipyapi.canvas.get_controller_type('JsonTreeReader')
if isinstance(reader_type, list):
    reader_type = next(t for t in reader_type if t.type.endswith('JsonTreeReader'))
reader = nipyapi.canvas.create_controller(pg, reader_type, "JSON Reader")
print(f"  Created: JSON Reader ({reader.id})")

# 3c. JsonRecordSetWriter (with explicit Avro schema for date logicalTypes)
writer_type = nipyapi.canvas.get_controller_type('JsonRecordSetWriter')
if isinstance(writer_type, list):
    writer_type = next(t for t in writer_type if t.type.endswith('JsonRecordSetWriter'))
writer = nipyapi.canvas.create_controller(pg, writer_type, "JSON Writer")

writer_config = nipyapi.canvas.prepare_controller_config(writer, {
    'Schema Access Strategy': 'schema-text-property',
    'schema-text': AVRO_SCHEMA,
})
nipyapi.canvas.update_controller(writer, update=writer_config, auto_disable=True)
print(f"  Created: JSON Writer ({writer.id})")

# 3d. SnowflakeConnectionService
sf_type = nipyapi.canvas.get_controller_type('SnowflakeConnectionService')
if isinstance(sf_type, list):
    sf_type = next(t for t in sf_type if 'SnowflakeConnectionService' in t.type)
sf_conn = nipyapi.canvas.create_controller(pg, sf_type, "Snowflake Connection")

# Determine auth strategy based on deployment type (SPCS = session token, BYOC = key pair)
# Default to SNOWFLAKE_SESSION_TOKEN for SPCS deployments
sf_config = nipyapi.canvas.prepare_controller_config(sf_conn, {
    'Snowflake Authentication Strategy': 'SNOWFLAKE_SESSION_TOKEN',
    'Destination Database': '#{sf.database}',
    'Snowflake Role': '#{sf.role}',
})
nipyapi.canvas.update_controller(sf_conn, update=sf_config, auto_disable=True)
print(f"  Created: Snowflake Connection ({sf_conn.id})")

# ---------------------------------------------------------------------------
# Step 4: Create Processors
# ---------------------------------------------------------------------------
print("\n--- Creating processors ---")

# 4a. ExecuteSQLRecord — source processor with CRON schedule
exec_sql_type = nipyapi.canvas.get_processor_type('ExecuteSQLRecord')
if isinstance(exec_sql_type, list):
    exec_sql_type = next(
        t for t in exec_sql_type
        if t.type.endswith('ExecuteSQLRecord')
    )
exec_sql = nipyapi.canvas.create_processor(
    pg, exec_sql_type, layout.new_flow(), "Execute Oracle Query",
    config=nipyapi.nifi.ProcessorConfigDTO(
        scheduling_strategy='CRON_DRIVEN',
        scheduling_period='0 0 22 ? * MON-FRI',  # 10 PM UTC, weeknights
    )
)

exec_sql_config = nipyapi.canvas.prepare_processor_config(exec_sql, {
    'Database Connection Pooling Service': dbcp.id,
    'SQL select query': ORACLE_QUERY,
    'Record Writer': writer.id,
})
nipyapi.canvas.update_processor(exec_sql, update=exec_sql_config, auto_stop=True)
print(f"  Created: Execute Oracle Query ({exec_sql.id})")
print(f"           Schedule: CRON 0 0 22 ? * MON-FRI (10 PM UTC weeknights)")

# 4b. UpdateRecord — date standardization
update_rec_type = nipyapi.canvas.get_processor_type('UpdateRecord')
if isinstance(update_rec_type, list):
    update_rec_type = next(
        t for t in update_rec_type
        if t.type.endswith('UpdateRecord')
    )
update_rec = nipyapi.canvas.create_processor(
    pg, update_rec_type, layout.below(exec_sql), "Standardize Dates"
)

update_rec_config = nipyapi.canvas.prepare_processor_config(update_rec, {
    'Record Reader': reader.id,
    'Record Writer': writer.id,
    'Replacement Value Strategy': 'Record Path Value',
})
nipyapi.canvas.update_processor(update_rec, update=update_rec_config, auto_stop=True)

# Set RecordPath expressions for date fields (dynamic properties)
date_config = nipyapi.canvas.prepare_processor_config(update_rec, {
    '/ORDER_DATE': "format(toDate(/ORDER_DATE, \"dd-MMM-yy\"), 'yyyy-MM-dd')",
    '/PAYMENT_DATE': "format(toDate(/PAYMENT_DATE, \"dd-MMM-yy\"), 'yyyy-MM-dd')",
}, allow_dynamic=True)
nipyapi.canvas.update_processor(update_rec, update=date_config, auto_stop=True)
print(f"  Created: Standardize Dates ({update_rec.id})")
print(f"           Transforms: ORDER_DATE, PAYMENT_DATE → yyyy-MM-dd")

# 4c. QueryRecord — state decode + phone normalization
query_rec_type = nipyapi.canvas.get_processor_type('QueryRecord')
if isinstance(query_rec_type, list):
    query_rec_type = next(
        t for t in query_rec_type
        if t.type.endswith('QueryRecord')
    )
query_rec = nipyapi.canvas.create_processor(
    pg, query_rec_type, layout.below(update_rec), "Decode State & Format Phone"
)

query_rec_config = nipyapi.canvas.prepare_processor_config(query_rec, {
    'Record Reader': reader.id,
    'Record Writer': writer.id,
})
nipyapi.canvas.update_processor(query_rec, update=query_rec_config, auto_stop=True)

# Add the transform SQL as a dynamic property named 'transformed'
transform_config = nipyapi.canvas.prepare_processor_config(query_rec, {
    'transformed': TRANSFORM_SQL,
}, allow_dynamic=True)
nipyapi.canvas.update_processor(query_rec, update=transform_config, auto_stop=True)
print(f"  Created: Decode State & Format Phone ({query_rec.id})")
print(f"           Transforms: STATE_CODE → STATE_NAME, PHONE_NUMBER → PHONE_FORMATTED")

# 4d. PutSnowpipeStreaming — Snowflake sink
put_sf_type = nipyapi.canvas.get_processor_type('PutSnowpipeStreaming')
if isinstance(put_sf_type, list):
    put_sf_type = next(
        t for t in put_sf_type
        if 'PutSnowpipeStreaming' in t.type
    )
put_sf = nipyapi.canvas.create_processor(
    pg, put_sf_type, layout.below(query_rec), "Write to Snowflake"
)

put_sf_config = nipyapi.canvas.prepare_processor_config(put_sf, {
    'Snowflake Connection Service': sf_conn.id,
    'Database': '#{sf.database}',
    'Schema': '#{sf.schema}',
    'Table': '#{sf.table}',
    'Record Reader': reader.id,
})
nipyapi.canvas.update_processor(put_sf, update=put_sf_config, auto_stop=True)
print(f"  Created: Write to Snowflake ({put_sf.id})")

# ---------------------------------------------------------------------------
# Step 5: Create Connections
# ---------------------------------------------------------------------------
print("\n--- Creating connections ---")

# ExecuteSQLRecord → UpdateRecord (Standardize Dates)
nipyapi.canvas.create_connection(exec_sql, update_rec, ['success'])
print("  Execute Oracle Query --[success]--> Standardize Dates")

# UpdateRecord → QueryRecord (Decode State & Format Phone)
nipyapi.canvas.create_connection(update_rec, query_rec, ['success'])
print("  Standardize Dates --[success]--> Decode State & Format Phone")

# QueryRecord → PutSnowpipeStreaming (Write to Snowflake)
# QueryRecord outputs to a relationship named after the dynamic property ('transformed')
nipyapi.canvas.create_connection(query_rec, put_sf, ['transformed'])
print("  Decode State & Format Phone --[transformed]--> Write to Snowflake")

# ---------------------------------------------------------------------------
# Step 6: Auto-terminate unused relationships
# ---------------------------------------------------------------------------
print("\n--- Auto-terminating unused relationships ---")

# ExecuteSQLRecord: auto-terminate 'failure'
exec_sql = nipyapi.canvas.get_processor(exec_sql.id, identifier_type='id')
config = nipyapi.nifi.ProcessorConfigDTO(
    auto_terminated_relationships=['failure']
)
nipyapi.canvas.update_processor(exec_sql, update=config, auto_stop=True)

# UpdateRecord: auto-terminate 'failure'
update_rec = nipyapi.canvas.get_processor(update_rec.id, identifier_type='id')
config = nipyapi.nifi.ProcessorConfigDTO(
    auto_terminated_relationships=['failure']
)
nipyapi.canvas.update_processor(update_rec, update=config, auto_stop=True)

# QueryRecord: auto-terminate 'failure' and 'original'
query_rec = nipyapi.canvas.get_processor(query_rec.id, identifier_type='id')
config = nipyapi.nifi.ProcessorConfigDTO(
    auto_terminated_relationships=['failure', 'original']
)
nipyapi.canvas.update_processor(query_rec, update=config, auto_stop=True)

# PutSnowpipeStreaming: auto-terminate 'success' and 'failure'
put_sf = nipyapi.canvas.get_processor(put_sf.id, identifier_type='id')
config = nipyapi.nifi.ProcessorConfigDTO(
    auto_terminated_relationships=['success', 'failure']
)
nipyapi.canvas.update_processor(put_sf, update=config, auto_stop=True)

print("  Auto-terminated: failure on all processors, original on QueryRecord")

# ---------------------------------------------------------------------------
# Done
# ---------------------------------------------------------------------------
print("\n" + "=" * 60)
print(f"Flow '{FLOW_NAME}' created successfully!")
print(f"Process Group ID: {pg.id}")
print("=" * 60)
print("\nNext steps:")
print("  1. Verify config:  nipyapi ci verify_config --process_group_id " + pg.id)
print("  2. Enable controllers: nipyapi canvas schedule_all_controllers " + pg.id + " True")
print("  3. Test with RUN_ONCE on 'Execute Oracle Query'")
print("  4. Start full flow: nipyapi ci start_flow --process_group_id " + pg.id)
print("  5. Export flow:    nipyapi ci export_flow_definition --process_group_id "
      + pg.id + " --file_path oracle_to_snowflake_flow.json")
```

### Key Design Decisions

**Why `QueryRecord` instead of chained `UpdateRecord` for state decode + phone?**

`QueryRecord` uses SQL (Apache Calcite dialect) against the in-memory record set. This
is more readable and scalable for CASE statements and string manipulation than nesting
multiple RecordPath `replaceRegex()` calls. The `FLOWFILE` keyword is the implicit table
name.

**Why an explicit Avro schema on the writer?**

Without `logicalType: date` annotations, Snowflake will create DATE columns as VARCHAR
when the schema is inferred. The explicit schema ensures `ORDER_DATE` and `PAYMENT_DATE`
are typed correctly as Snowflake DATE columns.

**Why CRON instead of Timer?**

CRON scheduling (`0 0 22 ? * MON-FRI`) ensures the query runs exactly once at 10 PM UTC
on weeknights. Timer-driven scheduling would run continuously at an interval, which is
not appropriate for a nightly batch job.

### Customizing the Query

Replace the `ORACLE_QUERY` variable with your actual Oracle query. The dummy query joins:

| Table | Alias | Purpose |
|-------|-------|---------|
| `SALES.CUSTOMERS` | `c` | Customer name and phone |
| `SALES.ORDERS` | `o` | Order header with date |
| `SALES.ORDER_ITEMS` | `oi` | Line items with quantity/price |
| `SALES.PRODUCTS` | `p` | Product name and category |
| `SALES.ADDRESSES` | `a` | Billing address with state code |
| `SALES.PAYMENTS` | `pay` | Payment details |

The `WHERE o.ORDER_DATE >= TRUNC(SYSDATE) - 1` clause limits to orders from the
previous day, appropriate for a nightly incremental load.

---

## 9. Verify & Start

### Step 1: Verify Configuration

```bash
nipyapi ci verify_config --process_group_id "<pg-id>"
```

All components should report `SUCCESSFUL`. Common failures:

| Failure | Resolution |
|---------|------------|
| "Property X is required" | Missing parameter value — check parameter context |
| "Asset not found" | ojdbc8.jar not uploaded — see Section 7 |
| "Controller Service is disabled" | Enable controllers first (Step 2) |

### Step 2: Enable Controller Services

```bash
nipyapi canvas schedule_all_controllers "<pg-id>" True
```

Verify they enabled:

```bash
nipyapi canvas list_all_controllers --pg_id "<pg-id>"
```

All controllers should show state `ENABLED`.

### Step 3: Test with RUN_ONCE

Before starting the full CRON schedule, test the flow by running each processor once:

```python
import nipyapi
nipyapi.profiles.switch('oracle_etl')

# Run the source processor once (generates one batch of records)
exec_sql = nipyapi.canvas.get_processor("Execute Oracle Query")
nipyapi.canvas.schedule_processor(exec_sql, "RUN_ONCE")

# Check for errors
import time
time.sleep(5)
bulletins = nipyapi.bulletins.get_bulletin_board(pg_id="<pg-id>")
for b in bulletins:
    print(f"[{b.level}] {b.source_name}: {b.message}")
```

If no errors, run the next processors in sequence:

```python
# Run UpdateRecord
update_rec = nipyapi.canvas.get_processor("Standardize Dates")
nipyapi.canvas.schedule_processor(update_rec, "RUN_ONCE")

# Run QueryRecord
query_rec = nipyapi.canvas.get_processor("Decode State & Format Phone")
nipyapi.canvas.schedule_processor(query_rec, "RUN_ONCE")

# Run PutSnowpipeStreaming
put_sf = nipyapi.canvas.get_processor("Write to Snowflake")
nipyapi.canvas.schedule_processor(put_sf, "RUN_ONCE")
```

### Step 4: Verify Data in Snowflake

```sql
SELECT * FROM DEMO_DB.ETL.ORACLE_ORDERS_STAGING LIMIT 10;
```

Check that:
- `ORDER_DATE` and `PAYMENT_DATE` are in `yyyy-MM-dd` format
- `STATE_NAME` shows full names (e.g., "Illinois" instead of "IL")
- `PHONE_FORMATTED` shows `(XXX) XXX-XXXX` format

### Step 5: Start the Full Flow

```bash
nipyapi ci start_flow --process_group_id "<pg-id>"
```

### Step 6: Verify Status

```bash
nipyapi ci get_status --process_group_id "<pg-id>"
```

Healthy indicators:
- `running_processors` > 0
- `invalid_processors` = 0
- `bulletin_errors` = 0

The flow will now run automatically at 10 PM UTC every weeknight.

---

## 10. Export as Importable Flow

You can export this flow as a JSON file and import it into another Openflow environment.

### Export

```bash
nipyapi --profile oracle_etl ci export_flow_definition \
  --process_group_id "<pg-id>" \
  --file_path oracle_to_snowflake_flow.json
```

### What is Included

| Included | Not Included |
|----------|-------------|
| Processor definitions and properties | Parameter context **values** |
| Controller service definitions | Sensitive parameter values (passwords, keys) |
| Connections and relationships | Binary assets (ojdbc8.jar) |
| Scheduling configuration | Parameter context **definitions** (only name reference) |
| Auto-terminated relationships | |

### Import into Another Environment

```bash
nipyapi --profile <target-profile> ci import_flow_definition \
  --file_path oracle_to_snowflake_flow.json
```

### Post-Import Checklist

After importing, you must configure the environment-specific items:

- [ ] **Create parameter context** named `"Oracle Custom Flow Parameters"` with all
      required parameters (see Section 7, Step 1)
- [ ] **Upload ojdbc8.jar** as an asset to the parameter context (see Section 7, Step 2)
- [ ] **Set sensitive values** (Oracle password, Snowflake private key if BYOC)
- [ ] **Bind parameter context** to the imported process group
- [ ] **Verify configuration:** `nipyapi ci verify_config --process_group_id "<pg-id>"`
- [ ] **Enable controllers:** `nipyapi canvas schedule_all_controllers "<pg-id>" True`
- [ ] **Test with RUN_ONCE** before starting the CRON schedule
- [ ] **Start flow:** `nipyapi ci start_flow --process_group_id "<pg-id>"`

---

## 11. Troubleshooting

### Oracle Connection Errors

| Error | Cause | Resolution |
|-------|-------|------------|
| `UnknownHostException` | Oracle host not in Network Rule (SPCS) | Add host to EAI network rule (Section 4) |
| `SocketTimeoutException` | Port blocked or wrong | Verify port in Network Rule includes `:1521` |
| `ORA-01017: invalid username/password` | Wrong credentials | Check `oracle.username` and `oracle.password` parameters |
| `ClassNotFoundException: oracle.jdbc.OracleDriver` | JDBC driver not uploaded | Upload ojdbc8.jar (Section 7) |
| `No suitable driver found` | Driver class mismatch | Verify `oracle.driver.class` = `oracle.jdbc.OracleDriver` |

### Date Transformation Errors

| Error | Cause | Resolution |
|-------|-------|------------|
| FlowFiles routing to `failure` on UpdateRecord | Date format mismatch | Adjust the `toDate()` format pattern to match your Oracle date format. Common: `"dd-MMM-yy"`, `"yyyy-MM-dd HH:mm:ss"`, `"MM/dd/yyyy"` |
| Dates show as VARCHAR in Snowflake | Missing logicalType in Avro schema | Verify the writer uses the explicit schema with `"logicalType": "date"` |

### Snowflake Write Errors

| Error | Cause | Resolution |
|-------|-------|------------|
| `Insufficient privileges` | Role lacks grants | Run the GRANT statements from Section 6 |
| `Table does not exist` | Table not created | Run the CREATE TABLE from Section 6 |
| `Authentication failed` | Wrong auth strategy | SPCS: use `SNOWFLAKE_SESSION_TOKEN`; BYOC: use `KEY_PAIR` |

### General Debugging

**Check bulletins for error messages:**

```bash
nipyapi --profile oracle_etl bulletins get_bulletin_board --pg_id "<pg-id>"
```

**Inspect queued FlowFiles between processors:**

```python
import nipyapi
nipyapi.profiles.switch('oracle_etl')

# List connections in the process group
connections = nipyapi.canvas.list_all_connections("<pg-id>")
for c in connections:
    print(f"{c.component.source.name} → {c.component.destination.name}: "
          f"{c.status.aggregate_snapshot.flow_files_queued} queued")

# Peek at FlowFile content in a specific connection
flowfiles = nipyapi.canvas.peek_flowfiles(connections[0], limit=1)
if flowfiles:
    content = nipyapi.canvas.get_flowfile_content(connections[0], flowfiles[0].uuid)
    print(content[:500])
```

**Use funnels for debugging during development:**

Instead of auto-terminating the `failure` relationship, connect it to a Funnel so you
can inspect failed FlowFiles:

```python
funnel = nipyapi.canvas.create_funnel("<pg-id>", position=layout.right_of(processor))
nipyapi.canvas.create_connection(processor, funnel, ['failure'])
```

---

## Summary

You have built a complete Oracle-to-Snowflake custom flow in Openflow that:

1. Connects to Oracle via JDBC using the ojdbc8 driver
2. Executes a 6-table join query on a nightly CRON schedule (10 PM UTC weeknights)
3. Standardizes date fields to ISO format (`yyyy-MM-dd`)
4. Decodes state codes (IL → Illinois, TX → Texas, OH → Ohio, IN → Indiana)
5. Normalizes phone numbers to `(XXX) XXX-XXXX` format
6. Writes the transformed data to a Snowflake staging table via Snowpipe Streaming
7. Can be exported as JSON and imported into other Openflow environments
