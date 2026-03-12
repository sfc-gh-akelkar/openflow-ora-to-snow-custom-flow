# Quickstart: Oracle to Snowflake Custom Flow in Openflow

Build a custom Openflow flow that reads data from an Oracle database via JDBC, applies
transformations (date standardization, state code decode, phone normalization), and loads
it into a Snowflake table on a nightly schedule — all through the Openflow UI.

---

## Table of Contents

1. [Overview](#1-overview)
2. [Install Tooling](#2-install-tooling)
3. [Create Deployment & Runtime (Control Plane UI)](#3-create-deployment--runtime-control-plane-ui)
4. [Network Access (SPCS Only)](#4-network-access-spcs-only)
5. [Open the NiFi Canvas](#5-open-the-nifi-canvas)
6. [Snowflake Destination Setup](#6-snowflake-destination-setup)
7. [Create Parameter Context & Upload JDBC Driver](#7-create-parameter-context--upload-jdbc-driver)
8. [Build the Flow (UI Walkthrough)](#8-build-the-flow-ui-walkthrough)
9. [Test & Start](#9-test--start)
10. [Export & Import the Flow](#10-export--import-the-flow)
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

### Components Used

| Component | Type | Purpose |
|-----------|------|---------|
| `ExecuteSQLRecord` | Processor | Query Oracle via JDBC on CRON schedule |
| `UpdateRecord` | Processor | Standardize date fields via RecordPath |
| `QueryRecord` | Processor | Decode state codes + normalize phones via SQL |
| `PutSnowpipeStreaming` | Processor | Write to Snowflake table |
| `DBCPConnectionPool` | Controller Service | Oracle JDBC connection (ojdbc8 driver) |
| `JsonTreeReader` | Controller Service | Read JSON records |
| `JsonRecordSetWriter` | Controller Service | Write JSON records with explicit Avro schema |
| `SnowflakeConnectionService` | Controller Service | Snowflake destination authentication |

### Prerequisites

- [ ] Snowflake account with ACCOUNTADMIN or equivalent role
- [ ] Oracle database accessible over the network (host, port, service name)
- [ ] Oracle JDBC driver (`ojdbc8.jar`) downloaded from Oracle
- [ ] Openflow enabled in your Snowflake account

---

## 2. Install Tooling

The only CLI tool needed is `snow` (Snowflake CLI) for running SQL commands. All flow
authoring is done in the Openflow UI.

### Install Snowflake CLI

```bash
# Install uv (Python package manager) if not already installed
curl -LsSf https://astral.sh/uv/install.sh | sh

# Install Snowflake CLI
uv tool install snowflake-cli
```

### Configure Snowflake Connection

```bash
snow connection add
```

Follow the prompts to enter your account identifier, username, and authentication details.

### Verify

```bash
snow --version
```

> **Note on nipyapi:** The JDBC driver upload (Section 7) requires a single CLI command
> via `nipyapi`. If you need it, install with: `uv tool install "nipyapi[cli]>=1.2.0"`.
> Everything else is done through the UI.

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

Your runtime role will look like `RUNTIMEROLE_<service_name>`. Grant USAGE:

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

## 5. Open the NiFi Canvas

Once your runtime is running, open the NiFi canvas where you will build the flow.

1. In the **Openflow Control Plane**, find your runtime
2. Click on the runtime name to open it
3. The **NiFi canvas** opens in a new tab — this is your flow authoring workspace

You should see a blank canvas with:
- A **Components Toolbar** at the top (icons for Processor, Input Port, Output Port,
  Process Group, etc.)
- An **Operate Palette** on the left
- A **Navigate Palette** in the bottom-left corner

---

## 6. Snowflake Destination Setup

Run these SQL commands to create the target table and role.

### Create Target Database, Schema, and Table

```sql
CREATE DATABASE IF NOT EXISTS DEMO_DB;
CREATE SCHEMA IF NOT EXISTS DEMO_DB.ETL;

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
CREATE ROLE IF NOT EXISTS OPENFLOW_CUSTOM_ROLE;

GRANT USAGE ON DATABASE DEMO_DB TO ROLE OPENFLOW_CUSTOM_ROLE;
GRANT USAGE ON SCHEMA DEMO_DB.ETL TO ROLE OPENFLOW_CUSTOM_ROLE;
GRANT CREATE TABLE ON SCHEMA DEMO_DB.ETL TO ROLE OPENFLOW_CUSTOM_ROLE;
GRANT INSERT ON TABLE DEMO_DB.ETL.ORACLE_ORDERS_STAGING TO ROLE OPENFLOW_CUSTOM_ROLE;
GRANT USAGE, OPERATE ON WAREHOUSE <YOUR_WAREHOUSE> TO ROLE OPENFLOW_CUSTOM_ROLE;
```

### Snowflake Authentication

**SPCS deployments:** Authentication is automatic via session token. You will configure
the Snowflake Authentication Strategy as `SNOWFLAKE_SESSION_TOKEN` in Section 8.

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
3. You will upload the private key as a parameter asset in Section 7

---

## 7. Create Parameter Context & Upload JDBC Driver

Parameter contexts externalize configuration values so they can be changed without
editing individual processors. You reference parameters with `#{parameter_name}` syntax.

### Step 1: Create Parameter Context (UI)

1. In the NiFi canvas, click the **hamburger menu** (≡) in the top-right corner
2. Select **"Parameter Contexts"**
3. Click the **"+"** button to create a new parameter context
4. Name it: `Oracle Custom Flow Parameters`
5. In the **Parameters** tab, click **"+"** to add each parameter:

| Name | Value | Sensitive? |
|------|-------|------------|
| `oracle.connection.url` | `jdbc:oracle:thin:@//<YOUR_HOST>:1521/<YOUR_SERVICE>` | No |
| `oracle.username` | `<YOUR_USERNAME>` | No |
| `oracle.password` | `<YOUR_PASSWORD>` | **Yes** |
| `oracle.driver.class` | `oracle.jdbc.OracleDriver` | No |
| `sf.database` | `DEMO_DB` | No |
| `sf.schema` | `ETL` | No |
| `sf.table` | `ORACLE_ORDERS_STAGING` | No |
| `sf.role` | `OPENFLOW_CUSTOM_ROLE` | No |

6. Click **Apply** to save

### Step 2: Upload the Oracle JDBC Driver

The `ojdbc8.jar` file must be uploaded as an asset to the parameter context so the
JDBC connection pool can reference it.

> **Where to get ojdbc8.jar:** Download from
> [Oracle's JDBC driver page](https://www.oracle.com/database/technologies/appdev/jdbc-downloads.html).
> Use the version matching your Oracle database version (19c, 21c, or 23c).

Upload the driver using the nipyapi CLI (this is the one step that requires CLI):

First, find your parameter context ID. In the NiFi canvas hamburger menu > Parameter
Contexts, note the ID shown for `Oracle Custom Flow Parameters`.

```bash
nipyapi ci upload_asset \
  --url "file:///path/to/ojdbc8.jar" \
  --context_id "<parameter-context-id>" \
  --param_name "Oracle JDBC Driver"
```

Replace `/path/to/ojdbc8.jar` with the actual path to your downloaded driver.

### Step 3: Verify

In the Parameter Contexts dialog, click on `Oracle Custom Flow Parameters`. You should
see `Oracle JDBC Driver` listed as a parameter with the asset icon.

---

## 8. Build the Flow (UI Walkthrough)

This section walks you through building the entire flow by dragging, connecting, and
configuring components on the NiFi canvas.

### 8a. Create a Process Group

1. From the **Components Toolbar** at the top of the canvas, drag the **Process Group**
   icon (rectangle with arrows) onto the canvas
2. In the dialog, enter the name: `Oracle to Snowflake - Nightly ETL`
3. Click **Add**
4. **Double-click** the process group to enter it — you are now inside the group's canvas

### 8b. Assign the Parameter Context

1. Right-click on the empty canvas background inside the process group
2. Select **"Configure"** (or click the gear icon in the Operate palette)
3. In the **General** tab, find **"Parameter Context"**
4. Select `Oracle Custom Flow Parameters` from the dropdown
5. Click **Apply**

### 8c. Create Controller Services

Right-click on the canvas background > **"Configure"** > go to the **"Controller Services"** tab.

#### Controller Service 1: Oracle JDBC Connection Pool

1. Click the **"+"** button
2. In the filter box, type `DBCPConnectionPool`
3. Select **DBCPConnectionPool** (not HikariCPConnectionPool) and click **Add**
4. Click the **pencil icon** (Edit) on the new service
5. In the **Settings** tab, set the name to: `Oracle JDBC Connection Pool`
6. Go to the **Properties** tab and set:

| Property | Value |
|----------|-------|
| Database Connection URL | `#{oracle.connection.url}` |
| Database Driver Class Name | `#{oracle.driver.class}` |
| Database User | `#{oracle.username}` |
| Password | `#{oracle.password}` |
| Database Driver Location(s) | `#{Oracle JDBC Driver}` |

7. Click **Apply**

#### Controller Service 2: JSON Reader

1. Click **"+"**
2. Search for `JsonTreeReader`, select it, click **Add**
3. Click the pencil to edit, rename to `JSON Reader`
4. Default properties are fine — click **Apply**

#### Controller Service 3: JSON Writer (with Avro Schema)

1. Click **"+"**
2. Search for `JsonRecordSetWriter`, select it, click **Add**
3. Click the pencil to edit, rename to `JSON Writer`
4. Go to the **Properties** tab and set:

| Property | Value |
|----------|-------|
| Schema Access Strategy | `Use 'Schema Text' Property` |
| Schema Text | *(paste the Avro schema below)* |

**Avro Schema** (paste this into the Schema Text field):

```json
{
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
}
```

> **Why an explicit Avro schema?** Without `logicalType: date` annotations, Snowflake
> will create DATE columns as VARCHAR when the schema is inferred. The explicit schema
> ensures `ORDER_DATE` and `PAYMENT_DATE` are typed correctly as Snowflake DATE columns.

5. Click **Apply**

#### Controller Service 4: Snowflake Connection

1. Click **"+"**
2. Search for `SnowflakeConnectionService`, select it, click **Add**
3. Click the pencil to edit, rename to `Snowflake Connection`
4. Go to the **Properties** tab and set:

| Property | Value |
|----------|-------|
| Snowflake Authentication Strategy | `SNOWFLAKE_SESSION_TOKEN` *(SPCS)* or `KEY_PAIR` *(BYOC)* |
| Destination Database | `#{sf.database}` |
| Snowflake Role | `#{sf.role}` |

> For **BYOC**: also set Account Identifier, Username, and Private Key (uploaded as
> a parameter asset, similar to the JDBC driver).

5. Click **Apply**

#### Enable All Controller Services

1. For each controller service, click the **lightning bolt** icon (Enable)
2. In the Enable dialog, select **"Service and referencing components"**
3. Click **Enable**
4. Verify all four services show state **"Enabled"** (green checkmark)

### 8d. Add Processor: Execute Oracle Query

1. From the **Components Toolbar**, drag the **Processor** icon onto the canvas
2. In the filter box, type `ExecuteSQLRecord`
3. Select **ExecuteSQLRecord** and click **Add**
4. Right-click the processor > **Configure**

**Settings tab:**
- Name: `Execute Oracle Query`

**Scheduling tab:**
- Scheduling Strategy: **CRON Driven**
- CRON Schedule: `0 0 22 ? * MON-FRI`

> This means: at second 0, minute 0, hour 22 (10 PM), any day of month, any month,
> Monday through Friday. NiFi uses a 6-field CRON format (seconds included).

**Properties tab:**

| Property | Value |
|----------|-------|
| Database Connection Pooling Service | `Oracle JDBC Connection Pool` |
| SQL select query | *(paste the Oracle query below)* |
| Record Writer | `JSON Writer` |

**Oracle Query** (paste into SQL select query):

```sql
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
```

> This dummy query joins 6 tables: CUSTOMERS, ORDERS, ORDER_ITEMS, PRODUCTS, ADDRESSES,
> and PAYMENTS. The WHERE clause limits to orders from the previous day, appropriate for
> a nightly incremental load. Replace with your actual query.

**Relationships tab (Settings tab):**
- Check **"failure"** under Auto-Terminated Relationships

Click **Apply**.

### 8e. Add Processor: Standardize Dates

1. Drag another **Processor** onto the canvas, below the first one
2. Search for `UpdateRecord`, select it, click **Add**
3. Right-click > **Configure**

**Settings tab:**
- Name: `Standardize Dates`
- Auto-Terminated Relationships: check **"failure"**

**Properties tab:**

| Property | Value |
|----------|-------|
| Record Reader | `JSON Reader` |
| Record Writer | `JSON Writer` |
| Replacement Value Strategy | `Record Path Value` |

Now add the date transformation rules as **custom properties**:

4. Click the **"+"** button in the Properties tab to add a new property
5. Property Name: `/ORDER_DATE`
6. Property Value: `format(toDate(/ORDER_DATE, "dd-MMM-yy"), 'yyyy-MM-dd')`
7. Click **OK**
8. Click **"+"** again:
   - Property Name: `/PAYMENT_DATE`
   - Property Value: `format(toDate(/PAYMENT_DATE, "dd-MMM-yy"), 'yyyy-MM-dd')`
9. Click **OK**, then **Apply**

> **What this does:** For each record, `toDate()` parses the Oracle date string
> (e.g., `"15-Jan-25"`) using the `dd-MMM-yy` format, and `format()` outputs it
> as `yyyy-MM-dd` (e.g., `"2025-01-15"`). Adjust the input format if your Oracle
> dates use a different pattern.

### 8f. Add Processor: Decode State & Format Phone

1. Drag another **Processor** onto the canvas, below "Standardize Dates"
2. Search for `QueryRecord`, select it, click **Add**
3. Right-click > **Configure**

**Settings tab:**
- Name: `Decode State & Format Phone`
- Auto-Terminated Relationships: check **"failure"** and **"original"**

**Properties tab:**

| Property | Value |
|----------|-------|
| Record Reader | `JSON Reader` |
| Record Writer | `JSON Writer` |

Now add the transform SQL as a custom property:

4. Click the **"+"** button to add a new property
5. Property Name: `transformed`
6. Property Value: *(paste the SQL below)*

```sql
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
```

7. Click **OK**, then **Apply**

> **How QueryRecord works:** It runs SQL (Apache Calcite dialect) against the in-memory
> record set. The keyword `FLOWFILE` is the implicit table name. Each dynamic property
> (here named `transformed`) becomes an output relationship carrying the query results.
> The `CASE` statement decodes state codes to full names, and the phone normalization
> strips non-digits and reformats as `(XXX) XXX-XXXX`.

### 8g. Add Processor: Write to Snowflake

1. Drag another **Processor** onto the canvas, below "Decode State & Format Phone"
2. Search for `PutSnowpipeStreaming`, select it, click **Add**
3. Right-click > **Configure**

**Settings tab:**
- Name: `Write to Snowflake`
- Auto-Terminated Relationships: check **"success"** and **"failure"**

**Properties tab:**

| Property | Value |
|----------|-------|
| Snowflake Connection Service | `Snowflake Connection` |
| Database | `#{sf.database}` |
| Schema | `#{sf.schema}` |
| Table | `#{sf.table}` |
| Record Reader | `JSON Reader` |

Click **Apply**.

### 8h. Draw Connections

Now connect the processors in sequence by hovering over the source processor until you
see the connection arrow icon, then dragging it to the destination processor.

**Connection 1: Execute Oracle Query → Standardize Dates**

1. Hover over **Execute Oracle Query** until you see the arrow icon
2. Click and drag the arrow to **Standardize Dates**
3. In the connection dialog, check the **"success"** relationship
4. Click **Add**

**Connection 2: Standardize Dates → Decode State & Format Phone**

1. Hover over **Standardize Dates**, drag to **Decode State & Format Phone**
2. Check **"success"**
3. Click **Add**

**Connection 3: Decode State & Format Phone → Write to Snowflake**

1. Hover over **Decode State & Format Phone**, drag to **Write to Snowflake**
2. Check **"transformed"** (this is the dynamic property name from Step 8f)
3. Click **Add**

Your canvas should now show four processors connected in a vertical chain:

```
Execute Oracle Query
        │ success
        ▼
Standardize Dates
        │ success
        ▼
Decode State & Format Phone
        │ transformed
        ▼
Write to Snowflake
```

All processors should now show a **stop icon** (red square) instead of a warning
triangle, indicating they are valid and ready to run.

---

## 9. Test & Start

### Step 1: Test Processor by Processor

Test each processor individually before starting the full flow.

**Test the source processor:**

1. Right-click **Execute Oracle Query** > **Start**
2. Wait a few seconds for it to execute once
3. Right-click **Execute Oracle Query** > **Stop**
4. Check the connection queue between "Execute Oracle Query" and "Standardize Dates" —
   you should see FlowFiles queued (hover over the connection to see the count)
5. If there are errors, check the **bulletin icon** (red triangle) on the processor —
   hover over it to read the error message

**Test the date transform:**

1. Right-click **Standardize Dates** > **Start**
2. Wait for FlowFiles to process (queue count moves from first connection to second)
3. Right-click **Standardize Dates** > **Stop**

**Inspect the data (optional):**

1. Right-click the connection between "Standardize Dates" and "Decode State & Format Phone"
2. Select **"List queue"**
3. Click the **eye icon** on a FlowFile to view its content
4. Verify that `ORDER_DATE` and `PAYMENT_DATE` are in `yyyy-MM-dd` format

**Test the state/phone transform:**

1. Right-click **Decode State & Format Phone** > **Start**, wait, then **Stop**
2. Inspect the queue to verify `STATE_NAME` and `PHONE_FORMATTED` fields exist

**Test the Snowflake write:**

1. Right-click **Write to Snowflake** > **Start**, wait, then **Stop**
2. Verify data in Snowflake:

```sql
SELECT * FROM DEMO_DB.ETL.ORACLE_ORDERS_STAGING LIMIT 10;
```

Check that:
- `ORDER_DATE` and `PAYMENT_DATE` are in `yyyy-MM-dd` format
- `STATE_NAME` shows full names (e.g., "Illinois" instead of "IL")
- `PHONE_FORMATTED` shows `(XXX) XXX-XXXX` format

### Step 2: Start the Full Flow

Once testing passes:

1. Navigate up to the **parent canvas** (click the breadcrumb at the bottom of the screen)
2. Right-click the **process group** `Oracle to Snowflake - Nightly ETL`
3. Select **Start**

All processors inside the group will start. The `ExecuteSQLRecord` processor will wait
for the next CRON trigger (10 PM UTC on a weeknight) before executing.

### Step 3: Monitor

- **Bulletin board:** Hamburger menu (≡) > **"Bulletin Board"** to see errors/warnings
- **Processor stats:** Hover over any processor to see throughput, FlowFiles in/out,
  and error counts
- **Queue depth:** Hover over connections to see queued FlowFile counts — a healthy flow
  should have zero queued between runs

---

## 10. Export & Import the Flow

### Export

1. Navigate to the **parent canvas** (so you can see the process group)
2. Right-click the process group **Oracle to Snowflake - Nightly ETL**
3. Select **"Download flow definition"**
   - Choose **"with external services"** if your controller services reference anything
     outside the process group
   - Choose **"without external services"** if everything is self-contained (this is the
     typical case)
4. A JSON file is downloaded to your computer

### What is Included in the Export

| Included | Not Included |
|----------|-------------|
| Processor definitions and properties | Parameter context **values** |
| Controller service definitions | Sensitive parameter values (passwords, keys) |
| Connections and relationships | Binary assets (ojdbc8.jar) |
| Scheduling configuration (CRON) | Parameter context **definitions** (only name reference) |
| Auto-terminated relationships | |

### Import into Another Environment

1. In the target NiFi canvas, drag the **Process Group** icon from the toolbar
2. In the "Create Process Group" dialog, click the **upload icon** (looks like two
   boxes with an up-arrow) to the right of the Name field
3. In the file chooser, select the downloaded JSON file
4. The name will auto-populate from the file — modify if desired
5. Click **Add**

### Post-Import Checklist

After importing, configure the environment-specific items:

- [ ] **Create parameter context** named `Oracle Custom Flow Parameters` with all
      required parameters (see Section 7, Step 1)
- [ ] **Upload ojdbc8.jar** as an asset to the parameter context (see Section 7, Step 2)
- [ ] **Set sensitive values** (Oracle password, Snowflake private key if BYOC)
- [ ] **Assign parameter context** to the imported process group (Section 8b)
- [ ] **Enable all controller services** (Section 8c)
- [ ] **Test processor by processor** before starting the full CRON schedule (Section 9)

---

## 11. Troubleshooting

### Reading Error Messages

- **Bulletin icons:** A red triangle on a processor indicates an error. Hover over it
  to read the message.
- **Bulletin board:** Hamburger menu (≡) > **"Bulletin Board"** shows all recent
  errors and warnings across the flow.
- **Queue inspection:** Right-click a connection > **"List queue"** > click the eye
  icon on a FlowFile to view its content and attributes.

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
| Dates show as VARCHAR in Snowflake | Missing logicalType in Avro schema | Verify the JSON Writer uses the explicit schema with `"logicalType": "date"` (Section 8c) |

### Snowflake Write Errors

| Error | Cause | Resolution |
|-------|-------|------------|
| `Insufficient privileges` | Role lacks grants | Run the GRANT statements from Section 6 |
| `Table does not exist` | Table not created | Run the CREATE TABLE from Section 6 |
| `Authentication failed` | Wrong auth strategy | SPCS: use `SNOWFLAKE_SESSION_TOKEN`; BYOC: use `KEY_PAIR` |

### QueryRecord Errors

| Error | Cause | Resolution |
|-------|-------|------------|
| `Column 'X' not found` | Upstream field name mismatch | Check that UpdateRecord output includes the expected column names |
| All FlowFiles route to `original` | SQL query returned no rows | Check your `transformed` SQL — the property name must match the output relationship name |

### General Tips

- **FlowFiles stuck in queue:** The downstream processor may be stopped or invalid.
  Check for warning triangles and start the processor.
- **Processor shows warning triangle:** Right-click > Configure and look for red
  validation errors on properties.
- **CRON not firing:** Verify the CRON expression is `0 0 22 ? * MON-FRI` (6 fields,
  seconds included). Check that the processor is started and the current time matches
  the schedule.

---

## Summary

You have built a complete Oracle-to-Snowflake custom flow in Openflow using the NiFi
canvas UI:

1. **Connects** to Oracle via JDBC using the ojdbc8 driver
2. **Executes** a 6-table join query on a nightly CRON schedule (10 PM UTC weeknights)
3. **Standardizes** date fields to ISO format (`yyyy-MM-dd`)
4. **Decodes** state codes (IL → Illinois, TX → Texas, OH → Ohio, IN → Indiana)
5. **Normalizes** phone numbers to `(XXX) XXX-XXXX` format
6. **Writes** the transformed data to a Snowflake staging table via Snowpipe Streaming
7. **Exports** as a JSON flow definition for reuse in other environments
