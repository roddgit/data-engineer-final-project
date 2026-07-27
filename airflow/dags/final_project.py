from airflow.decorators import dag, task
from datetime import datetime
import os
import pandas as pd
import logging

logger = logging.getLogger("airflow.task")

@dag(
    schedule_interval="@hourly",
    start_date=datetime(2025, 7, 1),
    catchup=False,
    tags=["final_project"],
)
def final_project():

    # 1. Get Source Path Phase - Returns a clean list of path strings
    @task
    def get_table_paths():
        from glob import glob
        base_path = "data/raw/achsyrd"
        return glob(f"{base_path}/*")

    # 2. EXTRACT & STAGE Phase: Accept the plain path string directly
    @task(task_id="extract_and_stage")
    def extract_and_stage(folder_path: str):
        from glob import glob
        
        # Derive the table name from the string folder path directly
        t_name = folder_path.split("/")[-1]
        staging_path = f"/tmp/staging_{t_name}.parquet"
        
        logger.info(f"Extracting CSVs and staging Parquet for table: '{t_name}' from {folder_path}")
        
        file_paths = glob(folder_path + "/*.csv")
        df_list = []
        for file_path in file_paths:
            df_temp = pd.read_csv(file_path)
            df_temp["file_path"] = file_path
            df_temp["extract_at"] = datetime.now() 
            df_list.append(df_temp)
        
        if not df_list:
            logger.warning(f"No CSV data found in path: {folder_path}.")
            return None
            
        df = pd.concat(df_list, ignore_index=True)
        
        if "unit_price" in df.columns:
            logger.info("Cleaning 'unit_price' column types for Parquet serialization.")
            df["unit_price"] = (
                df["unit_price"]
                .astype(str)
                .str.replace('"', '', regex=False)
                .str.replace(',', '.', regex=False)
            )
            if t_name == "products":
                df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce").round().astype("Int64")
            else:
                df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
            
        df.to_parquet(staging_path, index=False)
        logger.info(f"Staged data safely to disk at: {staging_path}")
        
        return {"staging_path": staging_path, "table_name": t_name}

    # 3. LOAD Phase: Read the incremental parquet batch and append to Postgres (bronze schema)
    @task(task_id="load_to_postgres")
    def load_to_postgres(stage_info: dict):
        if not stage_info:
            return None
            
        staging_path = stage_info["staging_path"]
        raw_table_name = stage_info["table_name"]
        t_name = f"fp_{raw_table_name}"
        
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        
        df = pd.read_parquet(staging_path)
        postgres_hook = PostgresHook("postgres_dwh").get_sqlalchemy_engine()

        logger.info(f"Appending incremental batch to Postgres schema: 'bronze', table: '{t_name}'")

        with postgres_hook.connect() as conn:
            df.to_sql(
                name      = t_name,
                con       = conn,
                schema    = "bronze",
                if_exists = "append", 
                index     = False,
            )
            
        if os.path.exists(staging_path):
            os.remove(staging_path)
            logger.info(f"Cleaned up staging local parquet file from disk: {staging_path}")
        
        return None


    # 4. Cleanse Data Phase: Copies first, then cleans up target silver schema
    @task(task_id="cleanse_data")
    def cleanse_data():
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from sqlalchemy import text  # Imported to fix string sequence error
        
        postgres_hook = PostgresHook("postgres_dwh")
        engine = postgres_hook.get_sqlalchemy_engine()

        # Find all target tables in the bronze schema starting with the "fp_" prefix layout
        find_tables_sql = """
            SELECT table_name 
            FROM information_schema.tables 
            WHERE table_schema = 'bronze' 
              AND table_name LIKE 'fp_%';
        """
        with engine.connect() as conn:
            # Wrapped sql string query using text() to satisfy SQLAlchemy 2.0 structure syntax
            result = conn.execute(text(find_tables_sql))
            tables = [row[0] for row in result.fetchall()]

        logger.info(f"Discovered tables for silver migration and cleansing: {tables}")

        for t_name in tables:
            
            logger.info(f"Refreshing silver.{t_name} from bronze.{t_name}")
            
            # Ensure schema and table exist first
            create_sql = f"""
                CREATE SCHEMA IF NOT EXISTS silver;
                CREATE TABLE IF NOT EXISTS silver.{t_name} (LIKE bronze.{t_name} INCLUDING ALL);
            """
            postgres_hook.run(create_sql)

            truncate_sql = f"TRUNCATE TABLE silver.{t_name};"
            postgres_hook.run(truncate_sql)
            logger.info(f"[CLEANSE] Truncated silver.{t_name} before copy")
    
            # --- STEP 1: Copy from Bronze to Silver schema first ---
            logger.info(f"Incrementally copying rows from bronze.{t_name} into silver.{t_name}")
            
            copy_sql = f"""
                CREATE SCHEMA IF NOT EXISTS silver;
                CREATE TABLE IF NOT EXISTS silver.{t_name} (LIKE bronze.{t_name} INCLUDING ALL);
                
                -- Copy only new data batches that do not exist yet in the silver layer
                INSERT INTO silver.{t_name}
                SELECT b.* 
                FROM bronze.{t_name} b;
            """
            postgres_hook.run(copy_sql)

            # Count rows after insert
            count_sql = f"SELECT COUNT(*) FROM silver.{t_name};"
            with engine.connect() as conn:
                result = conn.execute(text(count_sql))
                row_count = result.scalar()
            logger.info(f"[COPY] silver.{t_name} now contains {row_count} rows")

            # --- STEP 2: Cleanse data completely inside the Silver schema ---
            
            # --- Transformation 1: Convert fp_orders string dates to proper timestamps ---
            if t_name == "fp_orders":
                logger.info(f"Running SQL updates on silver.{t_name} for order_date formatting.")
                order_sql = f"""
                    UPDATE silver.{t_name} 
                    SET order_date = TRIM(order_date)
                    WHERE order_date IS NOT NULL;

                    UPDATE silver.{t_name} 
                    SET order_date = TO_CHAR(TO_TIMESTAMP(order_date, 'DD/MM/YYYY HH24:MI:SS'), 'YYYY-MM-DD HH24:MI:SS')
                    WHERE order_date IS NOT NULL AND order_date LIKE '__/__/____ %';
                """
                postgres_hook.run(order_sql)
                    
            # --- Transformation 2: Fill null values in fp_shipments courier column ---
            elif t_name == "fp_shipments":
                logger.info(f"Running SQL updates on silver.{t_name} for missing couriers.")
                shipment_sql = f"""
                    UPDATE silver.{t_name} 
                    SET courier = 'Unknown'
                    WHERE courier IS NULL OR TRIM(courier) = '';
                """
                postgres_hook.run(shipment_sql)
                    
            # --- Transformation 3: Match category_id dynamically via product_name string prefixes ---
            elif t_name == "fp_products":
                logger.info(f"Running SQL updates on silver.{t_name} to map category_ids.")
                product_sql = f"""
                    -- 1. Match valid category_ids based on the text prefix of the product_name
                    UPDATE silver.{t_name} p
                    SET category_id = c.category_id
                    FROM silver.fp_categories c
                    WHERE TRIM(c.category_name) = TRIM(SPLIT_PART(p.product_name, ' - ', 1))
                      AND p.category_id IS NULL;

                """
                postgres_hook.run(product_sql)
    
    # 5. Build Data mart: Create data mart table in schema gold
    @task(task_id="data_mart")
    def data_mart():
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        
        postgres_hook = PostgresHook("postgres_dwh")
        logger.info("Initializing 'gold' schema and building analytical star schema data structures.")

        gold_sql = """
            CREATE SCHEMA IF NOT EXISTS gold;

            -- Safe cleanup: Drop the central fact table first to satisfy foreign key constraints
            DROP TABLE IF EXISTS gold.fact_sales CASCADE;
            
            -- Drop dimension tables to ensure clean rebuilds with latest schema rules
            DROP TABLE IF EXISTS gold.dim_customers CASCADE;
            DROP TABLE IF EXISTS gold.dim_products CASCADE;
            DROP TABLE IF EXISTS gold.dim_stores CASCADE;
            DROP TABLE IF EXISTS gold.dim_employees CASCADE;
            DROP TABLE IF EXISTS gold.dim_date CASCADE;

            -- 1. Create Dimension: dim_customers
            CREATE TABLE gold.dim_customers (
                customer_key SERIAL PRIMARY KEY,
                customer_id TEXT UNIQUE,
                name TEXT,
                email TEXT,
                phone TEXT,
                city TEXT,
                join_date TIMESTAMP,
                segment TEXT
            );

            INSERT INTO gold.dim_customers (customer_id, name, email, phone, city, join_date, segment)
            SELECT customer_id, name, email, phone, city, join_date, segment
            FROM (
                SELECT 
                    customer_id, name, email, phone, city, 
                    CAST(join_date AS TIMESTAMP) as join_date, segment,
                    ROW_NUMBER() OVER(PARTITION BY customer_id ORDER BY extract_at DESC, join_date DESC) as rn
                FROM silver.fp_customers
                WHERE customer_id IS NOT NULL
            ) t
            WHERE t.rn = 1;

            -- 2. Create Dimension: dim_products (Denormalized Categories)
            CREATE TABLE gold.dim_products (
                product_key SERIAL PRIMARY KEY,
                product_id TEXT UNIQUE,
                product_name TEXT,
                category_id TEXT,
                category_name TEXT,
                unit_price BIGINT
            );

            INSERT INTO gold.dim_products (product_id, product_name, category_id, category_name, unit_price)
            SELECT product_id, product_name, category_id, category_name, unit_price
            FROM (
                SELECT 
                    p.product_id, p.product_name, p.category_id, 
                    COALESCE(c.category_name, 'Unknown Category') AS category_name,
                    p.unit_price,
                    ROW_NUMBER() OVER(PARTITION BY p.product_id ORDER BY p.extract_at DESC) as rn
                FROM silver.fp_products p
                LEFT JOIN silver.fp_categories c ON TRIM(p.category_id) = TRIM(c.category_id)
                WHERE p.product_id IS NOT NULL
            ) t
            WHERE t.rn = 1;

            -- 3. Create Dimension: dim_stores
            CREATE TABLE gold.dim_stores (
                store_key SERIAL PRIMARY KEY,
                store_id TEXT UNIQUE,
                store_name TEXT,
                city TEXT,
                opened_date TIMESTAMP
            );

            INSERT INTO gold.dim_stores (store_id, store_name, city, opened_date)
            SELECT store_id, store_name, city, opened_date
            FROM (
                SELECT 
                    store_id, store_name, city, CAST(opened_date AS TIMESTAMP) as opened_date,
                    ROW_NUMBER() OVER(PARTITION BY store_id ORDER BY extract_at DESC) as rn
                FROM silver.fp_stores
                WHERE store_id IS NOT NULL
            ) t
            WHERE t.rn = 1;

            -- 4. Create Dimension: dim_employees
            CREATE TABLE gold.dim_employees (
                employee_key SERIAL PRIMARY KEY,
                employee_id TEXT UNIQUE,
                name TEXT,
                store_id TEXT,
                role TEXT,
                hire_date TIMESTAMP
            );

            INSERT INTO gold.dim_employees (employee_id, name, store_id, role, hire_date)
            SELECT employee_id, name, store_id, role, hire_date
            FROM (
                SELECT 
                    employee_id, name, store_id, role, CAST(hire_date AS TIMESTAMP) as hire_date,
                    ROW_NUMBER() OVER(PARTITION BY employee_id ORDER BY extract_at DESC) as rn
                FROM silver.fp_employees
                WHERE employee_id IS NOT NULL
            ) t
            WHERE t.rn = 1;

            -- 5. Create Dimension: dim_date (Analytical Date Table)
            CREATE TABLE gold.dim_date (
                date_key INT PRIMARY KEY,
                full_date DATE,
                year INT,
                quarter INT,
                month INT,
                month_name TEXT,
                day INT,
                day_of_week INT,
                day_name TEXT
            );

            INSERT INTO gold.dim_date (date_key, full_date, year, quarter, month, month_name, day, day_of_week, day_name)
            SELECT DISTINCT
                CAST(TO_CHAR(CAST(order_date AS TIMESTAMP), 'YYYYMMDD') AS INT) AS date_key,
                CAST(order_date AS DATE) AS full_date,
                EXTRACT(YEAR FROM CAST(order_date AS TIMESTAMP)) AS year,
                EXTRACT(QUARTER FROM CAST(order_date AS TIMESTAMP)) AS quarter,
                EXTRACT(MONTH FROM CAST(order_date AS TIMESTAMP)) AS month,
                TO_CHAR(CAST(order_date AS TIMESTAMP), 'Month') AS month_name,
                EXTRACT(DAY FROM CAST(order_date AS TIMESTAMP)) AS day,
                EXTRACT(ISODOW FROM CAST(order_date AS TIMESTAMP)) AS day_of_week,
                TO_CHAR(CAST(order_date AS TIMESTAMP), 'Day') AS day_name
            FROM silver.fp_orders
            WHERE order_date IS NOT NULL;

            -- 6. Create Central Fact Table: fact_sales
            CREATE TABLE gold.fact_sales (
                sales_key SERIAL PRIMARY KEY,
                order_id TEXT,
                order_item_id TEXT,
                customer_key INT REFERENCES gold.dim_customers(customer_key),
                product_key INT REFERENCES gold.dim_products(product_key),
                store_key INT REFERENCES gold.dim_stores(store_key),
                order_date_key INT REFERENCES gold.dim_date(date_key),
                quantity BIGINT,
                unit_price DOUBLE PRECISION,
                subtotal_amount DOUBLE PRECISION,
                payment_method TEXT,
                order_status TEXT
            );

            INSERT INTO gold.fact_sales (
                order_id, order_item_id, customer_key, product_key, store_key, 
                order_date_key, quantity, unit_price, subtotal_amount, payment_method, order_status
            )
            SELECT 
                o.order_id,
                oi.order_item_id,
                dc.customer_key,
                dp.product_key,
                ds.store_key,
                CAST(TO_CHAR(CAST(o.order_date AS TIMESTAMP), 'YYYYMMDD') AS INT) AS order_date_key,
                oi.quantity,
                oi.unit_price,
                (oi.quantity * oi.unit_price) AS subtotal_amount,
                o.payment_method,
                o.status AS order_status
            FROM silver.fp_orders o
            JOIN silver.fp_order_items oi ON o.order_id = oi.order_id
            LEFT JOIN gold.dim_customers dc ON o.customer_id = dc.customer_id
            LEFT JOIN gold.dim_products dp ON oi.product_id = dp.product_id
            LEFT JOIN gold.dim_stores ds ON o.store_id = ds.store_id
            WHERE o.order_date IS NOT NULL;
        """
        postgres_hook.run(gold_sql)
        logger.info("Successfully populated Gold schema Star Dimensional Model cleanly.")

    # --- Control Flow Graph Mapping ---
    table_meta = get_table_paths()
    
    staged_meta = extract_and_stage.expand(folder_path=table_meta)
    loaded_signals = load_to_postgres.expand(stage_info=staged_meta)
    
    # Barrier gate block: Wait until Bronze loads finish completely before migrating to Silver
    loaded_signals >> cleanse_data() >> data_mart()

final_project()