-- =====================================================================
--  BigLearning - Phase 1: Schema PostgreSQL (nguon & audit van hanh)
--  Chay tu dong qua /docker-entrypoint-initdb.d hoac chay lai thu cong
--  bang `psql -f` (100% idempotent).
-- =====================================================================

-- 1. Bang du lieu don hang nguon (nap tu /data/orders.csv)
CREATE TABLE IF NOT EXISTS public.orders_raw (
    event_time    timestamptz,
    event_type    text,
    product_id    bigint,
    category_id   bigint,
    category_code text,
    brand         text,
    price         numeric(12, 2),
    user_id       bigint,
    user_session  text,
    ingested_at   timestamptz DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_orders_raw_event_time
    ON public.orders_raw (event_time);
CREATE INDEX IF NOT EXISTS idx_orders_raw_product_id
    ON public.orders_raw (product_id);
CREATE INDEX IF NOT EXISTS idx_orders_raw_user_id
    ON public.orders_raw (user_id);

-- 2. Bang nhat ky van hanh pipeline (dung chung cho verify_storage & Airflow)
CREATE TABLE IF NOT EXISTS public.pipeline_audit (
    id           bigserial PRIMARY KEY,
    run_id       text NOT NULL,
    stage        text NOT NULL,
    target       text NOT NULL,
    rows_in      bigint,
    rows_out     bigint,
    duration_sec double precision,
    status       text NOT NULL,
    note         text,
    created_at   timestamptz DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_pipeline_audit_run_created
    ON public.pipeline_audit (run_id, created_at DESC);

-- 3. Bang tong hop doi soat 2 chieu voi Spark/Hive (Phase 2)
CREATE TABLE IF NOT EXISTS public.pipeline_summary (
    event_date   date NOT NULL,
    event_type   text NOT NULL,
    event_count  bigint NOT NULL,
    total_amount numeric(16, 2) NOT NULL,
    updated_at   timestamptz DEFAULT now(),
    PRIMARY KEY (event_date, event_type)
);

-- 4. Nap /data/orders.csv vao orders_raw neu bang dang rong (idempotent)
DO $$
DECLARE
    row_cnt bigint;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM public.orders_raw LIMIT 1) THEN
        COPY public.orders_raw (
            event_time,
            event_type,
            product_id,
            category_id,
            category_code,
            brand,
            price,
            user_id,
            user_session
        )
        FROM '/data/orders.csv'
        WITH (FORMAT csv, HEADER true);

        SELECT count(*) INTO row_cnt FROM public.orders_raw;
        RAISE NOTICE 'Da nap % dong tu /data/orders.csv vao public.orders_raw.', row_cnt;
    ELSE
        RAISE NOTICE 'public.orders_raw da co du lieu, bo qua buoc COPY.';
    END IF;
EXCEPTION
    WHEN undefined_file THEN
        RAISE NOTICE 'Khong tim thay /data/orders.csv; hay chay python scripts/prepare.py roi nap lai sau.';
END $$;
