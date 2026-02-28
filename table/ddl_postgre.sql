CREATE TABLE public.transaction_table_01 (
    trx_id        VARCHAR(50) PRIMARY KEY,
    amount        INT NOT NULL,
    currency      VARCHAR(10) ,
    account_no    VARCHAR(10),
    source_trx    VARCHAR(100),
    target_trx    VARCHAR(100),
    trx_ts        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    status        VARCHAR(20) 
);
