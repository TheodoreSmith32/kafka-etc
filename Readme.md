## THIS FOR KAFKA AND DEBEZIUM

# SET PG CONF TO APPLY CDC
wal level = logical 

# CHECK REPLICATION SLOT 
SELECT * FROM pg_replication_slots;
SELECT pg_drop_replication_slot('transaction01_slot');


# ADD For Same Network Container Kafka & Database
docker network connect postgre_default kafka-connect



# Create table Source 
DB : mydb 
schema : public
--------------------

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


# Insert Table Source 
INSERT INTO public.transaction_table_01 (
    trx_id,
    amount,
    currency,
    account_no,
    source_trx,
    target_trx,
    status
) VALUES (
    'TRX-20260206-001',
    250000,
    'IDR',
    '0002345',
    'WALLET-USER-001',
    'MERCHANT-ABC',
    'SUCCESS'
);

=======================================

# Destination Table
DB : sandbox 
schema : public
-------------------
CREATE TABLE public.transaction01_sink (
    trx_id             VARCHAR(50) PRIMARY KEY,
    amount             INT,
    currency            VARCHAR(10),
    account_no        VARCHAR(10),
    source_trx         VARCHAR(100),
    target_trx         VARCHAR(100),
    status             VARCHAR(20),
     trx_date           TIMESTAMP,
    operation          CHAR(1),  
    kafka_timestamp    TIMESTAMP,
    insert_timestamp   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    update_timestamp   TIMESTAMP
);


# Trigger & Function for Update_timestamp
CREATE OR REPLACE FUNCTION update_sink_updated_at()
RETURNS TRIGGER AS $$
BEGIN
   NEW.update_timestamp = CURRENT_TIMESTAMP;
   RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER trg_update_transaction01_sink
BEFORE UPDATE ON public.transaction01_sink
FOR EACH ROW
EXECUTE FUNCTION update_sink_updated_at();