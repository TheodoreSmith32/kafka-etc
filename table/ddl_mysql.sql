CREATE TABLE `transaction_table` (
  `trx_id` varchar(50) NOT NULL,
  `amount` int DEFAULT NULL,
  `currency` varchar(10) DEFAULT NULL,
  `account_no` varchar(10) DEFAULT NULL,
  `source_trx` varchar(100) DEFAULT NULL,
  `target_trx` varchar(100) DEFAULT NULL,
  `status` varchar(20) DEFAULT NULL,
  `trx_date` datetime DEFAULT NULL,
  `operation` char(1) DEFAULT NULL,
  `kafka_timestamp` datetime DEFAULT NULL,
  `insert_timestamp` timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  `update_timestamp` timestamp NULL DEFAULT NULL ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`trx_id`)
)