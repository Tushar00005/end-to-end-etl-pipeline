-- schema.sql
-- Database schema for the E-commerce ETL project.
-- Run automatically by src/load.py, or manually with:
--   mysql -u root -p < sql/schema.sql

CREATE DATABASE IF NOT EXISTS ecommerce_etl;
USE ecommerce_etl;

-- ---------------------------------------------------------------------
-- customers: one row per unique, validated customer
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS customers (
    customer_id       INT PRIMARY KEY,
    first_name        VARCHAR(50)  NOT NULL,
    last_name         VARCHAR(50)  NOT NULL,
    email             VARCHAR(150) NOT NULL,
    phone             VARCHAR(20),
    city              VARCHAR(50),
    state             VARCHAR(50),
    signup_date       DATE         NOT NULL,
    customer_segment  VARCHAR(20)  NOT NULL DEFAULT 'Regular'
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- orders: one row per validated order, linked to customers
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS orders (
    order_id       INT PRIMARY KEY,
    customer_id    INT NOT NULL,
    product_name   VARCHAR(100) NOT NULL,
    category       VARCHAR(50)  NOT NULL,
    quantity       INT          NOT NULL,
    unit_price     DECIMAL(10, 2) NOT NULL,
    total_amount   DECIMAL(10, 2) NOT NULL,
    order_date     DATE         NOT NULL,
    status         VARCHAR(20)  NOT NULL DEFAULT 'Pending',
    CONSTRAINT fk_orders_customer
        FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
        ON DELETE CASCADE,
    INDEX idx_orders_customer_id (customer_id),
    INDEX idx_orders_order_date (order_date),
    INDEX idx_orders_category (category)
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- customer_order_summary: pre-aggregated reporting table
-- (one row per customer - built in pandas during the transform stage)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS customer_order_summary (
    customer_id       INT PRIMARY KEY,
    total_orders       INT            NOT NULL DEFAULT 0,
    total_spent         DECIMAL(10, 2) NOT NULL DEFAULT 0,
    avg_order_value     DECIMAL(10, 2) NOT NULL DEFAULT 0,
    last_order_date     DATE,
    CONSTRAINT fk_summary_customer
        FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
        ON DELETE CASCADE
) ENGINE=InnoDB;
