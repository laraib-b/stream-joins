-- Minimal demo schema (SQLite-compatible). Optional analytics only.
drop table if exists fact_sales;
drop table if exists dim_time;
drop table if exists dim_store;
drop table if exists dim_product;
drop table if exists dim_customer;

create table dim_customer (
    customer_id text primary key,
    gender text not null,
    age_group text not null,
    city_category text not null
);

create table dim_product (
    product_id text primary key,
    product_name text not null,
    product_category text not null
);

create table dim_store (
    store_id integer primary key,
    store_name text not null,
    city text not null
);

create table dim_time (
    time_id integer primary key autoincrement,
    event_time text not null unique,
    full_date text not null,
    month_num integer not null,
    year_num integer not null,
    is_weekend integer not null
);

create table fact_sales (
    fact_id integer primary key autoincrement,
    transaction_id text not null,
    customer_id text not null,
    product_id text not null,
    store_id integer not null,
    time_id integer not null,
    quantity integer not null,
    revenue real not null,
    foreign key (customer_id) references dim_customer (customer_id),
    foreign key (product_id) references dim_product (product_id),
    foreign key (store_id) references dim_store (store_id),
    foreign key (time_id) references dim_time (time_id)
);
