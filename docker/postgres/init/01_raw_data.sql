-- Sample e-commerce data loaded into the "raw" schema on first start.
-- Deterministic thanks to setseed(), so every clone gets the same numbers.

CREATE SCHEMA IF NOT EXISTS raw;

SELECT setseed(0.42);

CREATE TABLE raw.customers (
    id          integer PRIMARY KEY,
    first_name  text NOT NULL,
    last_name   text NOT NULL,
    email       text NOT NULL,
    country     text NOT NULL,
    created_at  timestamp NOT NULL
);

INSERT INTO raw.customers
SELECT
    i,
    (ARRAY['Amina','Lucas','Yasmine','Hugo','Sofia','Karim','Léa','Omar','Chloé','Mehdi',
           'Inès','Noah','Sarah','Adam','Lina','Rayan'])[1 + floor(random() * 16)::int],
    (ARRAY['Martin','Benali','Dupont','Haddad','Bernard','Moreau','Diallo','Petit',
           'Garcia','Lefebvre','Mansouri','Roux'])[1 + floor(random() * 12)::int],
    'customer' || i || '@example.com',
    (ARRAY['France','Maroc','Belgique','Canada','Suisse','Tunisie','Sénégal','Algérie'])
        [1 + floor(random() * 8)::int],
    timestamp '2024-01-01' + random() * interval '600 days'
FROM generate_series(1, 300) AS i;

CREATE TABLE raw.products (
    id        integer PRIMARY KEY,
    name      text NOT NULL,
    category  text NOT NULL,
    price     numeric(10, 2) NOT NULL
);

INSERT INTO raw.products
SELECT
    i,
    (ARRAY['Clavier','Souris','Écran','Casque','Webcam','Laptop','Chaise','Lampe','SSD','Hub USB'])
        [1 + (i - 1) % 10] || ' ' || chr(64 + 1 + (i - 1) / 10),
    (ARRAY['Périphériques','Périphériques','Affichage','Audio','Vidéo','Ordinateurs',
           'Mobilier','Mobilier','Stockage','Accessoires'])[1 + (i - 1) % 10],
    round((10 + random() * 990)::numeric, 2)
FROM generate_series(1, 40) AS i;

CREATE TABLE raw.orders (
    id           integer PRIMARY KEY,
    customer_id  integer NOT NULL,
    order_date   date NOT NULL,
    status       text NOT NULL
);

INSERT INTO raw.orders
SELECT
    i,
    1 + floor(random() * 300)::int,
    date '2025-01-01' + floor(random() * 330)::int,
    (ARRAY['completed','completed','completed','completed','shipped','pending','cancelled','returned'])
        [1 + floor(random() * 8)::int]
FROM generate_series(1, 3000) AS i;

CREATE TABLE raw.order_items (
    id          integer PRIMARY KEY,
    order_id    integer NOT NULL,
    product_id  integer NOT NULL,
    quantity    integer NOT NULL,
    unit_price  numeric(10, 2) NOT NULL
);

INSERT INTO raw.order_items
SELECT
    row_number() OVER (),
    o.id,
    p.id,
    1 + floor(random() * 4)::int,
    p.price
FROM raw.orders AS o
CROSS JOIN LATERAL (
    SELECT id, price
    FROM raw.products
    WHERE o.id > 0  -- forces re-evaluation per order
    ORDER BY random()
    LIMIT 1 + floor(random() * 4)::int
) AS p;

-- A few intentional data-quality problems for the agents to discover.
INSERT INTO raw.orders VALUES (3001, 9999, date '2025-06-15', 'completed');  -- unknown customer
INSERT INTO raw.orders VALUES (3002, 12, date '2025-06-16', 'COMPLETED');    -- bad status casing
