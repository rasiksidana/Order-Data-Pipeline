-- The same made-up stores and products that quick-commerce-orders creates.
INSERT INTO stores (id, name) VALUES (1, 'Model Town'), (2, 'Leela Bhawan');

INSERT INTO products (name, unit, category, price_paise) VALUES
  ('Bananas', '6 pieces', 'Fruit and veg', 4500),
  ('Tomatoes', '500 g', 'Fruit and veg', 2800),
  ('Coriander', '100 g', 'Fruit and veg', 1500),
  ('Lemons', '4 pieces', 'Fruit and veg', 2400),
  ('Toned milk', '500 ml', 'Dairy and bread', 2900),
  ('Paneer', '200 g', 'Dairy and bread', 9500),
  ('Curd', '400 g', 'Dairy and bread', 3800),
  ('Brown bread', '400 g', 'Dairy and bread', 5500),
  ('Salted chips', '52 g', 'Snacks and drinks', 2000),
  ('Masala peanuts', '150 g', 'Snacks and drinks', 6000),
  ('Cola', '750 ml', 'Snacks and drinks', 4500),
  ('Tender coconut water', '200 ml', 'Snacks and drinks', 5000),
  ('Instant noodles', '4 pack', 'Pantry', 6000),
  ('Basmati rice', '1 kg', 'Pantry', 14500),
  ('Toor dal', '500 g', 'Pantry', 9000),
  ('Filter coffee', '200 g', 'Pantry', 17500);

INSERT INTO inventory (store_id, product_id, stocked, available)
SELECT s.id, p.id, 100, 100 FROM stores s CROSS JOIN products p;
