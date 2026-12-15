-- Q1 (synthetic) 2 FK-FK joins
SELECT COUNT(*)
FROM store_sales ss
JOIN catalog_sales cs
  ON ss.ss_item_sk = cs.cs_item_sk
JOIN web_sales ws
  ON cs.cs_item_sk = ws.ws_item_sk
WHERE ss.ss_quantity = 17
  AND cs.cs_quantity = 17;

-- Q2 (synthetic) 2 FK-FK joins, 1 PK-FK join
SELECT COUNT(*)
FROM store_sales ss
JOIN catalog_sales cs
  ON ss.ss_item_sk = cs.cs_item_sk
JOIN web_sales ws
  ON cs.cs_item_sk = ws.ws_item_sk
JOIN item i
  ON ws.ws_item_sk = i.i_item_sk
WHERE ss.ss_quantity = 17
  AND cs.cs_quantity = 17
  AND ws.ws_quantity = 17;

-- Q3 (synthetic) 3 FK-FK joins, 1 PK-FK joins
SELECT COUNT(*)
FROM store_sales ss
JOIN catalog_sales cs
  ON ss.ss_item_sk = cs.cs_item_sk
JOIN web_sales ws
  ON cs.cs_item_sk = ws.ws_item_sk
JOIN item i
  ON ws.ws_item_sk = i.i_item_sk
JOIN inventory inv
  ON i.i_item_sk = inv.inv_item_sk
WHERE ss.ss_quantity = 17
  AND cs.cs_quantity = 17
  AND ws.ws_quantity = 17
  AND inv.inv_quantity_on_hand = 100;


-- Q4 (TPC-DS benchmark) 3 PK-FK 
SELECT count(*)
FROM store_sales ss
JOIN household_demographics hd
  ON ss.ss_hdemo_sk = hd.hd_demo_sk
JOIN time_dim t
  ON ss.ss_sold_time_sk = t.t_time_sk
JOIN store s
  ON ss.ss_store_sk = s.s_store_sk
WHERE t.t_hour = 8
  AND t.t_minute >= 30
  AND hd.hd_dep_count = 5
  AND s.s_store_name = 'ese';

-- Q5 (TPC-DS benchmark) 3 PK-FK 
SELECT count(*)
FROM store_sales ss
JOIN date_dim d
  ON ss.ss_sold_date_sk = d.d_date_sk
JOIN item i
  ON ss.ss_item_sk = i.i_item_sk
JOIN customer_demographics cd
  ON ss.ss_cdemo_sk = cd.cd_demo_sk
JOIN promotion p
  ON ss.ss_promo_sk = p.p_promo_sk
WHERE cd.cd_gender = 'M'
  AND cd.cd_marital_status = 'M'
  AND cd.cd_education_status = '4 yr Degree'
  AND (p.p_channel_email = 'N'
       OR p.p_channel_event = 'N')
  AND d.d_year = 2001;
