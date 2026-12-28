-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_po_order_line
-- MAGIC **Purchase order lines, with the vendor performance columns and the requisition each line came from**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `fact_po_order_line`: Purchase order lines, with the vendor performance columns and the requisition each line came from |
-- MAGIC | Object type | Fact: Transaction fact (PO line) with accumulating-snapshot milestone dates |
-- MAGIC | Grain | One row per PO line (EKPO: po_number + po_line_number) |
-- MAGIC | Surrogate key | none. The fact row is identified by its primary key `po_line_primary_key` + `src_client`. Dimension keys are looked up at load time; -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `po_line_primary_key` + `src_client` |
-- MAGIC | Readable primary key | po_line_primary_key = po_number:po_line_number + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 221 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `purchase_order_line_item` (EKPO): Base table: one row per PO line<br>`purchase_order_header` (EKKO): PO header data<br>`po_schedule_line` (EKET): Schedule lines and promised dates<br>`po_vendor_confirmation` (EKES): Supplier confirmations<br>`po_shipping_data` (EKPV): Shipping data for stock transport orders<br>`po_history` (EKBE): Goods receipt and invoice history<br>`po_account_assignment` (EKKN): Account assignment<br>`production_order_header` (AFKO): Production order data<br>`po_document_type_text` (T161T): Document type names<br>`payment_terms_text / payment_terms` (T052U / T052): Payment terms names and rules<br>`material_group_text` (T023T): Material group names<br>`purchasing_group` (T024): Purchasing group names<br>`plant_master` (T001W): Plant names<br>`po_sto_history` (SSRS copy): Legacy stock transport order dates before 2026-04-01<br>`dim_shipping_calendar (next work day)` (gold table): Gold table the fact also reads<br>`dim_date (month fields)` (gold table): Gold table the fact also reads<br>`fact_quality_notification and dim_cause (external defects, Southco causes excluded)` (gold table): Gold table the fact also reads<br>`vendor_scorecard_ppm_band (static PPM bands)` (gold table): Gold table the fact also reads<br>`dim_material_plant (standard price, from MBEW)` (gold table): Gold table the fact also reads<br>`purchase_requisition` (EBAN): Requisition dates, quantity, release data and requisitioner, joined on EKPO BANFN + BNFPO |
-- MAGIC | Dimension keys (foreign keys) | `vendor_key` to `dim_vendor.vendor_key` (on supplier_code)<br>`material_key` to `dim_material.material_key` (on material_number)<br>`porg_key` to `dim_vendor_porg.vendor_porg_key` (on porg_code, supplier)<br>`plant_key` to `dim_plant.plant_key` (on plant_code)<br>`material_plant_key` to `dim_material_plant.material_plant_key` (on material_number, plant_code)<br>`storage_allocation_key` to `dim_storage_allocation.storage_allocation_key` (on plant_code, storage_location_code)<br>`company_code_key` to `dim_company_code.company_code_key` (on company_code)<br>`cost_center_key` to `dim_cost_center.cost_center_key` (on the main account assignment of the line) |
-- MAGIC | Role-playing date keys | `document_date_key`, `creation_date_key`, `line_changed_date_key`, `original_stat_del_date_key`, `current_stat_del_date_key`, `requested_delivery_date_key`, `promised_delivery_date_key`, `requested_gi_date_key`, `promised_gi_date_key`, `latest_confirmed_date_key`, `price_date_key`, `first_completion_date_key`, `performance_metric_date_key`, `pr_created_date_key`, `pr_release_date_key`, `pr_required_delivery_date_key`, `po_release_date_key`: all join to `dim_date`, unknown date = 0 |
-- MAGIC | Degenerate dimensions | `po_number`, `po_line_number`: document numbers kept on the fact, no dimension table |
-- MAGIC | Measures | 34 numeric measure columns (quantities and values) |
-- MAGIC | History | SCD does not apply to a fact. Row is updated in place when its hash changes (Type 1 behaviour); late dimension changes are handled by the dimension (point-in-time key lookup). |
-- MAGIC | CDC (change data capture) | Watermark CDC with overlap, then hash-diff. `load_mode = incremental`: only Silver rows with `dwh_update_date >= MAX(dw_update_timestamp) - overlap_days` (default 3 days, catches late changes) are read; `full`: all current Silver rows. The MERGE compares `row_hash`: different = update, key missing = insert, same = no action. In a full run a key that left Silver is soft-deleted (`is_deleted = true`); an incremental run never deletes. |
-- MAGIC | Data modelling concepts | Transaction fact (PO line) with accumulating-snapshot milestone dates; atomic (lowest) grain; additive measures; dimension surrogate keys looked up at load time (-1 = Unknown, late-arriving dimension rows are fixed on the next run); role-playing date keys on `dim_date`; degenerate dimensions (document numbers kept on the fact); conformed dimensions shared with the other facts; `is_*` flag columns as factless indicators; idempotent MERGE on the primary key; hash key `row_hash`. Accumulating snapshot: the same row is UPDATED as each milestone date is filled (Type 1 on the fact), with lag measures between milestones. |
-- MAGIC | KPIs fed | 1 PR-to-PO cycle time (primary)<br>2 Spend under contract (primary)<br>3 Maverick spend (supporting)<br>4 Purchase price variance (primary)<br>5 On-time delivery (primary)<br>6 On-time in-full (primary)<br>7 Supplier lead time (primary)<br>8 Average days late (primary)<br>9 Supplier PPM (primary)<br>13 Delivery score (primary)<br>14 Quality score (primary)<br>15 Total supplier score (primary)<br>16 Suppliers on probation (primary)<br>22 Three-way match rate (supporting)<br>26 End-to-end P2P cycle time (primary)<br>28 Spend under management (primary)<br>33 Total spend (primary)<br>34 Top-10 supplier share (primary)<br>35 Open GR/IR balance (primary)<br>37 PO aging (primary)<br>38 Overdue deliveries (primary)<br>39 PR aging (primary)<br>40 PRs converted to PO (primary)<br>41 PR approval cycle time (primary)<br>42 PO approval cycle time (primary)<br>43 Foreign-currency spend share (primary) |
-- MAGIC | Columns still NULL (rule to confirm) | line_changed_date_key, incoterm_description, payment_baseline_days, ship_to_customer, commodity_code, original_stat_del_date, prev_stat_del_date, requested_gi_date, promised_gi_date, route_schedule2, is_return, gr_indicator_flag, delivery_complete_flag_bool, final_invoice_flag_bool, gr_based_invoicing_flag_bool, ers_flag_bool, acknowledge_required_bool, unlimited_overdeliv_flg_bool, complete_delivery_req_bool, first_seen_date, pr_is_deleted, pr_age_days, po_release_date, po_release_date_key, days_po_to_release, is_po_released, pr_aging_bucket_key |
-- MAGIC | KPI calculation (from the columns of this table) | 1 PR-to-PO cycle time: SUM(pr_to_po_days) / SUM(is_first_po_for_pr), lines with is_first_po_for_pr = 1 and pr_to_po_days >= 0; month of purchase_order_document_date [Ready]<br>2 Spend under contract: SUM(net_order_value_group WHERE is_on_contract = 1) / SUM(net_order_value_group) [Ready]<br>4 Purchase price variance: SUM(price_variance_amount); group currency; standard_price comes from dim_material_plant and is assumed to be in the group currency [Ready (assumption)]<br>5 On-time delivery: SUM(on_time_lines) / SUM(total_lines), lines with performance_metric_date <= today; month first_day_mo [Ready]<br>6 On-time in-full: SUM(is_on_time_in_full) / SUM(total_lines), lines with performance_metric_date <= today [Ready]<br>7 Supplier lead time: SUM(lead_time_days) / COUNT(*), lines with first_good_receipt_date and lead_time_days >= 0; month of first_good_receipt_date [Ready]<br>8 Average days late: SUM(days_late) / COUNT(*), lines with late_lines = 1, days_late > 0 and a first_good_receipt_date [Ready]<br>9 Supplier PPM: SUM(external_defect_quantity) / SUM(received_qty) x 1,000,000. Notification defect quantity is shared between suppliers by received quantity per plant, material and month [Ready (assumption)]<br>13 Delivery score: SUM(on_time_lines) / SUM(total_lines) x 50 per supplier and month (column delivery_points holds the same value per line) [Ready (assumption)]<br>14 Quality score: ppm_points of the supplier month (PPM band: up to 100 = 50, to 500 = 40, to 1,000 = 30, to 5,000 = 20, above = 0; the bands are placeholders written inside the notebook) [Ready (assumption)]<br>15 Total supplier score: total_points = delivery_points + ppm_points, per supplier and month [Ready (assumption)]<br>16 Suppliers on probation: share of suppliers whose total score (KPI 15) is below the probation threshold (placeholder 60) [Ready (assumption)]<br>26 End-to-end P2P cycle time: sum of the average stage times: pr_to_po_days (PO line), lead_time_days (PO line), days_gr_to_invoice (invoice), days_to_pay (AP item) [Ready (assumption)]<br>33 Total spend: SUM(net_order_value_group); month of purchase_order_document_date [Ready]<br>34 Top-10 supplier share: SUM(net_order_value_group of the top 10 suppliers) / SUM(net_order_value_group), per month (ranking is done in the report) [Ready]<br>35 Open GR/IR balance: SUM(open_grir_value_group), lines with open_grir_qty > 0; month of last_goods_receipt_date [Ready (assumption)]<br>37 PO aging: SUM(order_age_days) / COUNT(*), lines with is_open_line = 1; po_aging_bucket_key gives the bucket [Ready]<br>38 Overdue deliveries: SUM(is_overdue) / COUNT(*), lines with is_open_line = 1 [Ready]<br>39 PR aging: SUM(pr_age_days) / COUNT(*): pr_age_days is NULL until the requisition table (EBAN) is added as a source [Needs source rule]<br>40 PRs converted to PO: converted requisition lines / all requisition lines: needs all requisitions (also those without a PO) [Needs source rule]<br>41 PR approval cycle time: SUM(days_pr_to_release) / COUNT(*), lines with is_first_po_for_pr = 1 and is_pr_released = 1 [Ready]<br>42 PO approval cycle time: SUM(days_po_to_release) / COUNT(*): po_release_date is NULL until the PO release date is mapped [Needs source rule]<br>43 Foreign-currency spend share: SUM(net_order_value_group WHERE is_foreign_currency = 1) / SUM(net_order_value_group) [Ready] |
-- MAGIC | Fact behaviour | Order, requisition, confirmation, goods receipt and completion dates sit on one row and are filled in as the line moves through the process. |
-- MAGIC
-- MAGIC **What running this notebook does**
-- MAGIC
-- MAGIC 1. creates the gold schema and the target table if they do not exist
-- MAGIC 2. reads Silver and the dimensions (key lookup, -1 when a key is not found: late-arriving dimension rows are fixed on the next run)
-- MAGIC 3. builds the rows from Silver (with the row hash) inside the MERGE source query
-- MAGIC 4. stops if the Silver source table is empty (so an empty extract can never flag the whole table as deleted)
-- MAGIC 5. runs the MERGE (rules below)
-- MAGIC 6. shows the checks
-- MAGIC
-- MAGIC **MERGE rules**
-- MAGIC
-- MAGIC | Case | Condition | Action |
-- MAGIC |---|---|---|
-- MAGIC | MATCHED, changed | key found and `row_hash` differs, or the row was soft-deleted | Update the row; `dw_insert_timestamp` never changes, `dw_update_timestamp` and `dw_batch_id` are set |
-- MAGIC | MATCHED, unchanged | key found and nothing differs | No action |
-- MAGIC | NOT MATCHED | key not in the table | Insert the row |
-- MAGIC | NOT MATCHED BY SOURCE | row in the table, not in Silver | Soft delete: `is_deleted = true`, only in a full run (`load_mode = full`); never a physical delete |
-- MAGIC
-- MAGIC Parameters: `catalog`, `silver_schema`, `gold_schema`, `load_mode` (full | incremental), `overlap_days`, `client`, `run_id`, `date_from`, `date_to`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Column dictionary
-- MAGIC
-- MAGIC One row per column of the table: type, role, where it comes from (Silver table and SAP field) and the rule. Audit columns are listed at the end.
-- MAGIC
-- MAGIC | Column | Type | Role | Source (Silver table / SAP field) | Rule / meaning |
-- MAGIC |---|---|---|---|---|
-- MAGIC | `po_line_primary_key` | STRING | Keys | purchase_order_line_item / EBELN + EBELP | PO number and line number joined. CONCAT(po_number, ':', po_line_number) |
-- MAGIC | `po_number` | STRING | Codes and text | purchase_order_line_item / EBELN | Purchasing document number. po_number |
-- MAGIC | `po_line_number` | STRING | Codes and text | purchase_order_line_item / EBELP | Purchasing document item number. po_line_number |
-- MAGIC | `vendor_key` | BIGINT | Keys | dim_vendor (gold lookup) | Derived in gold: vendor key. vendor_key via supplier_code; -1 if no match |
-- MAGIC | `material_key` | BIGINT | Keys | dim_material (gold lookup) | Derived in gold: material key. material_key via material_number; -1 if no match |
-- MAGIC | `porg_key` | BIGINT | Keys | dim_vendor_porg (gold lookup) | Derived in gold: porg key. vendor_porg_key via porg_code + supplier; -1 if no match |
-- MAGIC | `plant_key` | BIGINT | Keys | dim_plant (gold lookup) | Derived in gold: plant key. plant_key via plant_code; -1 if no match |
-- MAGIC | `plant_code` | STRING | Codes and text | purchase_order_line_item / WERKS | Plant. plant_code |
-- MAGIC | `supplier_code` | STRING | Codes and text | plant_master, purchase_order_header, purchase_order_line_item / LIFNR | Vendor account number. CASE WHEN LEFT(i.po_number, 2) = '25' AND h.doc_type_code = 'UB' AND NULLIF(TRIM(h.supplier_code), '') IS NULL THEN pv.plant_vendor_id ELSE h.supplier_code END |
-- MAGIC | `porg_code` | STRING | Codes and text | purchase_order_header / EKORG | Purchasing organization. porg_code |
-- MAGIC | `storage_location_code` | STRING | Codes and text | purchase_order_line_item / LGORT | Storage location. storage_location_code |
-- MAGIC | `document_date_key` | INT | Keys | derived from document_date | yyyymmdd of purchase_order_document_date (PO header BEDAT) |
-- MAGIC | `creation_date_key` | INT | Keys | derived from creation_date | yyyymmdd of the PO header creation date (AEDAT) |
-- MAGIC | `line_changed_date_key` | INT | Keys | derived from line_changed_date | Derived in gold: line changed date key. YYYYMMDD integer of line_changed_date; 0 if null |
-- MAGIC | `delivery_date_on_po_key` | INT | Keys | calculated in gold | Derived in gold: delivery date on po key. ISNULL(YEAR(c.delivery_date_on_po) * 10000 + MONTH(c.delivery_date_on_po) * 100 + DAY(c.delivery_date_on_po), 0) |
-- MAGIC | `original_stat_del_date_key` | INT | Keys | derived from original_stat_del_date | Derived in gold: original stat del date key. YYYYMMDD integer of original_stat_del_date; 0 if null |
-- MAGIC | `current_stat_del_date_key` | INT | Keys | derived from current_stat_del_date | Derived in gold: current stat del date key. YYYYMMDD integer of current_stat_del_date; 0 if null |
-- MAGIC | `requested_delivery_date_key` | INT | Keys | derived from requested_delivery_date | Derived in gold: requested delivery date key. YYYYMMDD integer of requested_delivery_date; 0 if null |
-- MAGIC | `promised_delivery_date_key` | INT | Keys | derived from promised_delivery_date | Derived in gold: promised delivery date key. YYYYMMDD integer of promised_delivery_date; 0 if null |
-- MAGIC | `requested_gi_date_key` | INT | Keys | derived from requested_gi_date | Derived in gold: requested gi date key. YYYYMMDD integer of requested_gi_date; 0 if null |
-- MAGIC | `promised_gi_date_key` | INT | Keys | derived from promised_gi_date | Derived in gold: promised gi date key. YYYYMMDD integer of promised_gi_date; 0 if null |
-- MAGIC | `latest_confirmed_date_key` | INT | Keys | derived from latest_confirmed_date | Derived in gold: latest confirmed date key. YYYYMMDD integer of latest_confirmed_date; 0 if null |
-- MAGIC | `price_date_key` | INT | Keys | derived from price_date | Derived in gold: price date key. YYYYMMDD integer of price_date; 0 if null |
-- MAGIC | `doc_type_code` | STRING | Codes and text | purchase_order_header / BSART | Purchasing document type. doc_type_code |
-- MAGIC | `doc_type_description` | STRING | Codes and text | po_document_type_text / T161T-BATXT | Document type description. doc_type_description |
-- MAGIC | `is_stock_transfer` | BOOLEAN | Flags | purchase_order_header | Derived in gold: is stock transfer. CASE WHEN h.doc_type_code IN ('UB', 'ZB') THEN 1 ELSE 0 END |
-- MAGIC | `doc_category` | STRING | Codes and text | purchase_order_header / BSTYP | Purchasing document category. doc_category |
-- MAGIC | `last_changed_datetime` | TIMESTAMP | Dates | purchase_order_header / AEDAT | Last change date of the PO. last_changed_datetime |
-- MAGIC | `supplying_plant_code` | STRING | Codes and text | purchase_order_header / RESWK | Supplying plant for stock transport orders. CASE WHEN h.doc_type_code IN ('UB', 'ZB') THEN h.supplying_plant_code END |
-- MAGIC | `currency_code` | STRING | Codes and text | purchase_order_header / WAERS | Currency key. currency_code |
-- MAGIC | `incoterm_code` | STRING | Codes and text | purchase_order_header / INCO1 | Incoterms part 1. incoterm_code |
-- MAGIC | `incoterm_description` | STRING | Codes and text | calculated | Derived in gold: incoterm description. CAST(NULL AS VARCHAR(200)) |
-- MAGIC | `incoterm_location` | STRING | Codes and text | purchase_order_header / INCO2 | Incoterms part 2 (location). Incoterms part 2 (INCO2) |
-- MAGIC | `payment_term_code` | STRING | Codes and text | purchase_order_header / ZTERM | Terms of payment key. payment_term_code |
-- MAGIC | `payment_term_desc` | STRING | Codes and text | payment_terms_text / T052U-TEXT1 | Payment terms description. payment_term_desc |
-- MAGIC | `payment_baseline_days` | INT | Measures and counts | payment_terms / T052-ZTAG1 | Days for baseline payment. payment_baseline_days |
-- MAGIC | `created_by` | STRING | Codes and text | purchase_order_header / ERNAM | Created by. created_by |
-- MAGIC | `your_reference` | STRING | Codes and text | purchase_order_header / IHREZ | Your reference. your_reference |
-- MAGIC | `our_reference` | STRING | Codes and text | purchase_order_header / UNSEZ | Our reference. our_reference |
-- MAGIC | `company_code` | STRING | Codes and text | purchase_order_header / BUKRS | Company code. company_code |
-- MAGIC | `purchasing_group_code` | STRING | Codes and text | purchase_order_header / EKGRP | Purchasing group. purchasing_group_code |
-- MAGIC | `pricing_procedure` | STRING | Codes and text | purchase_order_header / KALSM | Pricing procedure. pricing_procedure |
-- MAGIC | `condition_doc_number` | STRING | Codes and text | purchase_order_header / KNUMV | Document condition number. condition_doc_number |
-- MAGIC | `vat_reg_number` | STRING | Codes and text | purchase_order_header / STCEG | VAT registration number. vat_reg_number |
-- MAGIC | `account_assignment_cat` | STRING | Codes and text | purchase_order_line_item / KNTTP | Account assignment category. account_assignment_cat |
-- MAGIC | `item_category` | STRING | Codes and text | purchase_order_line_item / PSTYP | Item category. item_category |
-- MAGIC | `deletion_flag` | STRING | Flags | purchase_order_line_item / LOEKZ | Deletion indicator. CASE WHEN i.deletion_flag = 1 THEN 'X' ELSE '' END |
-- MAGIC | `material_number` | STRING | Codes and text | po_account_assignment, purchase_order_header, purchase_order_line_item / MATNR | Material number. CASE WHEN h.doc_type_code = 'Z3' AND NULLIF(TRIM(i.material_number), '') IS NULL THEN z.z3_material_number ELSE i.material_number END |
-- MAGIC | `material_description` | STRING | Codes and text | purchase_order_line_item / TXZ01 | Short text of the PO line. material_description |
-- MAGIC | `supplier_material_no` | STRING | Codes and text | purchase_order_line_item / IDNLF | Vendor material number. supplier_material_no |
-- MAGIC | `order_quantity` | DECIMAL(13,3) | Measures and counts | purchase_order_line_item / MENGE | Purchase order quantity. order_quantity |
-- MAGIC | `order_uom` | STRING | Codes and text | purchase_order_line_item / MEINS | Order unit. order_uom |
-- MAGIC | `net_price` | DECIMAL(13,2) | Measures and counts | purchase_order_line_item / NETPR | Net price. net_price |
-- MAGIC | `price_per` | DECIMAL(5,0) | Measures and counts | purchase_order_line_item / PEINH | Price unit. price_per |
-- MAGIC | `net_order_value` | DECIMAL(15,2) | Measures and counts | purchase_order_line_item / NETWR | Net order value. net_order_value |
-- MAGIC | `standard_price` | DECIMAL(13,4) | Measures and counts | dim_material_plant (gold lookup) / STPRS / PEINH | Standard price per unit from dim_material_plant (standard_price / price_unit) for the material and plant |
-- MAGIC | `price_variance_amount` | DECIMAL(15,2) | Measures and counts | calculated in gold | (net_price / price_per x exchange_rate_to_group - standard_price) x order_quantity; group currency; NULL when there is no standard price |
-- MAGIC | `is_on_contract` | BOOLEAN | Flags | calculated in gold | Line is bought under an outline agreement (contract). CASE WHEN NULLIF(TRIM(outline_agreement_no), '') IS NOT NULL THEN 1 ELSE 0 END |
-- MAGIC | `on_contract_value` | DECIMAL(15,2) | Measures and counts | calculated in gold | Order value that sits under a contract. CASE WHEN is_on_contract = 1 THEN net_order_value ELSE 0 END |
-- MAGIC | `lead_time_days` | INT | Measures and counts | calculated in gold | first_good_receipt_date - purchase_order_document_date |
-- MAGIC | `is_on_time_in_full` | BOOLEAN | Flags | calculated in gold | Line was received on time and in full. CASE WHEN on_time_lines = 1 AND is_fully_received = 1 THEN 1 ELSE 0 END |
-- MAGIC | `gross_order_value` | DECIMAL(15,2) | Measures and counts | purchase_order_line_item / BRTWR | Gross order value. gross_order_value |
-- MAGIC | `material_group` | STRING | Codes and text | purchase_order_line_item / MATKL | Material group. material_group |
-- MAGIC | `material_group_desc` | STRING | Codes and text | material_group_text / T023T-WGBEZ | Material group description. material_group_desc |
-- MAGIC | `purchasing_info_record` | STRING | Codes and text | purchase_order_line_item / INFNR | Purchasing info record number. purchasing_info_record |
-- MAGIC | `outline_agreement_no` | STRING | Codes and text | purchase_order_line_item / KONNR | Principal purchase agreement number. outline_agreement_no |
-- MAGIC | `outline_agreement_line` | STRING | Codes and text | purchase_order_line_item / KTPNR | Principal agreement item. outline_agreement_line |
-- MAGIC | `pr_number` | STRING | Codes and text | purchase_order_line_item / BANFN | Purchase requisition number. pr_number |
-- MAGIC | `pr_line_number` | STRING | Codes and text | purchase_order_line_item / BNFPO | Purchase requisition item. pr_line_number |
-- MAGIC | `rfq_number` | STRING | Codes and text | purchase_order_line_item / ANFNR | RFQ number. rfq_number |
-- MAGIC | `rfq_line_number` | STRING | Codes and text | purchase_order_line_item / ANFPS | RFQ item. rfq_line_number |
-- MAGIC | `supplier_subrange` | STRING | Codes and text | purchase_order_line_item / LTSNR | Vendor sub-range. supplier_subrange |
-- MAGIC | `batch_number` | STRING | Codes and text | po_schedule_line / CHARG | Batch number. batch_number |
-- MAGIC | `confirmation_ctrl_key` | STRING | Keys | purchase_order_line_item / BSTAE | Confirmation control key. confirmation_ctrl_key |
-- MAGIC | `price_date_control` | STRING | Codes and text | purchase_order_line_item / PRSDR | Price date control. price_date_control |
-- MAGIC | `stock_type` | STRING | Codes and text | purchase_order_line_item / INSMK | Stock type. stock_type |
-- MAGIC | `tax_code` | STRING | Codes and text | purchase_order_line_item / MWSKZ | Tax on sales/purchases code. tax_code |
-- MAGIC | `jurisdiction_code` | STRING | Codes and text | purchase_order_line_item / TXJCD | Tax jurisdiction. jurisdiction_code |
-- MAGIC | `shipping_instruction` | STRING | Codes and text | purchase_order_line_item / EVERS | Shipping instructions. shipping_instruction |
-- MAGIC | `mrp_area` | STRING | Codes and text | purchase_order_line_item / BERID | MRP area. mrp_area |
-- MAGIC | `shipping_point` | STRING | Codes and text | po_shipping_data / VSTEL | Shipping point. shipping_point |
-- MAGIC | `delivery_priority` | STRING | Codes and text | po_shipping_data / LPRIO | Delivery priority. delivery_priority |
-- MAGIC | `shipping_condition` | STRING | Codes and text | po_shipping_data / VSBED | Shipping conditions. shipping_condition |
-- MAGIC | `loading_group` | STRING | Codes and text | po_shipping_data / LADGR | Loading group. loading_group |
-- MAGIC | `transportation_group` | STRING | Codes and text | po_shipping_data / TRAGR | Transportation group. transportation_group |
-- MAGIC | `route` | STRING | Codes and text | po_shipping_data / ROUTE | Route. route |
-- MAGIC | `shipping_type` | STRING | Codes and text | po_shipping_data / VSART | Shipping type. shipping_type |
-- MAGIC | `unloading_point` | STRING | Codes and text | po_shipping_data / ABLAD | Unloading point. unloading_point |
-- MAGIC | `sto_customer` | STRING | Codes and text | po_shipping_data / KUNNR | Customer number (stock transport). sto_customer |
-- MAGIC | `ship_to_customer` | STRING | Codes and text | calculated | Ship-to customer. sto_customer |
-- MAGIC | `sales_org` | STRING | Codes and text | po_shipping_data / VKORG | Sales organization. sales_org |
-- MAGIC | `distribution_channel` | STRING | Codes and text | po_shipping_data / VTWEG | Distribution channel. distribution_channel |
-- MAGIC | `division` | STRING | Codes and text | po_shipping_data / SPART | Division. division |
-- MAGIC | `commodity_code` | STRING | Codes and text | purchase_order_line_item / STEUC | Commodity / tariff classification code (local tax). commodity_code |
-- MAGIC | `local_tax_material_usage` | STRING | Codes and text | purchase_order_line_item / J_1BMATUSE | Local-tax material usage. local_tax_material_usage |
-- MAGIC | `local_tax_material_origin` | STRING | Codes and text | purchase_order_line_item / J_1BMATORG | Local-tax material origin. local_tax_material_origin |
-- MAGIC | `local_tax_commodity_code` | STRING | Codes and text | purchase_order_line_item / J_1BNBM | Local-tax commodity code. local_tax_commodity_code |
-- MAGIC | `local_tax_material_category` | STRING | Codes and text | purchase_order_line_item / J_1BOWNPRO | Local-tax material category. local_tax_material_category |
-- MAGIC | `local_tax_produced_in_house` | BOOLEAN | Codes and text | purchase_order_line_item / J_1BOWNPRO | Local-tax produced in house. local_tax_produced_in_house |
-- MAGIC | `original_stat_del_date` | DATE | Dates | calculated | Derived in gold: original stat del date. current_stat_del_date |
-- MAGIC | `current_stat_del_date` | DATE | Dates | po_schedule_line / EINDT | Statistics-relevant delivery date. current_stat_del_date |
-- MAGIC | `prev_stat_del_date` | DATE | Dates | calculated | Derived in gold: prev stat del date. current_stat_del_date |
-- MAGIC | `requested_delivery_date` | DATE | Dates | po_schedule_line / EINDT | Requested delivery date. requested_delivery_date |
-- MAGIC | `promised_delivery_date` | DATE | Dates | po_schedule_line / EINDT | Promised delivery date. promised_delivery_date |
-- MAGIC | `requested_gi_date` | DATE | Dates | po_schedule_line / WADAT | Planned goods issue date. requested_gi_date |
-- MAGIC | `promised_gi_date` | DATE | Dates | po_schedule_line / WADAT | Promised goods issue date. promised_gi_date |
-- MAGIC | `delivery_date_on_po` | DATE | Dates | po_schedule_line / EINDT | Delivery date on the PO schedule line. delivery_date_on_po |
-- MAGIC | `latest_confirmed_date` | DATE | Dates | po_vendor_confirmation / EKES-EINDT | Latest vendor-confirmed delivery date. latest_confirmed_date |
-- MAGIC | `price_date` | DATE | Dates | purchase_order_line_item / PRDAT | Price determination date. price_date |
-- MAGIC | `route_schedule` | STRING | Codes and text | po_schedule_line / ROUTE | Route schedule. route_schedule |
-- MAGIC | `route_schedule2` | STRING | Codes and text | po_schedule_line / ROUTE | Route schedule 2. route_schedule2 |
-- MAGIC | `po_line_value` | DECIMAL(18,2) | Measures and counts | calculated in gold | = net_order_value |
-- MAGIC | `gross_weight` | DECIMAL(13,3) | Measures and counts | purchase_order_line_item / BRGEW | Gross weight. gross_weight |
-- MAGIC | `gross_weight_uom` | STRING | Codes and text | purchase_order_line_item / GEWEI | Weight unit. gross_weight_uom |
-- MAGIC | `goods_receipt_qty` | DECIMAL(13,3) | Measures and counts | po_history / EKBE-MENGE | sum of PO history transaction type 1 (goods receipt) per line; reversals (102, 122, 162) count negative |
-- MAGIC | `goods_issue_qty` | DECIMAL(13,3) | Measures and counts | po_history / EKBE-MENGE | sum of PO history transaction type 6 (goods issue, stock transport) per line |
-- MAGIC | `gr_transaction_type_code` | STRING | Codes and text | po_history / EKBE-BWART | Movement type of the receipt. ISNULL(b.gr_transaction_type_code, '-') |
-- MAGIC | `confirmed_qty` | DECIMAL(13,3) | Measures and counts | po_vendor_confirmation / EKES-MENGE | Confirmed quantity. confirmed_qty |
-- MAGIC | `open_quantity` | DECIMAL(13,3) | Measures and counts | calculated in gold | 0 when goods_receipt_qty reaches order_quantity less the under-delivery tolerance, else order_quantity - goods_receipt_qty |
-- MAGIC | `open_po_value` | DECIMAL(18,2) | Measures and counts | calculated in gold | open_quantity x net_price / price_per |
-- MAGIC | `over_delivery_tol_pct` | DECIMAL(3,1) | Measures and counts | purchase_order_line_item / UEBTO | Overdelivery tolerance %. over_delivery_tol_pct |
-- MAGIC | `under_delivery_tol_pct` | DECIMAL(3,1) | Measures and counts | purchase_order_line_item / UNTTO | Underdelivery tolerance %. under_delivery_tol_pct |
-- MAGIC | `plan_delivery_time_days` | INT | Measures and counts | purchase_order_line_item / PLIFZ | Planned delivery time in days. plan_delivery_time_days |
-- MAGIC | `gr_processing_time_days` | INT | Measures and counts | purchase_order_line_item / WEBAZ | Goods receipt processing time in days. gr_processing_time_days |
-- MAGIC | `delivery_date_change_days` | INT | Measures and counts | calculated in gold | Derived in gold: delivery date change days. DATEDIFF(DAY, c.requested_delivery_date, c.promised_delivery_date) |
-- MAGIC | `stat_date_vs_original_days` | INT | Measures and counts | calculated in gold | Derived in gold: stat date vs original days. DATEDIFF(DAY, c.original_stat_del_date, c.current_stat_del_date) |
-- MAGIC | `days_overdue` | INT | Measures and counts | calculated in gold | Derived in gold: days overdue. CASE WHEN c.open_quantity > 0 AND c.promised_delivery_date < @today THEN DATEDIFF(DAY, c.promised_delivery_date, @today) ELSE 0 END |
-- MAGIC | `days_to_promised_delivery` | INT | Measures and counts | calculated in gold | Derived in gold: days to promised delivery. DATEDIFF(DAY, @today, c.promised_delivery_date) |
-- MAGIC | `confirmed_vs_requested_days` | INT | Measures and counts | calculated in gold | Derived in gold: confirmed vs requested days. CASE WHEN ISNULL(c.confirmed_qty, 0) = 0 THEN NULL ELSE DATEDIFF(DAY, c.requested_delivery_date, c.latest_confirmed_date) END |
-- MAGIC | `gi_date_change_days` | INT | Measures and counts | calculated in gold | Derived in gold: gi date change days. CASE WHEN c.is_stock_transfer = 1 THEN DATEDIFF(DAY, c.requested_gi_date, c.promised_gi_date) END |
-- MAGIC | `order_age_days` | INT | Measures and counts | calculated in gold | days from the PO document date to today |
-- MAGIC | `is_return` | BOOLEAN | Flags | calculated in gold | Derived in gold: is return. CAST(c.return_flag AS BIT) |
-- MAGIC | `gr_indicator_flag` | BOOLEAN | Flags | calculated in gold | Derived in gold: gr indicator flag. CAST(c.gr_indicator AS BIT) |
-- MAGIC | `delivery_complete_flag_bool` | BOOLEAN | Codes and text | calculated in gold | Derived in gold: delivery complete flag bool. CAST(c.delivery_complete_flag AS BIT) |
-- MAGIC | `final_invoice_flag_bool` | BOOLEAN | Codes and text | calculated in gold | Derived in gold: final invoice flag bool. CAST(c.final_invoice_flag AS BIT) |
-- MAGIC | `gr_based_invoicing_flag_bool` | BOOLEAN | Codes and text | calculated in gold | Derived in gold: gr based invoicing flag bool. CAST(c.gr_based_invoicing_flag AS BIT) |
-- MAGIC | `ers_flag_bool` | BOOLEAN | Codes and text | calculated in gold | Derived in gold: ers flag bool. CAST(c.ers_flag AS BIT) |
-- MAGIC | `acknowledge_required_bool` | BOOLEAN | Codes and text | calculated in gold | Derived in gold: acknowledge required bool. CAST(c.acknowledge_required AS BIT) |
-- MAGIC | `unlimited_overdeliv_flg_bool` | BOOLEAN | Codes and text | calculated in gold | Derived in gold: unlimited overdeliv flg bool. CAST(c.unlimited_overdeliv_flg AS BIT) |
-- MAGIC | `complete_delivery_req_bool` | BOOLEAN | Codes and text | calculated in gold | Derived in gold: complete delivery req bool. CAST(c.complete_delivery_req AS BIT) |
-- MAGIC | `is_open_line` | BOOLEAN | Flags | calculated in gold | open_quantity > 0 and the line is not flagged for deletion |
-- MAGIC | `is_overdue` | BOOLEAN | Flags | calculated in gold | Derived in gold: is overdue. CAST(CASE WHEN c.is_open_line = 1 AND c.promised_delivery_date < @today THEN 1 ELSE 0 END AS BIT) |
-- MAGIC | `is_fully_received` | BOOLEAN | Flags | calculated in gold | Derived in gold: is fully received. CAST(CASE WHEN c.goods_receipt_qty >= c.order_quantity * (1 - ISNULL(c.under_delivery_tol_pct, 0) / 100.0) THEN 1 ELSE 0 END AS BIT) |
-- MAGIC | `is_confirmed_by_supplier` | BOOLEAN | Flags | calculated in gold | Derived in gold: is confirmed by supplier. CAST(CASE WHEN ISNULL(c.confirmed_qty, 0) > 0 THEN 1 ELSE 0 END AS BIT) |
-- MAGIC | `is_date_changed` | BOOLEAN | Flags | calculated in gold | Derived in gold: is date changed. CAST(CASE WHEN c.promised_delivery_date <> c.requested_delivery_date THEN 1 ELSE 0 END AS BIT) |
-- MAGIC | `is_early_delivery` | BOOLEAN | Flags | calculated in gold | Derived in gold: is early delivery. CAST(CASE WHEN c.promised_delivery_date < c.requested_delivery_date THEN 1 ELSE 0 END AS BIT) |
-- MAGIC | `is_sto_line` | BOOLEAN | Flags | calculated in gold | Derived in gold: is sto line. CAST(c.is_stock_transfer AS BIT) |
-- MAGIC | `remit_to_id` | STRING | Codes and text | purchase_order_header / LIFRE | Different invoicing party. NULLIF(TRIM(h.remit_to_id), '') |
-- MAGIC | `drop_ship_vendor_id` | STRING | Codes and text | purchase_order_line_item / LIFNR | Drop-ship vendor. drop_ship_vendor_id |
-- MAGIC | `last_goods_receipt_date` | DATE | Dates | po_history / EKBE-BUDAT | latest goods receipt posting date |
-- MAGIC | `purchasing_group_email` | STRING | Codes and text | purchasing_group / T024-SMTP_ADDR | Purchasing group e-mail. purchasing_group_email |
-- MAGIC | `purchase_grp1` | STRING | Codes and text | purchasing_group / T024-EKNAM | Purchasing group name. purchase_grp1 |
-- MAGIC | `first_seen_date` | DATE | Dates | gold (existing fact row) | Derived in gold: first seen date. Kept from first load; set to load date on insert |
-- MAGIC | `first_good_receipt_date` | DATE | Dates | po_history / EKBE-BUDAT | earliest goods receipt posting date (transaction type 1, no reversal) |
-- MAGIC | `first_completion_date` | DATE | Dates | po_history / EKBE-BUDAT | = first_good_receipt_date |
-- MAGIC | `performance_metric_date` | DATE | Dates | dim_shipping_calendar (gold) | = promised_delivery_date (the date the delivery is measured against) |
-- MAGIC | `days_late` | INT | Measures and counts | calculated in gold | Derived in gold: days late. DATEDIFF(DAY, b.performance_metric_date, b.first_completion_date) |
-- MAGIC | `on_time_lines` | INT | Measures and counts | po_history + dim_shipping_calendar (gold) | 1 when first_completion_date <= performance_metric_date |
-- MAGIC | `late_lines` | INT | Measures and counts | po_history + dim_shipping_calendar (gold) | 1 when received after the promised date, or not received and the promised date has passed |
-- MAGIC | `total_lines` | INT | Measures and counts | calculated in gold | 1 per PO line |
-- MAGIC | `received_qty` | DECIMAL(13,3) | Measures and counts | po_history / EKBE-MENGE | = goods_receipt_qty |
-- MAGIC | `external_defect_quantity` | DECIMAL(13,3) | Measures and counts | po_history | Defect quantity of the quality notifications of the plant, material and goods-receipt month, shared between the PO lines by received_qty |
-- MAGIC | `ppm` | DECIMAL(18,2) | Measures and counts | calculated in gold | Supplier PPM of the goods-receipt month: SUM(external_defect_quantity) / SUM(received_qty) x 1,000,000, repeated on every line of the supplier and month |
-- MAGIC | `ppm_level` | STRING | Codes and text | calculated in gold | PPM band name (placeholder bands inside the notebook) |
-- MAGIC | `ppm_points` | DECIMAL(9,2) | Measures and counts | calculated in gold | Points of the PPM band (50, 40, 30, 20, 0) |
-- MAGIC | `ppm_lower_limit` | DECIMAL(18,2) | Measures and counts | calculated in gold | Lower limit of the PPM band |
-- MAGIC | `ppm_upper_limit` | DECIMAL(18,2) | Measures and counts | calculated in gold | Upper limit of the PPM band |
-- MAGIC | `delivery_points` | DECIMAL(5,2) | Measures and counts | calculated in gold | Derived in gold: delivery points. CAST(CASE WHEN b.total_lines = 0 THEN 0 ELSE CAST(b.on_time_lines AS DECIMAL(18,6)) / b.total_lines * 50 END AS DECIMAL(5,2)) |
-- MAGIC | `total_points` | DECIMAL(9,2) | Measures and counts | calculated in gold | delivery_points + ppm_points |
-- MAGIC | `purchase_group_desc` | STRING | Codes and text | calculated in gold | Derived in gold: purchase group desc. CAST(COALESCE(NULLIF(TRIM(b.purchase_grp1), ''), b.purchasing_group_code) AS VARCHAR(100)) |
-- MAGIC | `purchase_order_document_date` | DATE | Dates | calculated in gold | PO header document date (BEDAT) |
-- MAGIC | `short_mo_yr` | STRING | Codes and text | calculated in gold | month and year text of performance_metric_date |
-- MAGIC | `mo_epoch` | INT | Measures and counts | calculated in gold | Derived in gold: mo epoch. DATEDIFF(MONTH, '1970-01-01', b.first_completion_date) |
-- MAGIC | `first_day_mo` | DATE | Dates | calculated in gold | first day of the month of performance_metric_date |
-- MAGIC | `last_day_mo` | DATE | Dates | calculated in gold | last day of the month of performance_metric_date |
-- MAGIC | `first_completion_date_key` | INT | Keys | derived from first_completion_date | YYYYMMDD, 0 = no GR (month. YYYYMMDD integer of first_completion_date; 0 if null |
-- MAGIC | `performance_metric_date_key` | INT | Keys | derived from performance_metric_date | YYYYMMDD, 0 = not evaluated. YYYYMMDD integer of performance_metric_date; 0 if null |
-- MAGIC | `material_plant_key` | BIGINT | Keys | dim_material_plant (gold lookup) | Foreign key to dim_material_plant. material_plant_key via material_number + plant_code; -1 if no match |
-- MAGIC | `storage_allocation_key` | BIGINT | Keys | dim_storage_allocation (gold lookup) | Foreign key to dim_storage_allocation. storage_allocation_key via plant_code + storage_location_code; -1 if none |
-- MAGIC | `pr_created_date_key` | INT | Keys | derived from pr_created_date | Derived in gold: pr created date key. YYYYMMDD integer of pr_created_date; 0 if null |
-- MAGIC | `pr_release_date_key` | INT | Keys | derived from pr_release_date | Derived in gold: pr release date key. YYYYMMDD integer of pr_release_date; 0 if null |
-- MAGIC | `pr_required_delivery_date_key` | INT | Keys | derived from pr_required_delivery_date | Derived in gold: pr required delivery date key. YYYYMMDD integer of pr_required_delivery_date; 0 if null |
-- MAGIC | `pr_created_date` | DATE | Dates | purchase_requisition / BADAT | Date the requisition was created. pr_created_date |
-- MAGIC | `pr_release_date` | DATE | Dates | purchase_requisition / FRGDT | Date the requisition was released (approved). pr_release_date |
-- MAGIC | `pr_required_delivery_date` | DATE | Dates | purchase_requisition / LFDAT | Delivery date requested on the requisition. pr_required_delivery_date |
-- MAGIC | `pr_requisitioner` | STRING | Codes and text | purchase_requisition / AFNAM | Name of the requisitioner. pr_requisitioner |
-- MAGIC | `pr_release_strategy` | STRING | Codes and text | purchase_requisition / FRGST | Release strategy of the requisition. pr_release_strategy |
-- MAGIC | `pr_document_type` | STRING | Codes and text | purchase_requisition / BSART | Requisition document type. pr_document_type |
-- MAGIC | `pr_release_status` | STRING | Codes and text | purchase_requisition / FRGZU | Release status of the requisition. pr_release_status |
-- MAGIC | `pr_processing_status` | STRING | Codes and text | purchase_requisition / BANPR | Processing status of the requisition. pr_processing_status |
-- MAGIC | `pr_quantity` | DECIMAL(13,3) | Measures and counts | purchase_requisition / MENGE | Quantity requested on the requisition line. pr_quantity |
-- MAGIC | `pr_po_line_count` | INT | Measures and counts | calculated in gold | Number of PO lines raised from the same requisition line. COUNT(*) OVER (PARTITION BY pr_number, pr_line_number) |
-- MAGIC | `days_pr_to_release` | INT | Measures and counts | calculated in gold | Days from requisition creation to release (approval). DATEDIFF(DAY, pr_created_date, pr_release_date) |
-- MAGIC | `days_release_to_po` | INT | Measures and counts | calculated in gold | Days from release (approval) to the first PO. CASE WHEN is_first_po_for_pr = 1 THEN DATEDIFF(DAY, pr_release_date, purchase_order_document_date) END |
-- MAGIC | `pr_to_po_days` | INT | Measures and counts | calculated in gold | Days from requisition creation to the first PO. CASE WHEN is_first_po_for_pr = 1 THEN DATEDIFF(DAY, pr_created_date, purchase_order_document_date) END |
-- MAGIC | `has_requisition` | BOOLEAN | Flags | calculated in gold | Line was raised from a purchase requisition. CASE WHEN NULLIF(TRIM(pr_number), '') IS NOT NULL THEN 1 ELSE 0 END |
-- MAGIC | `is_first_po_for_pr` | BOOLEAN | Flags | calculated in gold | First PO line raised from its requisition line (counts a split requisition once). CASE WHEN has_requisition = 1 AND ROW_NUMBER() OVER (PARTITION BY pr_number, pr_line_number ORDER BY purchase_order_document_date, po_number, po_line_number) = 1 THEN 1 ELSE 0 END |
-- MAGIC | `is_pr_released` | BOOLEAN | Flags | calculated in gold | Requisition has been released (approved). CASE WHEN pr_release_date IS NOT NULL THEN 1 ELSE 0 END |
-- MAGIC | `pr_is_deleted` | BOOLEAN | Flags | calculated in gold / LOEKZ | Requisition line is flagged for deletion. CASE WHEN the requisition deletion indicator is set THEN 1 ELSE 0 END |
-- MAGIC | `company_code_key` | BIGINT | Keys | dim_company_code (gold lookup) / T001.BUKRS | Company code key (link to dim_company_code). company_code_key via company_code; -1 if no match |
-- MAGIC | `cost_center_key` | BIGINT | Keys | dim_cost_center (gold lookup) / EKKN.KOSTL | Cost center key (link to dim_cost_center). cost_center_key via the main account assignment of the line; -2 when there is none |
-- MAGIC | `local_currency_code` | STRING | Currency | dim_company_code / T001.WAERS | Local currency of the company code (dim_company_code) |
-- MAGIC | `group_currency_code` | STRING | Currency | widget group_currency | Widget group_currency (default USD) |
-- MAGIC | `exchange_rate_to_local` | DECIMAL(18,6) | Currency | dim_exchange_rates / TCURR.UKURS | exchange_rate_to_group of the PO currency / exchange_rate_to_group of the local currency |
-- MAGIC | `exchange_rate_to_group` | DECIMAL(18,6) | Currency | dim_exchange_rates / TCURR.UKURS | Latest rate from currency_code to the group currency (dim_exchange_rates; rate types M then D; SAP factors applied; rates stored in either direction) |
-- MAGIC | `net_order_value_local` | DECIMAL(18,2) | Measures and counts | calculated / EKPO.NETWR | net_order_value x exchange_rate_to_local |
-- MAGIC | `net_order_value_group` | DECIMAL(18,2) | Measures and counts | calculated / EKPO.NETWR | net_order_value x exchange_rate_to_group |
-- MAGIC | `invoiced_qty` | DECIMAL(13,3) | Measures and counts | po_history (EKBE) / EKBE.MENGE | sum of PO history transaction type 2 (invoice receipt) per line |
-- MAGIC | `open_grir_qty` | DECIMAL(13,3) | Measures and counts | calculated | greater of (goods_receipt_qty - invoiced_qty) and 0 |
-- MAGIC | `open_grir_value_local` | DECIMAL(18,2) | Measures and counts | calculated | open_grir_qty x net_price / price_per x exchange_rate_to_local |
-- MAGIC | `open_grir_value_group` | DECIMAL(18,2) | Measures and counts | calculated | open_grir_qty x net_price / price_per x exchange_rate_to_group |
-- MAGIC | `grir_age_days` | INT | Measures and counts | calculated | days since the last goods receipt while received quantity is above invoiced quantity |
-- MAGIC | `pr_age_days` | INT | Measures and counts | calculated | Age of an unconverted requisition. as-of date - pr_created_date, for requisition lines with is_pr_converted = 0 |
-- MAGIC | `po_release_date` | DATE | Dates | po_change_document (CDHDR / CDPOS) / CDHDR.UDATE | PO release date. date the PO release indicator was set (confirm in SAP) |
-- MAGIC | `po_release_date_key` | INT | Keys | dim_date (gold lookup) | PO release date key. date key of po_release_date; 0 if not released |
-- MAGIC | `days_po_to_release` | INT | Measures and counts | calculated | Days from PO creation to release. po_release_date - creation date |
-- MAGIC | `is_po_released` | BOOLEAN | Flags | purchase_order_header (EKKO) / EKKO.FRGKE | PO is released. 1 when the PO has been released |
-- MAGIC | `is_pr_converted` | BOOLEAN | Flags | calculated | Requisition line has a PO (0 = still waiting). CASE WHEN po_number IS NOT NULL THEN 1 ELSE 0 END |
-- MAGIC | `is_foreign_currency` | BOOLEAN | Flags | calculated | 1 when currency_code differs from local_currency_code |
-- MAGIC | `po_aging_bucket_key` | BIGINT | Keys | dim_aging_bucket (gold lookup) | dim_aging_bucket of order_age_days for open lines |
-- MAGIC | `pr_aging_bucket_key` | BIGINT | Keys | dim_aging_bucket (gold lookup) | Aging bucket of the unconverted requisition. bucket that contains pr_age_days; -2 for converted lines |
-- MAGIC | `grir_aging_bucket_key` | BIGINT | Keys | dim_aging_bucket (gold lookup) | dim_aging_bucket of grir_age_days |
-- MAGIC | `row_hash` | STRING | Hash key | calculated | SHA-256 of the attribute columns, used to detect a change |
-- MAGIC | `src_system`, `src_client` | STRING | Audit | constant 'SAP' / widget `client` | Source system and SAP client (MANDT) |
-- MAGIC | `dw_insert_timestamp` | TIMESTAMP | Audit | load time | When the row was first loaded; never changes |
-- MAGIC | `dw_update_timestamp`, `dw_batch_id` | TIMESTAMP, STRING | Audit | load time / widget `run_id` | Last change of the row and the batch that did it |
-- MAGIC | `is_deleted` | BOOLEAN | Audit | soft delete | true when the source row is gone (never physically deleted) |

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'sap_p2p';
CREATE WIDGET TEXT silver_schema DEFAULT 'silver';
CREATE WIDGET TEXT gold_schema DEFAULT 'gold';
CREATE WIDGET TEXT load_mode DEFAULT 'full';
CREATE WIDGET TEXT overlap_days DEFAULT '3';
CREATE WIDGET TEXT client DEFAULT '200';
CREATE WIDGET TEXT run_id DEFAULT 'manual';
CREATE WIDGET TEXT date_from DEFAULT '2015-01-01';
CREATE WIDGET TEXT date_to DEFAULT '2035-12-31';
CREATE WIDGET TEXT group_currency DEFAULT 'USD';
CREATE WIDGET TEXT fx_rate_types DEFAULT 'M,D';

-- COMMAND ----------

-- Same setting as Silver: invalid values become NULL and divide-by-zero gives NULL instead of stopping the load
SET spark.sql.ansi.enabled = false

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema)

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_po_order_line') (
  po_line_primary_key STRING,
  po_number STRING,
  po_line_number STRING,
  vendor_key BIGINT,
  material_key BIGINT,
  porg_key BIGINT,
  plant_key BIGINT,
  plant_code STRING,
  supplier_code STRING,
  porg_code STRING,
  storage_location_code STRING,
  document_date_key INT,
  creation_date_key INT,
  line_changed_date_key INT,
  delivery_date_on_po_key INT,
  original_stat_del_date_key INT,
  current_stat_del_date_key INT,
  requested_delivery_date_key INT,
  promised_delivery_date_key INT,
  requested_gi_date_key INT,
  promised_gi_date_key INT,
  latest_confirmed_date_key INT,
  price_date_key INT,
  doc_type_code STRING,
  doc_type_description STRING,
  is_stock_transfer BOOLEAN,
  doc_category STRING,
  last_changed_datetime TIMESTAMP,
  supplying_plant_code STRING,
  currency_code STRING,
  incoterm_code STRING,
  incoterm_description STRING,
  incoterm_location STRING,
  payment_term_code STRING,
  payment_term_desc STRING,
  payment_baseline_days INT,
  created_by STRING,
  your_reference STRING,
  our_reference STRING,
  company_code STRING,
  purchasing_group_code STRING,
  pricing_procedure STRING,
  condition_doc_number STRING,
  vat_reg_number STRING,
  account_assignment_cat STRING,
  item_category STRING,
  deletion_flag STRING,
  material_number STRING,
  material_description STRING,
  supplier_material_no STRING,
  order_quantity DECIMAL(13,3),
  order_uom STRING,
  net_price DECIMAL(13,2),
  price_per DECIMAL(5,0),
  net_order_value DECIMAL(15,2),
  standard_price DECIMAL(13,4),
  price_variance_amount DECIMAL(15,2),
  is_on_contract BOOLEAN,
  on_contract_value DECIMAL(15,2),
  lead_time_days INT,
  is_on_time_in_full BOOLEAN,
  gross_order_value DECIMAL(15,2),
  material_group STRING,
  material_group_desc STRING,
  purchasing_info_record STRING,
  outline_agreement_no STRING,
  outline_agreement_line STRING,
  pr_number STRING,
  pr_line_number STRING,
  rfq_number STRING,
  rfq_line_number STRING,
  supplier_subrange STRING,
  batch_number STRING,
  confirmation_ctrl_key STRING,
  price_date_control STRING,
  stock_type STRING,
  tax_code STRING,
  jurisdiction_code STRING,
  shipping_instruction STRING,
  mrp_area STRING,
  shipping_point STRING,
  delivery_priority STRING,
  shipping_condition STRING,
  loading_group STRING,
  transportation_group STRING,
  route STRING,
  shipping_type STRING,
  unloading_point STRING,
  sto_customer STRING,
  ship_to_customer STRING,
  sales_org STRING,
  distribution_channel STRING,
  division STRING,
  commodity_code STRING,
  local_tax_material_usage STRING,
  local_tax_material_origin STRING,
  local_tax_commodity_code STRING,
  local_tax_material_category STRING,
  local_tax_produced_in_house BOOLEAN,
  original_stat_del_date DATE,
  current_stat_del_date DATE,
  prev_stat_del_date DATE,
  requested_delivery_date DATE,
  promised_delivery_date DATE,
  requested_gi_date DATE,
  promised_gi_date DATE,
  delivery_date_on_po DATE,
  latest_confirmed_date DATE,
  price_date DATE,
  route_schedule STRING,
  route_schedule2 STRING,
  po_line_value DECIMAL(18,2),
  gross_weight DECIMAL(13,3),
  gross_weight_uom STRING,
  goods_receipt_qty DECIMAL(13,3),
  goods_issue_qty DECIMAL(13,3),
  gr_transaction_type_code STRING,
  confirmed_qty DECIMAL(13,3),
  open_quantity DECIMAL(13,3),
  open_po_value DECIMAL(18,2),
  over_delivery_tol_pct DECIMAL(3,1),
  under_delivery_tol_pct DECIMAL(3,1),
  plan_delivery_time_days INT,
  gr_processing_time_days INT,
  delivery_date_change_days INT,
  stat_date_vs_original_days INT,
  days_overdue INT,
  days_to_promised_delivery INT,
  confirmed_vs_requested_days INT,
  gi_date_change_days INT,
  order_age_days INT,
  is_deleted BOOLEAN,
  is_return BOOLEAN,
  gr_indicator_flag BOOLEAN,
  delivery_complete_flag_bool BOOLEAN,
  final_invoice_flag_bool BOOLEAN,
  gr_based_invoicing_flag_bool BOOLEAN,
  ers_flag_bool BOOLEAN,
  acknowledge_required_bool BOOLEAN,
  unlimited_overdeliv_flg_bool BOOLEAN,
  complete_delivery_req_bool BOOLEAN,
  is_open_line BOOLEAN,
  is_overdue BOOLEAN,
  is_fully_received BOOLEAN,
  is_confirmed_by_supplier BOOLEAN,
  is_date_changed BOOLEAN,
  is_early_delivery BOOLEAN,
  is_sto_line BOOLEAN,
  remit_to_id STRING,
  drop_ship_vendor_id STRING,
  last_goods_receipt_date DATE,
  purchasing_group_email STRING,
  purchase_grp1 STRING,
  first_seen_date DATE,
  first_good_receipt_date DATE,
  first_completion_date DATE,
  performance_metric_date DATE,
  days_late INT,
  on_time_lines INT,
  late_lines INT,
  total_lines INT,
  received_qty DECIMAL(13,3),
  external_defect_quantity DECIMAL(13,3),
  ppm DECIMAL(18,2),
  ppm_level STRING,
  ppm_points DECIMAL(9,2),
  ppm_lower_limit DECIMAL(18,2),
  ppm_upper_limit DECIMAL(18,2),
  delivery_points DECIMAL(5,2),
  total_points DECIMAL(9,2),
  purchase_group_desc STRING,
  purchase_order_document_date DATE,
  short_mo_yr STRING,
  mo_epoch INT,
  first_day_mo DATE,
  last_day_mo DATE,
  first_completion_date_key INT,
  performance_metric_date_key INT,
  material_plant_key BIGINT,
  storage_allocation_key BIGINT,
  pr_created_date_key INT,
  pr_release_date_key INT,
  pr_required_delivery_date_key INT,
  pr_created_date DATE,
  pr_release_date DATE,
  pr_required_delivery_date DATE,
  pr_requisitioner STRING,
  pr_release_strategy STRING,
  pr_document_type STRING,
  pr_release_status STRING,
  pr_processing_status STRING,
  pr_quantity DECIMAL(13,3),
  pr_po_line_count INT,
  days_pr_to_release INT,
  days_release_to_po INT,
  pr_to_po_days INT,
  has_requisition BOOLEAN,
  is_first_po_for_pr BOOLEAN,
  is_pr_released BOOLEAN,
  pr_is_deleted BOOLEAN,
  company_code_key BIGINT,
  cost_center_key BIGINT,
  local_currency_code STRING,
  group_currency_code STRING,
  exchange_rate_to_local DECIMAL(18,6),
  exchange_rate_to_group DECIMAL(18,6),
  net_order_value_local DECIMAL(18,2),
  net_order_value_group DECIMAL(18,2),
  invoiced_qty DECIMAL(13,3),
  open_grir_qty DECIMAL(13,3),
  open_grir_value_local DECIMAL(18,2),
  open_grir_value_group DECIMAL(18,2),
  grir_age_days INT,
  pr_age_days INT,
  po_release_date DATE,
  po_release_date_key INT,
  days_po_to_release INT,
  is_po_released BOOLEAN,
  is_pr_converted BOOLEAN,
  is_foreign_currency BOOLEAN,
  po_aging_bucket_key BIGINT,
  pr_aging_bucket_key BIGINT,
  grir_aging_bucket_key BIGINT,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING
) USING DELTA

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.purchase_order_line_item')) > 0, 'Silver source purchase_order_line_item for fact_po_order_line is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_po_order_line') AS tgt
USING (
/* source:begin */
SELECT po_line_primary_key, po_number, po_line_number, vendor_key, material_key, porg_key, plant_key, plant_code, supplier_code, porg_code, storage_location_code, document_date_key, creation_date_key, line_changed_date_key, delivery_date_on_po_key, original_stat_del_date_key, current_stat_del_date_key, requested_delivery_date_key, promised_delivery_date_key, requested_gi_date_key, promised_gi_date_key, latest_confirmed_date_key, price_date_key, doc_type_code, doc_type_description, is_stock_transfer, doc_category, last_changed_datetime, supplying_plant_code, currency_code, incoterm_code, incoterm_description, incoterm_location, payment_term_code, payment_term_desc, payment_baseline_days, created_by, your_reference, our_reference, company_code, purchasing_group_code, pricing_procedure, condition_doc_number, vat_reg_number, account_assignment_cat, item_category, deletion_flag, material_number, material_description, supplier_material_no, order_quantity, order_uom, net_price, price_per, net_order_value, standard_price, price_variance_amount, is_on_contract, on_contract_value, lead_time_days, is_on_time_in_full, gross_order_value, material_group, material_group_desc, purchasing_info_record, outline_agreement_no, outline_agreement_line, pr_number, pr_line_number, rfq_number, rfq_line_number, supplier_subrange, batch_number, confirmation_ctrl_key, price_date_control, stock_type, tax_code, jurisdiction_code, shipping_instruction, mrp_area, shipping_point, delivery_priority, shipping_condition, loading_group, transportation_group, route, shipping_type, unloading_point, sto_customer, ship_to_customer, sales_org, distribution_channel, division, commodity_code, local_tax_material_usage, local_tax_material_origin, local_tax_commodity_code, local_tax_material_category, local_tax_produced_in_house, original_stat_del_date, current_stat_del_date, prev_stat_del_date, requested_delivery_date, promised_delivery_date, requested_gi_date, promised_gi_date, delivery_date_on_po, latest_confirmed_date, price_date, route_schedule, route_schedule2, po_line_value, gross_weight, gross_weight_uom, goods_receipt_qty, goods_issue_qty, gr_transaction_type_code, confirmed_qty, open_quantity, open_po_value, over_delivery_tol_pct, under_delivery_tol_pct, plan_delivery_time_days, gr_processing_time_days, delivery_date_change_days, stat_date_vs_original_days, days_overdue, days_to_promised_delivery, confirmed_vs_requested_days, gi_date_change_days, order_age_days, is_deleted, is_return, gr_indicator_flag, delivery_complete_flag_bool, final_invoice_flag_bool, gr_based_invoicing_flag_bool, ers_flag_bool, acknowledge_required_bool, unlimited_overdeliv_flg_bool, complete_delivery_req_bool, is_open_line, is_overdue, is_fully_received, is_confirmed_by_supplier, is_date_changed, is_early_delivery, is_sto_line, remit_to_id, drop_ship_vendor_id, last_goods_receipt_date, purchasing_group_email, purchase_grp1, first_seen_date, first_good_receipt_date, first_completion_date, performance_metric_date, days_late, on_time_lines, late_lines, total_lines, received_qty, external_defect_quantity, ppm, ppm_level, ppm_points, ppm_lower_limit, ppm_upper_limit, delivery_points, total_points, purchase_group_desc, purchase_order_document_date, short_mo_yr, mo_epoch, first_day_mo, last_day_mo, first_completion_date_key, performance_metric_date_key, material_plant_key, storage_allocation_key, pr_created_date_key, pr_release_date_key, pr_required_delivery_date_key, pr_created_date, pr_release_date, pr_required_delivery_date, pr_requisitioner, pr_release_strategy, pr_document_type, pr_release_status, pr_processing_status, pr_quantity, pr_po_line_count, days_pr_to_release, days_release_to_po, pr_to_po_days, has_requisition, is_first_po_for_pr, is_pr_released, pr_is_deleted, company_code_key, cost_center_key, local_currency_code, group_currency_code, exchange_rate_to_local, exchange_rate_to_group, net_order_value_local, net_order_value_group, invoiced_qty, open_grir_qty, open_grir_value_local, open_grir_value_group, grir_age_days, pr_age_days, po_release_date, po_release_date_key, days_po_to_release, is_po_released, is_pr_converted, is_foreign_currency, po_aging_bucket_key, pr_aging_bucket_key, grir_aging_bucket_key, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client
FROM (
WITH stg0 AS (
-- fact_po_order_line: One row per PO line (EKPO: po_number + po_line_number)
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): line_changed_date_key, incoterm_description, payment_baseline_days, ship_to_customer, commodity_code, original_stat_del_date, prev_stat_del_date, requested_gi_date, promised_gi_date, route_schedule2, is_return, gr_indicator_flag, delivery_complete_flag_bool, final_invoice_flag_bool, gr_based_invoicing_flag_bool, ers_flag_bool, acknowledge_required_bool, unlimited_overdeliv_flg_bool, complete_delivery_req_bool, first_seen_date, pr_is_deleted, pr_age_days, po_release_date, po_release_date_key, days_po_to_release, is_po_released, pr_aging_bucket_key
WITH base AS (
  SELECT
    b.po_number AS po_number,
    b.po_line_number AS po_line_number,
    b.plant_code AS plant_code,
    s1.porg_code AS porg_code,
    b.storage_location_code AS storage_location_code,
    s1.doc_type_code AS doc_type_code,
    s6.doc_type_description AS doc_type_description,
    s1.doc_category AS doc_category,
    s1.creation_date AS last_changed_datetime,
    s1.document_date AS purchase_order_document_date,
    s1.currency_code AS currency_code,
    s1.incoterm_code AS incoterm_code,
    s1.incoterm_location AS incoterm_location,
    s1.payment_term_code AS payment_term_code,
    s7.payment_term_desc AS payment_term_desc,
    s1.created_by AS created_by,
    s1.your_reference AS your_reference,
    s1.our_reference AS our_reference,
    s1.company_code AS company_code,
    s1.purchasing_group_code AS purchasing_group_code,
    s1.pricing_procedure AS pricing_procedure,
    s1.condition_doc_number AS condition_doc_number,
    s1.vat_reg_number AS vat_reg_number,
    b.account_assignment_cat AS account_assignment_cat,
    b.item_category AS item_category,
    b.material_description AS material_description,
    b.supplier_material_no AS supplier_material_no,
    b.order_quantity AS order_quantity,
    b.order_uom AS order_uom,
    b.net_price AS net_price,
    b.price_per AS price_per,
    b.net_order_value AS net_order_value,
    b.gross_order_value AS gross_order_value,
    b.material_group AS material_group,
    s8.material_group_desc AS material_group_desc,
    b.purchasing_info_record AS purchasing_info_record,
    b.outline_agreement_no AS outline_agreement_no,
    b.outline_agreement_line AS outline_agreement_line,
    b.pr_number AS pr_number,
    b.pr_line_number AS pr_line_number,
    b.rfq_number AS rfq_number,
    b.rfq_line_number AS rfq_line_number,
    b.supplier_subrange AS supplier_subrange,
    s2.batch_number AS batch_number,
    b.confirmation_ctrl_key AS confirmation_ctrl_key,
    b.price_date_control AS price_date_control,
    b.stock_type AS stock_type,
    b.tax_code AS tax_code,
    b.jurisdiction_code AS jurisdiction_code,
    b.shipping_instruction AS shipping_instruction,
    b.mrp_area AS mrp_area,
    s4.shipping_point AS shipping_point,
    s4.delivery_priority AS delivery_priority,
    s4.shipping_condition AS shipping_condition,
    s4.loading_group AS loading_group,
    s4.transportation_group AS transportation_group,
    s4.route AS route,
    s4.shipping_type AS shipping_type,
    s4.unloading_point AS unloading_point,
    s4.sto_customer AS sto_customer,
    s4.sales_org AS sales_org,
    s4.distribution_channel AS distribution_channel,
    s4.division AS division,
    b.brazil_material_usage AS local_tax_material_usage,
    b.brazil_material_origin AS local_tax_material_origin,
    b.brazil_ncm_code AS local_tax_commodity_code,
    b.brazil_prod_in_house AS local_tax_material_category,
    b.brazil_prod_in_house AS local_tax_produced_in_house,
    s2.delivery_date AS current_stat_del_date,
    s2.delivery_date AS requested_delivery_date,
    s2.delivery_date AS promised_delivery_date,
    s2.delivery_date AS delivery_date_on_po,
    s3.confirmed_delivery_date AS latest_confirmed_date,
    b.price_date AS price_date,
    s2.route_schedule AS route_schedule,
    b.gross_weight AS gross_weight,
    b.gross_weight_uom AS gross_weight_uom,
    s3.confirmed_quantity AS confirmed_qty,
    b.over_delivery_tol_pct AS over_delivery_tol_pct,
    b.under_delivery_tol_pct AS under_delivery_tol_pct,
    b.plan_delivery_time_days AS plan_delivery_time_days,
    b.gr_processing_time_days AS gr_processing_time_days,
    b.drop_ship_vendor_id AS drop_ship_vendor_id,
    s5.last_gr_date AS last_goods_receipt_date,
    s9.purchasing_group_email AS purchasing_group_email,
    s9.purchasing_group_name AS purchase_grp1,
    s10.badat AS pr_created_date,
    s10.frgdt AS pr_release_date,
    s10.lfdat AS pr_required_delivery_date,
    s10.afnam AS pr_requisitioner,
    s10.frgst AS pr_release_strategy,
    s10.bsart AS pr_document_type,
    s10.frgzu AS pr_release_status,
    s10.banpr AS pr_processing_status,
    s10.quantity AS pr_quantity,
    s5.ir_qty AS invoiced_qty,
    s1.supplier_code AS supplier_code,
    s1.supplying_plant_code AS supplying_plant_code,
    b.deletion_flag AS deletion_flag,
    b.material_number AS material_number,
    s5.gr_qty AS goods_receipt_qty,
    s5.gi_qty AS goods_issue_qty,
    s5.gr_movement_type AS gr_transaction_type_code,
    s1.remit_to_id AS remit_to_id,
    s5.first_gr_date AS first_good_receipt_date,
    s5.first_gr_date AS first_completion_date,
    s5.gr_qty AS received_qty
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.purchase_order_line_item') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, po_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.purchase_order_header') t) x WHERE x._rn = 1) s1 ON b.client = s1.client AND b.po_number = s1.po_number
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, po_number, po_line_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.po_schedule_line') t) x WHERE x._rn = 1) s2 ON b.client = s2.client AND b.po_number = s2.po_number AND b.po_line_number = s2.po_line_number
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, po_number, po_line_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.po_vendor_confirmation') t) x WHERE x._rn = 1) s3 ON b.client = s3.client AND b.po_number = s3.po_number AND b.po_line_number = s3.po_line_number
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, po_number, po_line_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.po_shipping_data') t) x WHERE x._rn = 1) s4 ON b.client = s4.client AND b.po_number = s4.po_number AND b.po_line_number = s4.po_line_number
  -- PO history (EKBE) is summed per PO line: transaction type 1 = goods receipt, 2 = invoice receipt, 6 = goods issue (stock transport). Reversal movement types (102, 122, 162) count as negative.
  LEFT JOIN (SELECT client, po_number, po_line_number,
      SUM(CASE WHEN transaction_type_code = '1' THEN CASE WHEN movement_type IN ('102','122','162') THEN -quantity ELSE quantity END END) AS gr_qty,
      SUM(CASE WHEN transaction_type_code = '2' THEN quantity END) AS ir_qty,
      SUM(CASE WHEN transaction_type_code = '6' THEN quantity END) AS gi_qty,
      MIN(CASE WHEN transaction_type_code = '1' AND movement_type NOT IN ('102','122','162') THEN posting_date END) AS first_gr_date,
      MAX(CASE WHEN transaction_type_code = '1' AND movement_type NOT IN ('102','122','162') THEN posting_date END) AS last_gr_date,
      MAX(CASE WHEN transaction_type_code = '1' THEN movement_type END) AS gr_movement_type,
      MAX(dwh_update_date) AS hist_update
    FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.po_history') WHERE COALESCE(is_deleted,false) = false GROUP BY client, po_number, po_line_number) s5 ON b.client = s5.client AND b.po_number = s5.po_number AND b.po_line_number = s5.po_line_number
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.po_document_type_text') t) x WHERE x._rn = 1) s6 ON b.client = s6.client
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.payment_terms_text') t) x WHERE x._rn = 1) s7 ON b.client = s7.client
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, material_group ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_group_text') t) x WHERE x._rn = 1) s8 ON b.client = s8.client AND b.material_group = s8.material_group
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.purchasing_group') t) x WHERE x._rn = 1) s9 ON b.client = s9.client
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY pr_number, pr_line_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.purchase_requisition') t) x WHERE x._rn = 1) s10 ON b.pr_number = s10.pr_number AND b.pr_line_number = s10.pr_line_number
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR GREATEST(b.dwh_update_date, COALESCE(s5.hist_update, b.dwh_update_date)) >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_po_order_line')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
),
fx AS (
  WITH prm AS (SELECT split(:fx_rate_types, ',') AS rt),
  norm AS (
    SELECT r.from_currency, r.to_currency, r.exchange_rate_date, array_position((SELECT rt FROM prm), r.rate_type) AS type_rank,
           CAST(CASE WHEN r.exchange_rate > 0 THEN r.exchange_rate ELSE 1 / NULLIF(abs(r.exchange_rate), 0) END * COALESCE(NULLIF(r.to_factor, 0), 1) / COALESCE(NULLIF(r.from_factor, 0), 1) AS DOUBLE) AS rate
    FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_exchange_rates') r
    WHERE COALESCE(r.is_deleted, false) = false AND r.exchange_rate IS NOT NULL AND r.exchange_rate <> 0
      AND array_contains((SELECT rt FROM prm), r.rate_type)),
  cand AS (
    SELECT n.from_currency AS currency, n.type_rank, n.exchange_rate_date AS rate_date, 1 AS pref, n.rate AS rate
    FROM norm n WHERE n.to_currency = :group_currency AND n.from_currency <> :group_currency
    UNION ALL
    SELECT n.to_currency, n.type_rank, n.exchange_rate_date, 2, 1 / NULLIF(n.rate, 0)
    FROM norm n WHERE n.from_currency = :group_currency AND n.to_currency <> :group_currency),
  ranked AS (SELECT c.*, ROW_NUMBER() OVER (PARTITION BY c.currency ORDER BY c.type_rank, c.rate_date DESC, c.pref) AS rn FROM cand c)
  SELECT currency AS _fx_ccy, rate AS _fx_rate FROM ranked WHERE rn = 1
  UNION ALL
  SELECT CAST(:group_currency AS STRING), CAST(1 AS DOUBLE)
),
cc AS (
  SELECT company_code AS _cc_code, MAX(local_currency_code) AS _cc_ccy
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') WHERE company_code_key > 0 AND COALESCE(is_deleted, false) = false GROUP BY company_code
),
mpp AS (
  SELECT material_number AS _mp_mat, plant_code AS _mp_plant, MAX(standard_price / NULLIF(price_unit, 0)) AS _mp_std
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE material_plant_key > 0 AND is_current AND COALESCE(is_deleted, false) = false GROUP BY material_number, plant_code
)
, c1 AS (
SELECT base.*,
  CONCAT(po_number, ':', po_line_number) AS po_line_primary_key,
  COALESCE(CAST(date_format(purchase_order_document_date,'yyyyMMdd') AS INT),0) AS document_date_key,
  COALESCE(CAST(date_format(last_changed_datetime,'yyyyMMdd') AS INT),0) AS creation_date_key,
  NULL AS line_changed_date_key,
  COALESCE(YEAR(delivery_date_on_po) * 10000 + MONTH(delivery_date_on_po) * 100 + DAY(delivery_date_on_po), 0) AS delivery_date_on_po_key,
  COALESCE(CAST(date_format(current_stat_del_date,'yyyyMMdd') AS INT),0) AS current_stat_del_date_key,
  COALESCE(CAST(date_format(requested_delivery_date,'yyyyMMdd') AS INT),0) AS requested_delivery_date_key,
  COALESCE(CAST(date_format(promised_delivery_date,'yyyyMMdd') AS INT),0) AS promised_delivery_date_key,
  COALESCE(CAST(date_format(latest_confirmed_date,'yyyyMMdd') AS INT),0) AS latest_confirmed_date_key,
  COALESCE(CAST(date_format(price_date,'yyyyMMdd') AS INT),0) AS price_date_key,
  CASE WHEN doc_type_code IN ('UB', 'ZB') THEN 1 ELSE 0 END AS is_stock_transfer,
  CAST(NULL AS VARCHAR(200)) AS incoterm_description,
  NULL AS payment_baseline_days,
  mpp._mp_std AS standard_price,
  CASE WHEN standard_price > 0 THEN (net_price / NULLIF(price_per, 0) * fxg._fx_rate - standard_price) * order_quantity END AS price_variance_amount,
  CASE WHEN NULLIF(TRIM(outline_agreement_no), '') IS NOT NULL THEN 1 ELSE 0 END AS is_on_contract,
  CASE WHEN is_on_contract = 1 THEN net_order_value ELSE 0 END AS on_contract_value,
  NULL AS ship_to_customer,
  NULL AS commodity_code,
  NULL AS original_stat_del_date,
  NULL AS prev_stat_del_date,
  NULL AS requested_gi_date,
  NULL AS promised_gi_date,
  NULL AS route_schedule2,
  net_order_value AS po_line_value,
  CASE WHEN COALESCE(goods_receipt_qty,0) >= order_quantity * (1 - COALESCE(under_delivery_tol_pct,0) / 100.0) THEN 0 ELSE order_quantity - COALESCE(goods_receipt_qty,0) END AS open_quantity,
  open_quantity * net_price / NULLIF(price_per,0) AS open_po_value,
  datediff(promised_delivery_date, requested_delivery_date) AS delivery_date_change_days,
  datediff(current_stat_del_date, original_stat_del_date) AS stat_date_vs_original_days,
  CASE WHEN open_quantity > 0 AND promised_delivery_date < current_date() THEN datediff(current_date(), promised_delivery_date) ELSE 0 END AS days_overdue,
  datediff(promised_delivery_date, current_date()) AS days_to_promised_delivery,
  CASE WHEN COALESCE(confirmed_qty, 0) = 0 THEN NULL ELSE datediff(latest_confirmed_date, requested_delivery_date) END AS confirmed_vs_requested_days,
  CASE WHEN is_stock_transfer = 1 THEN datediff(promised_gi_date, requested_gi_date) END AS gi_date_change_days,
  datediff(current_date(), purchase_order_document_date) AS order_age_days,
  NULL AS is_return,
  NULL AS gr_indicator_flag,
  NULL AS delivery_complete_flag_bool,
  NULL AS final_invoice_flag_bool,
  NULL AS gr_based_invoicing_flag_bool,
  NULL AS ers_flag_bool,
  NULL AS acknowledge_required_bool,
  NULL AS unlimited_overdeliv_flg_bool,
  NULL AS complete_delivery_req_bool,
  CASE WHEN open_quantity > 0 AND COALESCE(LOWER(TRIM(CAST(deletion_flag AS STRING))), 'false') IN ('false', '', '0', 'n') THEN 1 ELSE 0 END AS is_open_line,
  CAST(CASE WHEN is_open_line = 1 AND promised_delivery_date < current_date() THEN 1 ELSE 0 END AS BOOLEAN) AS is_overdue,
  CAST(CASE WHEN goods_receipt_qty >= order_quantity * (1 - COALESCE(under_delivery_tol_pct, 0) / 100.0) THEN 1 ELSE 0 END AS BOOLEAN) AS is_fully_received,
  CAST(CASE WHEN COALESCE(confirmed_qty, 0) > 0 THEN 1 ELSE 0 END AS BOOLEAN) AS is_confirmed_by_supplier,
  CAST(CASE WHEN promised_delivery_date <> requested_delivery_date THEN 1 ELSE 0 END AS BOOLEAN) AS is_date_changed,
  CAST(CASE WHEN promised_delivery_date < requested_delivery_date THEN 1 ELSE 0 END AS BOOLEAN) AS is_early_delivery,
  CAST(is_stock_transfer AS BOOLEAN) AS is_sto_line,
  NULL AS first_seen_date,
  promised_delivery_date AS performance_metric_date,
  datediff(first_completion_date, performance_metric_date) AS days_late,
  CASE WHEN first_completion_date IS NOT NULL AND first_completion_date <= performance_metric_date THEN 1 ELSE 0 END AS on_time_lines,
  CASE WHEN (first_completion_date IS NOT NULL AND first_completion_date > performance_metric_date) OR (first_completion_date IS NULL AND performance_metric_date < current_date()) THEN 1 ELSE 0 END AS late_lines,
  1 AS total_lines,
  CAST(CASE WHEN total_lines = 0 THEN 0 ELSE CAST(on_time_lines AS DECIMAL(18,6)) / total_lines * 50 END AS DECIMAL(5,2)) AS delivery_points,
  CAST(COALESCE(NULLIF(TRIM(purchase_grp1), ''), purchasing_group_code) AS VARCHAR(100)) AS purchase_group_desc,
  date_format(performance_metric_date,'MMM yyyy') AS short_mo_yr,
  DATEDIFF(MONTH, '1970-01-01', first_completion_date) AS mo_epoch,
  trunc(performance_metric_date,'MM') AS first_day_mo,
  last_day(performance_metric_date) AS last_day_mo,
  COALESCE(CAST(date_format(first_completion_date,'yyyyMMdd') AS INT),0) AS first_completion_date_key,
  COALESCE(CAST(date_format(performance_metric_date,'yyyyMMdd') AS INT),0) AS performance_metric_date_key,
  COALESCE(CAST(date_format(pr_created_date,'yyyyMMdd') AS INT),0) AS pr_created_date_key,
  COALESCE(CAST(date_format(pr_release_date,'yyyyMMdd') AS INT),0) AS pr_release_date_key,
  COALESCE(CAST(date_format(pr_required_delivery_date,'yyyyMMdd') AS INT),0) AS pr_required_delivery_date_key,
  datediff(pr_release_date, pr_created_date) AS days_pr_to_release,
  CASE WHEN NULLIF(TRIM(pr_number), '') IS NOT NULL THEN 1 ELSE 0 END AS has_requisition,
  CASE WHEN pr_release_date IS NOT NULL THEN 1 ELSE 0 END AS is_pr_released,
  NULL AS pr_is_deleted,
  cc._cc_ccy AS local_currency_code,
  CAST(:group_currency AS STRING) AS group_currency_code,
  fxg._fx_rate / NULLIF(fxl._fx_rate, 0) AS exchange_rate_to_local,
  fxg._fx_rate AS exchange_rate_to_group,
  net_order_value * exchange_rate_to_local AS net_order_value_local,
  net_order_value * exchange_rate_to_group AS net_order_value_group,
  GREATEST(COALESCE(goods_receipt_qty,0) - COALESCE(invoiced_qty,0), 0) AS open_grir_qty,
  open_grir_qty * net_price / NULLIF(price_per,0) * exchange_rate_to_local AS open_grir_value_local,
  open_grir_qty * net_price / NULLIF(price_per,0) * exchange_rate_to_group AS open_grir_value_group,
  CASE WHEN COALESCE(goods_receipt_qty,0) > COALESCE(invoiced_qty,0) THEN datediff(current_date(), last_goods_receipt_date) END AS grir_age_days,
  NULL AS pr_age_days,
  NULL AS po_release_date,
  NULL AS po_release_date_key,
  NULL AS days_po_to_release,
  NULL AS is_po_released,
  CASE WHEN po_number IS NOT NULL THEN 1 ELSE 0 END AS is_pr_converted,
  CASE WHEN currency_code <> local_currency_code THEN 1 ELSE 0 END AS is_foreign_currency,
  COALESCE(CAST(date_format(original_stat_del_date,'yyyyMMdd') AS INT),0) AS original_stat_del_date_key,
  COALESCE(CAST(date_format(requested_gi_date,'yyyyMMdd') AS INT),0) AS requested_gi_date_key,
  COALESCE(CAST(date_format(promised_gi_date,'yyyyMMdd') AS INT),0) AS promised_gi_date_key,
  datediff(first_good_receipt_date, purchase_order_document_date) AS lead_time_days,
  CASE WHEN on_time_lines = 1 AND is_fully_received = 1 THEN 1 ELSE 0 END AS is_on_time_in_full
FROM base
LEFT JOIN cc ON cc._cc_code = base.company_code
LEFT JOIN fx fxg ON fxg._fx_ccy = base.currency_code
LEFT JOIN fx fxl ON fxl._fx_ccy = cc._cc_ccy
LEFT JOIN mpp ON mpp._mp_mat = base.material_number AND mpp._mp_plant = base.plant_code
) SELECT c1.*,
  COUNT(*) OVER (PARTITION BY pr_number, pr_line_number) AS pr_po_line_count,
  CASE WHEN has_requisition = 1 AND ROW_NUMBER() OVER (PARTITION BY pr_number, pr_line_number ORDER BY purchase_order_document_date, po_number, po_line_number) = 1 THEN 1 ELSE 0 END AS is_first_po_for_pr,
  CASE WHEN is_first_po_for_pr = 1 THEN datediff(purchase_order_document_date, pr_release_date) END AS days_release_to_po,
  CASE WHEN is_first_po_for_pr = 1 THEN datediff(purchase_order_document_date, pr_created_date) END AS pr_to_po_days
FROM c1
),
dfx AS (
  SELECT material_plant_code AS _d_plant, material_number AS _d_mat, trunc(request_date, 'MM') AS _d_month, SUM(external_defect_qty) AS _d_qty
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_quality_notification') WHERE COALESCE(is_deleted, false) = false AND request_date IS NOT NULL GROUP BY material_plant_code, material_number, trunc(request_date, 'MM')
),
bands AS (SELECT * FROM VALUES
  (CAST(0 AS DOUBLE), CAST(100 AS DOUBLE), CAST(50 AS DOUBLE), 'A: up to 100 PPM'),
  (CAST(100 AS DOUBLE), CAST(500 AS DOUBLE), CAST(40 AS DOUBLE), 'B: 100 to 500 PPM'),
  (CAST(500 AS DOUBLE), CAST(1000 AS DOUBLE), CAST(30 AS DOUBLE), 'C: 500 to 1,000 PPM'),
  (CAST(1000 AS DOUBLE), CAST(5000 AS DOUBLE), CAST(20 AS DOUBLE), 'D: 1,000 to 5,000 PPM'),
  (CAST(5000 AS DOUBLE), CAST(1000000000 AS DOUBLE), CAST(0 AS DOUBLE), 'E: above 5,000 PPM')
  AS b(_lo, _hi, _pts, _name)),
ab AS (SELECT aging_bucket_key AS _ab_key, days_from AS _ab_from, days_to AS _ab_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') WHERE aging_bucket_key > 0 AND COALESCE(is_deleted, false) = false),
k1 AS (
  SELECT stg0.*, trunc(stg0.first_good_receipt_date, 'MM') AS _gr_month,
    CASE WHEN stg0.received_qty > 0 AND stg0.first_good_receipt_date IS NOT NULL
         THEN COALESCE(d._d_qty, 0) * stg0.received_qty / NULLIF(SUM(CASE WHEN stg0.received_qty > 0 AND stg0.first_good_receipt_date IS NOT NULL THEN stg0.received_qty END) OVER (PARTITION BY stg0.plant_code, stg0.material_number, trunc(stg0.first_good_receipt_date, 'MM')), 0) END AS external_defect_quantity
  FROM stg0 LEFT JOIN dfx d ON d._d_plant = stg0.plant_code AND d._d_mat = stg0.material_number AND d._d_month = trunc(stg0.first_good_receipt_date, 'MM')
),
k2 AS (
  SELECT k1.*, SUM(k1.external_defect_quantity) OVER (PARTITION BY k1.supplier_code, k1._gr_month)
               / NULLIF(SUM(CASE WHEN k1.external_defect_quantity IS NOT NULL THEN k1.received_qty END) OVER (PARTITION BY k1.supplier_code, k1._gr_month), 0) * 1000000 AS ppm
  FROM k1
),
stg AS (
  SELECT k2.*, b._name AS ppm_level, b._lo AS ppm_lower_limit, b._hi AS ppm_upper_limit, b._pts AS ppm_points,
         COALESCE(k2.delivery_points, 0) + COALESCE(b._pts, 0) AS total_points,
         a1._ab_key AS po_aging_bucket_key, a3._ab_key AS grir_aging_bucket_key, CAST(NULL AS BIGINT) AS pr_aging_bucket_key
  FROM k2 LEFT JOIN bands b ON k2.ppm >= b._lo AND k2.ppm < b._hi
  LEFT JOIN ab a1 ON k2.is_open_line = 1 AND k2.order_age_days BETWEEN a1._ab_from AND a1._ab_to
  LEFT JOIN ab a3 ON k2.grir_age_days BETWEEN a3._ab_from AND a3._ab_to
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.po_line_primary_key ORDER BY stg.po_line_primary_key) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.po_line_primary_key AS STRING) AS po_line_primary_key,
    CAST(s.po_number AS STRING) AS po_number,
    CAST(s.po_line_number AS STRING) AS po_line_number,
    CAST(COALESCE(f3._fk, -1) AS BIGINT) AS vendor_key,
    CAST(COALESCE(f4._fk, -1) AS BIGINT) AS material_key,
    CAST(-1 AS BIGINT) AS porg_key,
    CAST(COALESCE(f6._fk, -1) AS BIGINT) AS plant_key,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.supplier_code AS STRING) AS supplier_code,
    CAST(s.porg_code AS STRING) AS porg_code,
    CAST(s.storage_location_code AS STRING) AS storage_location_code,
    CAST(s.document_date_key AS INT) AS document_date_key,
    CAST(s.creation_date_key AS INT) AS creation_date_key,
    CAST(s.line_changed_date_key AS INT) AS line_changed_date_key,
    CAST(s.delivery_date_on_po_key AS INT) AS delivery_date_on_po_key,
    CAST(s.original_stat_del_date_key AS INT) AS original_stat_del_date_key,
    CAST(s.current_stat_del_date_key AS INT) AS current_stat_del_date_key,
    CAST(s.requested_delivery_date_key AS INT) AS requested_delivery_date_key,
    CAST(s.promised_delivery_date_key AS INT) AS promised_delivery_date_key,
    CAST(s.requested_gi_date_key AS INT) AS requested_gi_date_key,
    CAST(s.promised_gi_date_key AS INT) AS promised_gi_date_key,
    CAST(s.latest_confirmed_date_key AS INT) AS latest_confirmed_date_key,
    CAST(s.price_date_key AS INT) AS price_date_key,
    CAST(s.doc_type_code AS STRING) AS doc_type_code,
    CAST(s.doc_type_description AS STRING) AS doc_type_description,
    CAST(s.is_stock_transfer AS BOOLEAN) AS is_stock_transfer,
    CAST(s.doc_category AS STRING) AS doc_category,
    CAST(s.last_changed_datetime AS TIMESTAMP) AS last_changed_datetime,
    CAST(s.supplying_plant_code AS STRING) AS supplying_plant_code,
    CAST(s.currency_code AS STRING) AS currency_code,
    CAST(s.incoterm_code AS STRING) AS incoterm_code,
    CAST(s.incoterm_description AS STRING) AS incoterm_description,
    CAST(s.incoterm_location AS STRING) AS incoterm_location,
    CAST(s.payment_term_code AS STRING) AS payment_term_code,
    CAST(s.payment_term_desc AS STRING) AS payment_term_desc,
    CAST(s.payment_baseline_days AS INT) AS payment_baseline_days,
    CAST(s.created_by AS STRING) AS created_by,
    CAST(s.your_reference AS STRING) AS your_reference,
    CAST(s.our_reference AS STRING) AS our_reference,
    CAST(s.company_code AS STRING) AS company_code,
    CAST(s.purchasing_group_code AS STRING) AS purchasing_group_code,
    CAST(s.pricing_procedure AS STRING) AS pricing_procedure,
    CAST(s.condition_doc_number AS STRING) AS condition_doc_number,
    CAST(s.vat_reg_number AS STRING) AS vat_reg_number,
    CAST(s.account_assignment_cat AS STRING) AS account_assignment_cat,
    CAST(s.item_category AS STRING) AS item_category,
    CAST(s.deletion_flag AS STRING) AS deletion_flag,
    CAST(s.material_number AS STRING) AS material_number,
    CAST(s.material_description AS STRING) AS material_description,
    CAST(s.supplier_material_no AS STRING) AS supplier_material_no,
    CAST(s.order_quantity AS DECIMAL(13,3)) AS order_quantity,
    CAST(s.order_uom AS STRING) AS order_uom,
    CAST(s.net_price AS DECIMAL(13,2)) AS net_price,
    CAST(s.price_per AS DECIMAL(5,0)) AS price_per,
    CAST(s.net_order_value AS DECIMAL(15,2)) AS net_order_value,
    CAST(s.standard_price AS DECIMAL(13,4)) AS standard_price,
    CAST(s.price_variance_amount AS DECIMAL(15,2)) AS price_variance_amount,
    CAST(s.is_on_contract AS BOOLEAN) AS is_on_contract,
    CAST(s.on_contract_value AS DECIMAL(15,2)) AS on_contract_value,
    CAST(s.lead_time_days AS INT) AS lead_time_days,
    CAST(s.is_on_time_in_full AS BOOLEAN) AS is_on_time_in_full,
    CAST(s.gross_order_value AS DECIMAL(15,2)) AS gross_order_value,
    CAST(s.material_group AS STRING) AS material_group,
    CAST(s.material_group_desc AS STRING) AS material_group_desc,
    CAST(s.purchasing_info_record AS STRING) AS purchasing_info_record,
    CAST(s.outline_agreement_no AS STRING) AS outline_agreement_no,
    CAST(s.outline_agreement_line AS STRING) AS outline_agreement_line,
    CAST(s.pr_number AS STRING) AS pr_number,
    CAST(s.pr_line_number AS STRING) AS pr_line_number,
    CAST(s.rfq_number AS STRING) AS rfq_number,
    CAST(s.rfq_line_number AS STRING) AS rfq_line_number,
    CAST(s.supplier_subrange AS STRING) AS supplier_subrange,
    CAST(s.batch_number AS STRING) AS batch_number,
    CAST(s.confirmation_ctrl_key AS STRING) AS confirmation_ctrl_key,
    CAST(s.price_date_control AS STRING) AS price_date_control,
    CAST(s.stock_type AS STRING) AS stock_type,
    CAST(s.tax_code AS STRING) AS tax_code,
    CAST(s.jurisdiction_code AS STRING) AS jurisdiction_code,
    CAST(s.shipping_instruction AS STRING) AS shipping_instruction,
    CAST(s.mrp_area AS STRING) AS mrp_area,
    CAST(s.shipping_point AS STRING) AS shipping_point,
    CAST(s.delivery_priority AS STRING) AS delivery_priority,
    CAST(s.shipping_condition AS STRING) AS shipping_condition,
    CAST(s.loading_group AS STRING) AS loading_group,
    CAST(s.transportation_group AS STRING) AS transportation_group,
    CAST(s.route AS STRING) AS route,
    CAST(s.shipping_type AS STRING) AS shipping_type,
    CAST(s.unloading_point AS STRING) AS unloading_point,
    CAST(s.sto_customer AS STRING) AS sto_customer,
    CAST(s.ship_to_customer AS STRING) AS ship_to_customer,
    CAST(s.sales_org AS STRING) AS sales_org,
    CAST(s.distribution_channel AS STRING) AS distribution_channel,
    CAST(s.division AS STRING) AS division,
    CAST(s.commodity_code AS STRING) AS commodity_code,
    CAST(s.local_tax_material_usage AS STRING) AS local_tax_material_usage,
    CAST(s.local_tax_material_origin AS STRING) AS local_tax_material_origin,
    CAST(s.local_tax_commodity_code AS STRING) AS local_tax_commodity_code,
    CAST(s.local_tax_material_category AS STRING) AS local_tax_material_category,
    CAST(s.local_tax_produced_in_house AS BOOLEAN) AS local_tax_produced_in_house,
    CAST(s.original_stat_del_date AS DATE) AS original_stat_del_date,
    CAST(s.current_stat_del_date AS DATE) AS current_stat_del_date,
    CAST(s.prev_stat_del_date AS DATE) AS prev_stat_del_date,
    CAST(s.requested_delivery_date AS DATE) AS requested_delivery_date,
    CAST(s.promised_delivery_date AS DATE) AS promised_delivery_date,
    CAST(s.requested_gi_date AS DATE) AS requested_gi_date,
    CAST(s.promised_gi_date AS DATE) AS promised_gi_date,
    CAST(s.delivery_date_on_po AS DATE) AS delivery_date_on_po,
    CAST(s.latest_confirmed_date AS DATE) AS latest_confirmed_date,
    CAST(s.price_date AS DATE) AS price_date,
    CAST(s.route_schedule AS STRING) AS route_schedule,
    CAST(s.route_schedule2 AS STRING) AS route_schedule2,
    CAST(s.po_line_value AS DECIMAL(18,2)) AS po_line_value,
    CAST(s.gross_weight AS DECIMAL(13,3)) AS gross_weight,
    CAST(s.gross_weight_uom AS STRING) AS gross_weight_uom,
    CAST(s.goods_receipt_qty AS DECIMAL(13,3)) AS goods_receipt_qty,
    CAST(s.goods_issue_qty AS DECIMAL(13,3)) AS goods_issue_qty,
    CAST(s.gr_transaction_type_code AS STRING) AS gr_transaction_type_code,
    CAST(s.confirmed_qty AS DECIMAL(13,3)) AS confirmed_qty,
    CAST(s.open_quantity AS DECIMAL(13,3)) AS open_quantity,
    CAST(s.open_po_value AS DECIMAL(18,2)) AS open_po_value,
    CAST(s.over_delivery_tol_pct AS DECIMAL(3,1)) AS over_delivery_tol_pct,
    CAST(s.under_delivery_tol_pct AS DECIMAL(3,1)) AS under_delivery_tol_pct,
    CAST(s.plan_delivery_time_days AS INT) AS plan_delivery_time_days,
    CAST(s.gr_processing_time_days AS INT) AS gr_processing_time_days,
    CAST(s.delivery_date_change_days AS INT) AS delivery_date_change_days,
    CAST(s.stat_date_vs_original_days AS INT) AS stat_date_vs_original_days,
    CAST(s.days_overdue AS INT) AS days_overdue,
    CAST(s.days_to_promised_delivery AS INT) AS days_to_promised_delivery,
    CAST(s.confirmed_vs_requested_days AS INT) AS confirmed_vs_requested_days,
    CAST(s.gi_date_change_days AS INT) AS gi_date_change_days,
    CAST(s.order_age_days AS INT) AS order_age_days,
    CAST(s.is_return AS BOOLEAN) AS is_return,
    CAST(s.gr_indicator_flag AS BOOLEAN) AS gr_indicator_flag,
    CAST(s.delivery_complete_flag_bool AS BOOLEAN) AS delivery_complete_flag_bool,
    CAST(s.final_invoice_flag_bool AS BOOLEAN) AS final_invoice_flag_bool,
    CAST(s.gr_based_invoicing_flag_bool AS BOOLEAN) AS gr_based_invoicing_flag_bool,
    CAST(s.ers_flag_bool AS BOOLEAN) AS ers_flag_bool,
    CAST(s.acknowledge_required_bool AS BOOLEAN) AS acknowledge_required_bool,
    CAST(s.unlimited_overdeliv_flg_bool AS BOOLEAN) AS unlimited_overdeliv_flg_bool,
    CAST(s.complete_delivery_req_bool AS BOOLEAN) AS complete_delivery_req_bool,
    CAST(s.is_open_line AS BOOLEAN) AS is_open_line,
    CAST(s.is_overdue AS BOOLEAN) AS is_overdue,
    CAST(s.is_fully_received AS BOOLEAN) AS is_fully_received,
    CAST(s.is_confirmed_by_supplier AS BOOLEAN) AS is_confirmed_by_supplier,
    CAST(s.is_date_changed AS BOOLEAN) AS is_date_changed,
    CAST(s.is_early_delivery AS BOOLEAN) AS is_early_delivery,
    CAST(s.is_sto_line AS BOOLEAN) AS is_sto_line,
    CAST(s.remit_to_id AS STRING) AS remit_to_id,
    CAST(s.drop_ship_vendor_id AS STRING) AS drop_ship_vendor_id,
    CAST(s.last_goods_receipt_date AS DATE) AS last_goods_receipt_date,
    CAST(s.purchasing_group_email AS STRING) AS purchasing_group_email,
    CAST(s.purchase_grp1 AS STRING) AS purchase_grp1,
    CAST(s.first_seen_date AS DATE) AS first_seen_date,
    CAST(s.first_good_receipt_date AS DATE) AS first_good_receipt_date,
    CAST(s.first_completion_date AS DATE) AS first_completion_date,
    CAST(s.performance_metric_date AS DATE) AS performance_metric_date,
    CAST(s.days_late AS INT) AS days_late,
    CAST(s.on_time_lines AS INT) AS on_time_lines,
    CAST(s.late_lines AS INT) AS late_lines,
    CAST(s.total_lines AS INT) AS total_lines,
    CAST(s.received_qty AS DECIMAL(13,3)) AS received_qty,
    CAST(s.external_defect_quantity AS DECIMAL(13,3)) AS external_defect_quantity,
    CAST(s.ppm AS DECIMAL(18,2)) AS ppm,
    CAST(s.ppm_level AS STRING) AS ppm_level,
    CAST(s.ppm_points AS DECIMAL(9,2)) AS ppm_points,
    CAST(s.ppm_lower_limit AS DECIMAL(18,2)) AS ppm_lower_limit,
    CAST(s.ppm_upper_limit AS DECIMAL(18,2)) AS ppm_upper_limit,
    CAST(s.delivery_points AS DECIMAL(5,2)) AS delivery_points,
    CAST(s.total_points AS DECIMAL(9,2)) AS total_points,
    CAST(s.purchase_group_desc AS STRING) AS purchase_group_desc,
    CAST(s.purchase_order_document_date AS DATE) AS purchase_order_document_date,
    CAST(s.short_mo_yr AS STRING) AS short_mo_yr,
    CAST(s.mo_epoch AS INT) AS mo_epoch,
    CAST(s.first_day_mo AS DATE) AS first_day_mo,
    CAST(s.last_day_mo AS DATE) AS last_day_mo,
    CAST(s.first_completion_date_key AS INT) AS first_completion_date_key,
    CAST(s.performance_metric_date_key AS INT) AS performance_metric_date_key,
    CAST(COALESCE(f178._fk, -1) AS BIGINT) AS material_plant_key,
    CAST(COALESCE(f179._fk, -1) AS BIGINT) AS storage_allocation_key,
    CAST(s.pr_created_date_key AS INT) AS pr_created_date_key,
    CAST(s.pr_release_date_key AS INT) AS pr_release_date_key,
    CAST(s.pr_required_delivery_date_key AS INT) AS pr_required_delivery_date_key,
    CAST(s.pr_created_date AS DATE) AS pr_created_date,
    CAST(s.pr_release_date AS DATE) AS pr_release_date,
    CAST(s.pr_required_delivery_date AS DATE) AS pr_required_delivery_date,
    CAST(s.pr_requisitioner AS STRING) AS pr_requisitioner,
    CAST(s.pr_release_strategy AS STRING) AS pr_release_strategy,
    CAST(s.pr_document_type AS STRING) AS pr_document_type,
    CAST(s.pr_release_status AS STRING) AS pr_release_status,
    CAST(s.pr_processing_status AS STRING) AS pr_processing_status,
    CAST(s.pr_quantity AS DECIMAL(13,3)) AS pr_quantity,
    CAST(s.pr_po_line_count AS INT) AS pr_po_line_count,
    CAST(s.days_pr_to_release AS INT) AS days_pr_to_release,
    CAST(s.days_release_to_po AS INT) AS days_release_to_po,
    CAST(s.pr_to_po_days AS INT) AS pr_to_po_days,
    CAST(s.has_requisition AS BOOLEAN) AS has_requisition,
    CAST(s.is_first_po_for_pr AS BOOLEAN) AS is_first_po_for_pr,
    CAST(s.is_pr_released AS BOOLEAN) AS is_pr_released,
    CAST(s.pr_is_deleted AS BOOLEAN) AS pr_is_deleted,
    CAST(COALESCE(f200._fk, -1) AS BIGINT) AS company_code_key,
    CAST(-1 AS BIGINT) AS cost_center_key,
    CAST(s.local_currency_code AS STRING) AS local_currency_code,
    CAST(s.group_currency_code AS STRING) AS group_currency_code,
    CAST(s.exchange_rate_to_local AS DECIMAL(18,6)) AS exchange_rate_to_local,
    CAST(s.exchange_rate_to_group AS DECIMAL(18,6)) AS exchange_rate_to_group,
    CAST(s.net_order_value_local AS DECIMAL(18,2)) AS net_order_value_local,
    CAST(s.net_order_value_group AS DECIMAL(18,2)) AS net_order_value_group,
    CAST(s.invoiced_qty AS DECIMAL(13,3)) AS invoiced_qty,
    CAST(s.open_grir_qty AS DECIMAL(13,3)) AS open_grir_qty,
    CAST(s.open_grir_value_local AS DECIMAL(18,2)) AS open_grir_value_local,
    CAST(s.open_grir_value_group AS DECIMAL(18,2)) AS open_grir_value_group,
    CAST(s.grir_age_days AS INT) AS grir_age_days,
    CAST(s.pr_age_days AS INT) AS pr_age_days,
    CAST(s.po_release_date AS DATE) AS po_release_date,
    CAST(s.po_release_date_key AS INT) AS po_release_date_key,
    CAST(s.days_po_to_release AS INT) AS days_po_to_release,
    CAST(s.is_po_released AS BOOLEAN) AS is_po_released,
    CAST(s.is_pr_converted AS BOOLEAN) AS is_pr_converted,
    CAST(s.is_foreign_currency AS BOOLEAN) AS is_foreign_currency,
    CAST(s.po_aging_bucket_key AS BIGINT) AS po_aging_bucket_key,
    CAST(s.pr_aging_bucket_key AS BIGINT) AS pr_aging_bucket_key,
    CAST(s.grir_aging_bucket_key AS BIGINT) AS grir_aging_bucket_key
  FROM dedup s
  
LEFT JOIN (SELECT vendor_key AS _fk, vendor_code AS _d_vendor_code, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') WHERE NOT is_deleted) f3 ON s.supplier_code <=> f3._d_vendor_code AND COALESCE(COALESCE(s.purchase_order_document_date, CAST(s.last_changed_datetime AS DATE)), CURRENT_DATE()) >= f3._eff_from AND COALESCE(COALESCE(s.purchase_order_document_date, CAST(s.last_changed_datetime AS DATE)), CURRENT_DATE()) < f3._eff_to  LEFT JOIN (SELECT material_key AS _fk, material_number AS _d_material_number, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') WHERE NOT is_deleted) f4 ON s.material_number <=> f4._d_material_number AND COALESCE(COALESCE(s.purchase_order_document_date, CAST(s.last_changed_datetime AS DATE)), CURRENT_DATE()) >= f4._eff_from AND COALESCE(COALESCE(s.purchase_order_document_date, CAST(s.last_changed_datetime AS DATE)), CURRENT_DATE()) < f4._eff_to  LEFT JOIN (SELECT MIN(plant_key) AS _fk, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') WHERE NOT is_deleted GROUP BY plant_code) f6 ON s.plant_code <=> f6._d_plant_code  LEFT JOIN (SELECT material_plant_key AS _fk, material_number AS _d_material_number, plant_code AS _d_plant_code, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE NOT is_deleted) f178 ON s.material_number <=> f178._d_material_number AND s.plant_code <=> f178._d_plant_code AND COALESCE(COALESCE(s.purchase_order_document_date, CAST(s.last_changed_datetime AS DATE)), CURRENT_DATE()) >= f178._eff_from AND COALESCE(COALESCE(s.purchase_order_document_date, CAST(s.last_changed_datetime AS DATE)), CURRENT_DATE()) < f178._eff_to  LEFT JOIN (SELECT MIN(storage_allocation_key) AS _fk, plant_code AS _d_plant_code, storage_location_code AS _d_storage_location_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_storage_allocation') WHERE NOT is_deleted GROUP BY plant_code, storage_location_code) f179 ON s.plant_code <=> f179._d_plant_code AND s.storage_location_code <=> f179._d_storage_location_code  LEFT JOIN (SELECT MIN(company_code_key) AS _fk, company_code AS _d_company_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') WHERE NOT is_deleted GROUP BY company_code) f200 ON s.company_code <=> f200._d_company_code
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(po_number AS STRING), '~'), COALESCE(CAST(po_line_number AS STRING), '~'), COALESCE(CAST(vendor_key AS STRING), '~'), COALESCE(CAST(material_key AS STRING), '~'), COALESCE(CAST(porg_key AS STRING), '~'), COALESCE(CAST(plant_key AS STRING), '~'), COALESCE(CAST(plant_code AS STRING), '~'), COALESCE(CAST(supplier_code AS STRING), '~'), COALESCE(CAST(porg_code AS STRING), '~'), COALESCE(CAST(storage_location_code AS STRING), '~'), COALESCE(CAST(document_date_key AS STRING), '~'), COALESCE(CAST(creation_date_key AS STRING), '~'), COALESCE(CAST(line_changed_date_key AS STRING), '~'), COALESCE(CAST(delivery_date_on_po_key AS STRING), '~'), COALESCE(CAST(original_stat_del_date_key AS STRING), '~'), COALESCE(CAST(current_stat_del_date_key AS STRING), '~'), COALESCE(CAST(requested_delivery_date_key AS STRING), '~'), COALESCE(CAST(promised_delivery_date_key AS STRING), '~'), COALESCE(CAST(requested_gi_date_key AS STRING), '~'), COALESCE(CAST(promised_gi_date_key AS STRING), '~'), COALESCE(CAST(latest_confirmed_date_key AS STRING), '~'), COALESCE(CAST(price_date_key AS STRING), '~'), COALESCE(CAST(doc_type_code AS STRING), '~'), COALESCE(CAST(doc_type_description AS STRING), '~'), COALESCE(CAST(is_stock_transfer AS STRING), '~'), COALESCE(CAST(doc_category AS STRING), '~'), COALESCE(CAST(last_changed_datetime AS STRING), '~'), COALESCE(CAST(supplying_plant_code AS STRING), '~'), COALESCE(CAST(currency_code AS STRING), '~'), COALESCE(CAST(incoterm_code AS STRING), '~'), COALESCE(CAST(incoterm_description AS STRING), '~'), COALESCE(CAST(incoterm_location AS STRING), '~'), COALESCE(CAST(payment_term_code AS STRING), '~'), COALESCE(CAST(payment_term_desc AS STRING), '~'), COALESCE(CAST(payment_baseline_days AS STRING), '~'), COALESCE(CAST(created_by AS STRING), '~'), COALESCE(CAST(your_reference AS STRING), '~'), COALESCE(CAST(our_reference AS STRING), '~'), COALESCE(CAST(company_code AS STRING), '~'), COALESCE(CAST(purchasing_group_code AS STRING), '~'), COALESCE(CAST(pricing_procedure AS STRING), '~'), COALESCE(CAST(condition_doc_number AS STRING), '~'), COALESCE(CAST(vat_reg_number AS STRING), '~'), COALESCE(CAST(account_assignment_cat AS STRING), '~'), COALESCE(CAST(item_category AS STRING), '~'), COALESCE(CAST(deletion_flag AS STRING), '~'), COALESCE(CAST(material_number AS STRING), '~'), COALESCE(CAST(material_description AS STRING), '~'), COALESCE(CAST(supplier_material_no AS STRING), '~'), COALESCE(CAST(order_quantity AS STRING), '~'), COALESCE(CAST(order_uom AS STRING), '~'), COALESCE(CAST(net_price AS STRING), '~'), COALESCE(CAST(price_per AS STRING), '~'), COALESCE(CAST(net_order_value AS STRING), '~'), COALESCE(CAST(standard_price AS STRING), '~'), COALESCE(CAST(price_variance_amount AS STRING), '~'), COALESCE(CAST(is_on_contract AS STRING), '~'), COALESCE(CAST(on_contract_value AS STRING), '~'), COALESCE(CAST(lead_time_days AS STRING), '~'), COALESCE(CAST(is_on_time_in_full AS STRING), '~'), COALESCE(CAST(gross_order_value AS STRING), '~'), COALESCE(CAST(material_group AS STRING), '~'), COALESCE(CAST(material_group_desc AS STRING), '~'), COALESCE(CAST(purchasing_info_record AS STRING), '~'), COALESCE(CAST(outline_agreement_no AS STRING), '~'), COALESCE(CAST(outline_agreement_line AS STRING), '~'), COALESCE(CAST(pr_number AS STRING), '~'), COALESCE(CAST(pr_line_number AS STRING), '~'), COALESCE(CAST(rfq_number AS STRING), '~'), COALESCE(CAST(rfq_line_number AS STRING), '~'), COALESCE(CAST(supplier_subrange AS STRING), '~'), COALESCE(CAST(batch_number AS STRING), '~'), COALESCE(CAST(confirmation_ctrl_key AS STRING), '~'), COALESCE(CAST(price_date_control AS STRING), '~'), COALESCE(CAST(stock_type AS STRING), '~'), COALESCE(CAST(tax_code AS STRING), '~'), COALESCE(CAST(jurisdiction_code AS STRING), '~'), COALESCE(CAST(shipping_instruction AS STRING), '~'), COALESCE(CAST(mrp_area AS STRING), '~'), COALESCE(CAST(shipping_point AS STRING), '~'), COALESCE(CAST(delivery_priority AS STRING), '~'), COALESCE(CAST(shipping_condition AS STRING), '~'), COALESCE(CAST(loading_group AS STRING), '~'), COALESCE(CAST(transportation_group AS STRING), '~'), COALESCE(CAST(route AS STRING), '~'), COALESCE(CAST(shipping_type AS STRING), '~'), COALESCE(CAST(unloading_point AS STRING), '~'), COALESCE(CAST(sto_customer AS STRING), '~'), COALESCE(CAST(ship_to_customer AS STRING), '~'), COALESCE(CAST(sales_org AS STRING), '~'), COALESCE(CAST(distribution_channel AS STRING), '~'), COALESCE(CAST(division AS STRING), '~'), COALESCE(CAST(commodity_code AS STRING), '~'), COALESCE(CAST(local_tax_material_usage AS STRING), '~'), COALESCE(CAST(local_tax_material_origin AS STRING), '~'), COALESCE(CAST(local_tax_commodity_code AS STRING), '~'), COALESCE(CAST(local_tax_material_category AS STRING), '~'), COALESCE(CAST(local_tax_produced_in_house AS STRING), '~'), COALESCE(CAST(original_stat_del_date AS STRING), '~'), COALESCE(CAST(current_stat_del_date AS STRING), '~'), COALESCE(CAST(prev_stat_del_date AS STRING), '~'), COALESCE(CAST(requested_delivery_date AS STRING), '~'), COALESCE(CAST(promised_delivery_date AS STRING), '~'), COALESCE(CAST(requested_gi_date AS STRING), '~'), COALESCE(CAST(promised_gi_date AS STRING), '~'), COALESCE(CAST(delivery_date_on_po AS STRING), '~'), COALESCE(CAST(latest_confirmed_date AS STRING), '~'), COALESCE(CAST(price_date AS STRING), '~'), COALESCE(CAST(route_schedule AS STRING), '~'), COALESCE(CAST(route_schedule2 AS STRING), '~'), COALESCE(CAST(po_line_value AS STRING), '~'), COALESCE(CAST(gross_weight AS STRING), '~'), COALESCE(CAST(gross_weight_uom AS STRING), '~'), COALESCE(CAST(goods_receipt_qty AS STRING), '~'), COALESCE(CAST(goods_issue_qty AS STRING), '~'), COALESCE(CAST(gr_transaction_type_code AS STRING), '~'), COALESCE(CAST(confirmed_qty AS STRING), '~'), COALESCE(CAST(open_quantity AS STRING), '~'), COALESCE(CAST(open_po_value AS STRING), '~'), COALESCE(CAST(over_delivery_tol_pct AS STRING), '~'), COALESCE(CAST(under_delivery_tol_pct AS STRING), '~'), COALESCE(CAST(plan_delivery_time_days AS STRING), '~'), COALESCE(CAST(gr_processing_time_days AS STRING), '~'), COALESCE(CAST(delivery_date_change_days AS STRING), '~'), COALESCE(CAST(stat_date_vs_original_days AS STRING), '~'), COALESCE(CAST(days_overdue AS STRING), '~'), COALESCE(CAST(days_to_promised_delivery AS STRING), '~'), COALESCE(CAST(confirmed_vs_requested_days AS STRING), '~'), COALESCE(CAST(gi_date_change_days AS STRING), '~'), COALESCE(CAST(order_age_days AS STRING), '~'), COALESCE(CAST(is_return AS STRING), '~'), COALESCE(CAST(gr_indicator_flag AS STRING), '~'), COALESCE(CAST(delivery_complete_flag_bool AS STRING), '~'), COALESCE(CAST(final_invoice_flag_bool AS STRING), '~'), COALESCE(CAST(gr_based_invoicing_flag_bool AS STRING), '~'), COALESCE(CAST(ers_flag_bool AS STRING), '~'), COALESCE(CAST(acknowledge_required_bool AS STRING), '~'), COALESCE(CAST(unlimited_overdeliv_flg_bool AS STRING), '~'), COALESCE(CAST(complete_delivery_req_bool AS STRING), '~'), COALESCE(CAST(is_open_line AS STRING), '~'), COALESCE(CAST(is_overdue AS STRING), '~'), COALESCE(CAST(is_fully_received AS STRING), '~'), COALESCE(CAST(is_confirmed_by_supplier AS STRING), '~'), COALESCE(CAST(is_date_changed AS STRING), '~'), COALESCE(CAST(is_early_delivery AS STRING), '~'), COALESCE(CAST(is_sto_line AS STRING), '~'), COALESCE(CAST(remit_to_id AS STRING), '~'), COALESCE(CAST(drop_ship_vendor_id AS STRING), '~'), COALESCE(CAST(last_goods_receipt_date AS STRING), '~'), COALESCE(CAST(purchasing_group_email AS STRING), '~'), COALESCE(CAST(purchase_grp1 AS STRING), '~'), COALESCE(CAST(first_seen_date AS STRING), '~'), COALESCE(CAST(first_good_receipt_date AS STRING), '~'), COALESCE(CAST(first_completion_date AS STRING), '~'), COALESCE(CAST(performance_metric_date AS STRING), '~'), COALESCE(CAST(days_late AS STRING), '~'), COALESCE(CAST(on_time_lines AS STRING), '~'), COALESCE(CAST(late_lines AS STRING), '~'), COALESCE(CAST(total_lines AS STRING), '~'), COALESCE(CAST(received_qty AS STRING), '~'), COALESCE(CAST(external_defect_quantity AS STRING), '~'), COALESCE(CAST(ppm AS STRING), '~'), COALESCE(CAST(ppm_level AS STRING), '~'), COALESCE(CAST(ppm_points AS STRING), '~'), COALESCE(CAST(ppm_lower_limit AS STRING), '~'), COALESCE(CAST(ppm_upper_limit AS STRING), '~'), COALESCE(CAST(delivery_points AS STRING), '~'), COALESCE(CAST(total_points AS STRING), '~'), COALESCE(CAST(purchase_group_desc AS STRING), '~'), COALESCE(CAST(purchase_order_document_date AS STRING), '~'), COALESCE(CAST(short_mo_yr AS STRING), '~'), COALESCE(CAST(mo_epoch AS STRING), '~'), COALESCE(CAST(first_day_mo AS STRING), '~'), COALESCE(CAST(last_day_mo AS STRING), '~'), COALESCE(CAST(first_completion_date_key AS STRING), '~'), COALESCE(CAST(performance_metric_date_key AS STRING), '~'), COALESCE(CAST(material_plant_key AS STRING), '~'), COALESCE(CAST(storage_allocation_key AS STRING), '~'), COALESCE(CAST(pr_created_date_key AS STRING), '~'), COALESCE(CAST(pr_release_date_key AS STRING), '~'), COALESCE(CAST(pr_required_delivery_date_key AS STRING), '~'), COALESCE(CAST(pr_created_date AS STRING), '~'), COALESCE(CAST(pr_release_date AS STRING), '~'), COALESCE(CAST(pr_required_delivery_date AS STRING), '~'), COALESCE(CAST(pr_requisitioner AS STRING), '~'), COALESCE(CAST(pr_release_strategy AS STRING), '~'), COALESCE(CAST(pr_document_type AS STRING), '~'), COALESCE(CAST(pr_release_status AS STRING), '~'), COALESCE(CAST(pr_processing_status AS STRING), '~'), COALESCE(CAST(pr_quantity AS STRING), '~'), COALESCE(CAST(pr_po_line_count AS STRING), '~'), COALESCE(CAST(days_pr_to_release AS STRING), '~'), COALESCE(CAST(days_release_to_po AS STRING), '~'), COALESCE(CAST(pr_to_po_days AS STRING), '~'), COALESCE(CAST(has_requisition AS STRING), '~'), COALESCE(CAST(is_first_po_for_pr AS STRING), '~'), COALESCE(CAST(is_pr_released AS STRING), '~'), COALESCE(CAST(pr_is_deleted AS STRING), '~'), COALESCE(CAST(company_code_key AS STRING), '~'), COALESCE(CAST(cost_center_key AS STRING), '~'), COALESCE(CAST(local_currency_code AS STRING), '~'), COALESCE(CAST(group_currency_code AS STRING), '~'), COALESCE(CAST(exchange_rate_to_local AS STRING), '~'), COALESCE(CAST(exchange_rate_to_group AS STRING), '~'), COALESCE(CAST(net_order_value_local AS STRING), '~'), COALESCE(CAST(net_order_value_group AS STRING), '~'), COALESCE(CAST(invoiced_qty AS STRING), '~'), COALESCE(CAST(open_grir_qty AS STRING), '~'), COALESCE(CAST(open_grir_value_local AS STRING), '~'), COALESCE(CAST(open_grir_value_group AS STRING), '~'), COALESCE(CAST(grir_age_days AS STRING), '~'), COALESCE(CAST(pr_age_days AS STRING), '~'), COALESCE(CAST(po_release_date AS STRING), '~'), COALESCE(CAST(po_release_date_key AS STRING), '~'), COALESCE(CAST(days_po_to_release AS STRING), '~'), COALESCE(CAST(is_po_released AS STRING), '~'), COALESCE(CAST(is_pr_converted AS STRING), '~'), COALESCE(CAST(is_foreign_currency AS STRING), '~'), COALESCE(CAST(po_aging_bucket_key AS STRING), '~'), COALESCE(CAST(pr_aging_bucket_key AS STRING), '~'), COALESCE(CAST(grir_aging_bucket_key AS STRING), '~')), 256) AS row_hash,
  'SAP' AS src_system,
  current_timestamp() AS dw_insert_timestamp,
  current_timestamp() AS dw_update_timestamp,
  CAST(:run_id AS STRING) AS dw_batch_id,
  CAST(:client AS STRING) AS src_client,
  false AS is_deleted
FROM final
) x
/* source:end */
) AS src
ON tgt.po_line_primary_key <=> src.po_line_primary_key AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.po_line_primary_key = src.po_line_primary_key,
    tgt.po_number = src.po_number,
    tgt.po_line_number = src.po_line_number,
    tgt.vendor_key = src.vendor_key,
    tgt.material_key = src.material_key,
    tgt.porg_key = src.porg_key,
    tgt.plant_key = src.plant_key,
    tgt.plant_code = src.plant_code,
    tgt.supplier_code = src.supplier_code,
    tgt.porg_code = src.porg_code,
    tgt.storage_location_code = src.storage_location_code,
    tgt.document_date_key = src.document_date_key,
    tgt.creation_date_key = src.creation_date_key,
    tgt.line_changed_date_key = src.line_changed_date_key,
    tgt.delivery_date_on_po_key = src.delivery_date_on_po_key,
    tgt.original_stat_del_date_key = src.original_stat_del_date_key,
    tgt.current_stat_del_date_key = src.current_stat_del_date_key,
    tgt.requested_delivery_date_key = src.requested_delivery_date_key,
    tgt.promised_delivery_date_key = src.promised_delivery_date_key,
    tgt.requested_gi_date_key = src.requested_gi_date_key,
    tgt.promised_gi_date_key = src.promised_gi_date_key,
    tgt.latest_confirmed_date_key = src.latest_confirmed_date_key,
    tgt.price_date_key = src.price_date_key,
    tgt.doc_type_code = src.doc_type_code,
    tgt.doc_type_description = src.doc_type_description,
    tgt.is_stock_transfer = src.is_stock_transfer,
    tgt.doc_category = src.doc_category,
    tgt.last_changed_datetime = src.last_changed_datetime,
    tgt.supplying_plant_code = src.supplying_plant_code,
    tgt.currency_code = src.currency_code,
    tgt.incoterm_code = src.incoterm_code,
    tgt.incoterm_description = src.incoterm_description,
    tgt.incoterm_location = src.incoterm_location,
    tgt.payment_term_code = src.payment_term_code,
    tgt.payment_term_desc = src.payment_term_desc,
    tgt.payment_baseline_days = src.payment_baseline_days,
    tgt.created_by = src.created_by,
    tgt.your_reference = src.your_reference,
    tgt.our_reference = src.our_reference,
    tgt.company_code = src.company_code,
    tgt.purchasing_group_code = src.purchasing_group_code,
    tgt.pricing_procedure = src.pricing_procedure,
    tgt.condition_doc_number = src.condition_doc_number,
    tgt.vat_reg_number = src.vat_reg_number,
    tgt.account_assignment_cat = src.account_assignment_cat,
    tgt.item_category = src.item_category,
    tgt.deletion_flag = src.deletion_flag,
    tgt.material_number = src.material_number,
    tgt.material_description = src.material_description,
    tgt.supplier_material_no = src.supplier_material_no,
    tgt.order_quantity = src.order_quantity,
    tgt.order_uom = src.order_uom,
    tgt.net_price = src.net_price,
    tgt.price_per = src.price_per,
    tgt.net_order_value = src.net_order_value,
    tgt.standard_price = src.standard_price,
    tgt.price_variance_amount = src.price_variance_amount,
    tgt.is_on_contract = src.is_on_contract,
    tgt.on_contract_value = src.on_contract_value,
    tgt.lead_time_days = src.lead_time_days,
    tgt.is_on_time_in_full = src.is_on_time_in_full,
    tgt.gross_order_value = src.gross_order_value,
    tgt.material_group = src.material_group,
    tgt.material_group_desc = src.material_group_desc,
    tgt.purchasing_info_record = src.purchasing_info_record,
    tgt.outline_agreement_no = src.outline_agreement_no,
    tgt.outline_agreement_line = src.outline_agreement_line,
    tgt.pr_number = src.pr_number,
    tgt.pr_line_number = src.pr_line_number,
    tgt.rfq_number = src.rfq_number,
    tgt.rfq_line_number = src.rfq_line_number,
    tgt.supplier_subrange = src.supplier_subrange,
    tgt.batch_number = src.batch_number,
    tgt.confirmation_ctrl_key = src.confirmation_ctrl_key,
    tgt.price_date_control = src.price_date_control,
    tgt.stock_type = src.stock_type,
    tgt.tax_code = src.tax_code,
    tgt.jurisdiction_code = src.jurisdiction_code,
    tgt.shipping_instruction = src.shipping_instruction,
    tgt.mrp_area = src.mrp_area,
    tgt.shipping_point = src.shipping_point,
    tgt.delivery_priority = src.delivery_priority,
    tgt.shipping_condition = src.shipping_condition,
    tgt.loading_group = src.loading_group,
    tgt.transportation_group = src.transportation_group,
    tgt.route = src.route,
    tgt.shipping_type = src.shipping_type,
    tgt.unloading_point = src.unloading_point,
    tgt.sto_customer = src.sto_customer,
    tgt.ship_to_customer = src.ship_to_customer,
    tgt.sales_org = src.sales_org,
    tgt.distribution_channel = src.distribution_channel,
    tgt.division = src.division,
    tgt.commodity_code = src.commodity_code,
    tgt.local_tax_material_usage = src.local_tax_material_usage,
    tgt.local_tax_material_origin = src.local_tax_material_origin,
    tgt.local_tax_commodity_code = src.local_tax_commodity_code,
    tgt.local_tax_material_category = src.local_tax_material_category,
    tgt.local_tax_produced_in_house = src.local_tax_produced_in_house,
    tgt.original_stat_del_date = src.original_stat_del_date,
    tgt.current_stat_del_date = src.current_stat_del_date,
    tgt.prev_stat_del_date = src.prev_stat_del_date,
    tgt.requested_delivery_date = src.requested_delivery_date,
    tgt.promised_delivery_date = src.promised_delivery_date,
    tgt.requested_gi_date = src.requested_gi_date,
    tgt.promised_gi_date = src.promised_gi_date,
    tgt.delivery_date_on_po = src.delivery_date_on_po,
    tgt.latest_confirmed_date = src.latest_confirmed_date,
    tgt.price_date = src.price_date,
    tgt.route_schedule = src.route_schedule,
    tgt.route_schedule2 = src.route_schedule2,
    tgt.po_line_value = src.po_line_value,
    tgt.gross_weight = src.gross_weight,
    tgt.gross_weight_uom = src.gross_weight_uom,
    tgt.goods_receipt_qty = src.goods_receipt_qty,
    tgt.goods_issue_qty = src.goods_issue_qty,
    tgt.gr_transaction_type_code = src.gr_transaction_type_code,
    tgt.confirmed_qty = src.confirmed_qty,
    tgt.open_quantity = src.open_quantity,
    tgt.open_po_value = src.open_po_value,
    tgt.over_delivery_tol_pct = src.over_delivery_tol_pct,
    tgt.under_delivery_tol_pct = src.under_delivery_tol_pct,
    tgt.plan_delivery_time_days = src.plan_delivery_time_days,
    tgt.gr_processing_time_days = src.gr_processing_time_days,
    tgt.delivery_date_change_days = src.delivery_date_change_days,
    tgt.stat_date_vs_original_days = src.stat_date_vs_original_days,
    tgt.days_overdue = src.days_overdue,
    tgt.days_to_promised_delivery = src.days_to_promised_delivery,
    tgt.confirmed_vs_requested_days = src.confirmed_vs_requested_days,
    tgt.gi_date_change_days = src.gi_date_change_days,
    tgt.order_age_days = src.order_age_days,
    tgt.is_deleted = src.is_deleted,
    tgt.is_return = src.is_return,
    tgt.gr_indicator_flag = src.gr_indicator_flag,
    tgt.delivery_complete_flag_bool = src.delivery_complete_flag_bool,
    tgt.final_invoice_flag_bool = src.final_invoice_flag_bool,
    tgt.gr_based_invoicing_flag_bool = src.gr_based_invoicing_flag_bool,
    tgt.ers_flag_bool = src.ers_flag_bool,
    tgt.acknowledge_required_bool = src.acknowledge_required_bool,
    tgt.unlimited_overdeliv_flg_bool = src.unlimited_overdeliv_flg_bool,
    tgt.complete_delivery_req_bool = src.complete_delivery_req_bool,
    tgt.is_open_line = src.is_open_line,
    tgt.is_overdue = src.is_overdue,
    tgt.is_fully_received = src.is_fully_received,
    tgt.is_confirmed_by_supplier = src.is_confirmed_by_supplier,
    tgt.is_date_changed = src.is_date_changed,
    tgt.is_early_delivery = src.is_early_delivery,
    tgt.is_sto_line = src.is_sto_line,
    tgt.remit_to_id = src.remit_to_id,
    tgt.drop_ship_vendor_id = src.drop_ship_vendor_id,
    tgt.last_goods_receipt_date = src.last_goods_receipt_date,
    tgt.purchasing_group_email = src.purchasing_group_email,
    tgt.purchase_grp1 = src.purchase_grp1,
    tgt.first_seen_date = src.first_seen_date,
    tgt.first_good_receipt_date = src.first_good_receipt_date,
    tgt.first_completion_date = src.first_completion_date,
    tgt.performance_metric_date = src.performance_metric_date,
    tgt.days_late = src.days_late,
    tgt.on_time_lines = src.on_time_lines,
    tgt.late_lines = src.late_lines,
    tgt.total_lines = src.total_lines,
    tgt.received_qty = src.received_qty,
    tgt.external_defect_quantity = src.external_defect_quantity,
    tgt.ppm = src.ppm,
    tgt.ppm_level = src.ppm_level,
    tgt.ppm_points = src.ppm_points,
    tgt.ppm_lower_limit = src.ppm_lower_limit,
    tgt.ppm_upper_limit = src.ppm_upper_limit,
    tgt.delivery_points = src.delivery_points,
    tgt.total_points = src.total_points,
    tgt.purchase_group_desc = src.purchase_group_desc,
    tgt.purchase_order_document_date = src.purchase_order_document_date,
    tgt.short_mo_yr = src.short_mo_yr,
    tgt.mo_epoch = src.mo_epoch,
    tgt.first_day_mo = src.first_day_mo,
    tgt.last_day_mo = src.last_day_mo,
    tgt.first_completion_date_key = src.first_completion_date_key,
    tgt.performance_metric_date_key = src.performance_metric_date_key,
    tgt.material_plant_key = src.material_plant_key,
    tgt.storage_allocation_key = src.storage_allocation_key,
    tgt.pr_created_date_key = src.pr_created_date_key,
    tgt.pr_release_date_key = src.pr_release_date_key,
    tgt.pr_required_delivery_date_key = src.pr_required_delivery_date_key,
    tgt.pr_created_date = src.pr_created_date,
    tgt.pr_release_date = src.pr_release_date,
    tgt.pr_required_delivery_date = src.pr_required_delivery_date,
    tgt.pr_requisitioner = src.pr_requisitioner,
    tgt.pr_release_strategy = src.pr_release_strategy,
    tgt.pr_document_type = src.pr_document_type,
    tgt.pr_release_status = src.pr_release_status,
    tgt.pr_processing_status = src.pr_processing_status,
    tgt.pr_quantity = src.pr_quantity,
    tgt.pr_po_line_count = src.pr_po_line_count,
    tgt.days_pr_to_release = src.days_pr_to_release,
    tgt.days_release_to_po = src.days_release_to_po,
    tgt.pr_to_po_days = src.pr_to_po_days,
    tgt.has_requisition = src.has_requisition,
    tgt.is_first_po_for_pr = src.is_first_po_for_pr,
    tgt.is_pr_released = src.is_pr_released,
    tgt.pr_is_deleted = src.pr_is_deleted,
    tgt.company_code_key = src.company_code_key,
    tgt.cost_center_key = src.cost_center_key,
    tgt.local_currency_code = src.local_currency_code,
    tgt.group_currency_code = src.group_currency_code,
    tgt.exchange_rate_to_local = src.exchange_rate_to_local,
    tgt.exchange_rate_to_group = src.exchange_rate_to_group,
    tgt.net_order_value_local = src.net_order_value_local,
    tgt.net_order_value_group = src.net_order_value_group,
    tgt.invoiced_qty = src.invoiced_qty,
    tgt.open_grir_qty = src.open_grir_qty,
    tgt.open_grir_value_local = src.open_grir_value_local,
    tgt.open_grir_value_group = src.open_grir_value_group,
    tgt.grir_age_days = src.grir_age_days,
    tgt.pr_age_days = src.pr_age_days,
    tgt.po_release_date = src.po_release_date,
    tgt.po_release_date_key = src.po_release_date_key,
    tgt.days_po_to_release = src.days_po_to_release,
    tgt.is_po_released = src.is_po_released,
    tgt.is_pr_converted = src.is_pr_converted,
    tgt.is_foreign_currency = src.is_foreign_currency,
    tgt.po_aging_bucket_key = src.po_aging_bucket_key,
    tgt.pr_aging_bucket_key = src.pr_aging_bucket_key,
    tgt.grir_aging_bucket_key = src.grir_aging_bucket_key,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (po_line_primary_key, po_number, po_line_number, vendor_key, material_key, porg_key, plant_key, plant_code, supplier_code, porg_code, storage_location_code, document_date_key, creation_date_key, line_changed_date_key, delivery_date_on_po_key, original_stat_del_date_key, current_stat_del_date_key, requested_delivery_date_key, promised_delivery_date_key, requested_gi_date_key, promised_gi_date_key, latest_confirmed_date_key, price_date_key, doc_type_code, doc_type_description, is_stock_transfer, doc_category, last_changed_datetime, supplying_plant_code, currency_code, incoterm_code, incoterm_description, incoterm_location, payment_term_code, payment_term_desc, payment_baseline_days, created_by, your_reference, our_reference, company_code, purchasing_group_code, pricing_procedure, condition_doc_number, vat_reg_number, account_assignment_cat, item_category, deletion_flag, material_number, material_description, supplier_material_no, order_quantity, order_uom, net_price, price_per, net_order_value, standard_price, price_variance_amount, is_on_contract, on_contract_value, lead_time_days, is_on_time_in_full, gross_order_value, material_group, material_group_desc, purchasing_info_record, outline_agreement_no, outline_agreement_line, pr_number, pr_line_number, rfq_number, rfq_line_number, supplier_subrange, batch_number, confirmation_ctrl_key, price_date_control, stock_type, tax_code, jurisdiction_code, shipping_instruction, mrp_area, shipping_point, delivery_priority, shipping_condition, loading_group, transportation_group, route, shipping_type, unloading_point, sto_customer, ship_to_customer, sales_org, distribution_channel, division, commodity_code, local_tax_material_usage, local_tax_material_origin, local_tax_commodity_code, local_tax_material_category, local_tax_produced_in_house, original_stat_del_date, current_stat_del_date, prev_stat_del_date, requested_delivery_date, promised_delivery_date, requested_gi_date, promised_gi_date, delivery_date_on_po, latest_confirmed_date, price_date, route_schedule, route_schedule2, po_line_value, gross_weight, gross_weight_uom, goods_receipt_qty, goods_issue_qty, gr_transaction_type_code, confirmed_qty, open_quantity, open_po_value, over_delivery_tol_pct, under_delivery_tol_pct, plan_delivery_time_days, gr_processing_time_days, delivery_date_change_days, stat_date_vs_original_days, days_overdue, days_to_promised_delivery, confirmed_vs_requested_days, gi_date_change_days, order_age_days, is_deleted, is_return, gr_indicator_flag, delivery_complete_flag_bool, final_invoice_flag_bool, gr_based_invoicing_flag_bool, ers_flag_bool, acknowledge_required_bool, unlimited_overdeliv_flg_bool, complete_delivery_req_bool, is_open_line, is_overdue, is_fully_received, is_confirmed_by_supplier, is_date_changed, is_early_delivery, is_sto_line, remit_to_id, drop_ship_vendor_id, last_goods_receipt_date, purchasing_group_email, purchase_grp1, first_seen_date, first_good_receipt_date, first_completion_date, performance_metric_date, days_late, on_time_lines, late_lines, total_lines, received_qty, external_defect_quantity, ppm, ppm_level, ppm_points, ppm_lower_limit, ppm_upper_limit, delivery_points, total_points, purchase_group_desc, purchase_order_document_date, short_mo_yr, mo_epoch, first_day_mo, last_day_mo, first_completion_date_key, performance_metric_date_key, material_plant_key, storage_allocation_key, pr_created_date_key, pr_release_date_key, pr_required_delivery_date_key, pr_created_date, pr_release_date, pr_required_delivery_date, pr_requisitioner, pr_release_strategy, pr_document_type, pr_release_status, pr_processing_status, pr_quantity, pr_po_line_count, days_pr_to_release, days_release_to_po, pr_to_po_days, has_requisition, is_first_po_for_pr, is_pr_released, pr_is_deleted, company_code_key, cost_center_key, local_currency_code, group_currency_code, exchange_rate_to_local, exchange_rate_to_group, net_order_value_local, net_order_value_group, invoiced_qty, open_grir_qty, open_grir_value_local, open_grir_value_group, grir_age_days, pr_age_days, po_release_date, po_release_date_key, days_po_to_release, is_po_released, is_pr_converted, is_foreign_currency, po_aging_bucket_key, pr_aging_bucket_key, grir_aging_bucket_key, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client)
  VALUES (src.po_line_primary_key, src.po_number, src.po_line_number, src.vendor_key, src.material_key, src.porg_key, src.plant_key, src.plant_code, src.supplier_code, src.porg_code, src.storage_location_code, src.document_date_key, src.creation_date_key, src.line_changed_date_key, src.delivery_date_on_po_key, src.original_stat_del_date_key, src.current_stat_del_date_key, src.requested_delivery_date_key, src.promised_delivery_date_key, src.requested_gi_date_key, src.promised_gi_date_key, src.latest_confirmed_date_key, src.price_date_key, src.doc_type_code, src.doc_type_description, src.is_stock_transfer, src.doc_category, src.last_changed_datetime, src.supplying_plant_code, src.currency_code, src.incoterm_code, src.incoterm_description, src.incoterm_location, src.payment_term_code, src.payment_term_desc, src.payment_baseline_days, src.created_by, src.your_reference, src.our_reference, src.company_code, src.purchasing_group_code, src.pricing_procedure, src.condition_doc_number, src.vat_reg_number, src.account_assignment_cat, src.item_category, src.deletion_flag, src.material_number, src.material_description, src.supplier_material_no, src.order_quantity, src.order_uom, src.net_price, src.price_per, src.net_order_value, src.standard_price, src.price_variance_amount, src.is_on_contract, src.on_contract_value, src.lead_time_days, src.is_on_time_in_full, src.gross_order_value, src.material_group, src.material_group_desc, src.purchasing_info_record, src.outline_agreement_no, src.outline_agreement_line, src.pr_number, src.pr_line_number, src.rfq_number, src.rfq_line_number, src.supplier_subrange, src.batch_number, src.confirmation_ctrl_key, src.price_date_control, src.stock_type, src.tax_code, src.jurisdiction_code, src.shipping_instruction, src.mrp_area, src.shipping_point, src.delivery_priority, src.shipping_condition, src.loading_group, src.transportation_group, src.route, src.shipping_type, src.unloading_point, src.sto_customer, src.ship_to_customer, src.sales_org, src.distribution_channel, src.division, src.commodity_code, src.local_tax_material_usage, src.local_tax_material_origin, src.local_tax_commodity_code, src.local_tax_material_category, src.local_tax_produced_in_house, src.original_stat_del_date, src.current_stat_del_date, src.prev_stat_del_date, src.requested_delivery_date, src.promised_delivery_date, src.requested_gi_date, src.promised_gi_date, src.delivery_date_on_po, src.latest_confirmed_date, src.price_date, src.route_schedule, src.route_schedule2, src.po_line_value, src.gross_weight, src.gross_weight_uom, src.goods_receipt_qty, src.goods_issue_qty, src.gr_transaction_type_code, src.confirmed_qty, src.open_quantity, src.open_po_value, src.over_delivery_tol_pct, src.under_delivery_tol_pct, src.plan_delivery_time_days, src.gr_processing_time_days, src.delivery_date_change_days, src.stat_date_vs_original_days, src.days_overdue, src.days_to_promised_delivery, src.confirmed_vs_requested_days, src.gi_date_change_days, src.order_age_days, src.is_deleted, src.is_return, src.gr_indicator_flag, src.delivery_complete_flag_bool, src.final_invoice_flag_bool, src.gr_based_invoicing_flag_bool, src.ers_flag_bool, src.acknowledge_required_bool, src.unlimited_overdeliv_flg_bool, src.complete_delivery_req_bool, src.is_open_line, src.is_overdue, src.is_fully_received, src.is_confirmed_by_supplier, src.is_date_changed, src.is_early_delivery, src.is_sto_line, src.remit_to_id, src.drop_ship_vendor_id, src.last_goods_receipt_date, src.purchasing_group_email, src.purchase_grp1, src.first_seen_date, src.first_good_receipt_date, src.first_completion_date, src.performance_metric_date, src.days_late, src.on_time_lines, src.late_lines, src.total_lines, src.received_qty, src.external_defect_quantity, src.ppm, src.ppm_level, src.ppm_points, src.ppm_lower_limit, src.ppm_upper_limit, src.delivery_points, src.total_points, src.purchase_group_desc, src.purchase_order_document_date, src.short_mo_yr, src.mo_epoch, src.first_day_mo, src.last_day_mo, src.first_completion_date_key, src.performance_metric_date_key, src.material_plant_key, src.storage_allocation_key, src.pr_created_date_key, src.pr_release_date_key, src.pr_required_delivery_date_key, src.pr_created_date, src.pr_release_date, src.pr_required_delivery_date, src.pr_requisitioner, src.pr_release_strategy, src.pr_document_type, src.pr_release_status, src.pr_processing_status, src.pr_quantity, src.pr_po_line_count, src.days_pr_to_release, src.days_release_to_po, src.pr_to_po_days, src.has_requisition, src.is_first_po_for_pr, src.is_pr_released, src.pr_is_deleted, src.company_code_key, src.cost_center_key, src.local_currency_code, src.group_currency_code, src.exchange_rate_to_local, src.exchange_rate_to_group, src.net_order_value_local, src.net_order_value_group, src.invoiced_qty, src.open_grir_qty, src.open_grir_value_local, src.open_grir_value_group, src.grir_age_days, src.pr_age_days, src.po_release_date, src.po_release_date_key, src.days_po_to_release, src.is_po_released, src.is_pr_converted, src.is_foreign_currency, src.po_aging_bucket_key, src.pr_aging_bucket_key, src.grir_aging_bucket_key, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND :load_mode = 'full' AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'fact_po_order_line' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_po_order_line')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN vendor_key = -1 THEN 1 ELSE 0 END) AS vendor_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched, SUM(CASE WHEN porg_key = -1 THEN 1 ELSE 0 END) AS porg_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched, SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched, SUM(CASE WHEN storage_allocation_key = -1 THEN 1 ELSE 0 END) AS storage_allocation_key_unmatched, SUM(CASE WHEN company_code_key = -1 THEN 1 ELSE 0 END) AS company_code_key_unmatched, SUM(CASE WHEN cost_center_key = -1 THEN 1 ELSE 0 END) AS cost_center_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_po_order_line')
