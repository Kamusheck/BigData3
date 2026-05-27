CALL process_pets();
CALL process_customers();
CALL process_sellers();
CALL process_suppliers();

SELECT reindex(1000);

CALL process_stores();
CALL process_products();
