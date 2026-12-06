CREATE INDEX request_record_locators_created_tenant_id_idx
    ON request_record_locators (created_at, tenant_id, id, key_id);
