-- NULL keeps the window inherited from the upstream model. A stored value is
-- the operator's explicit publication for this relay model route.
ALTER TABLE model_routes ADD COLUMN context_window BIGINT;
