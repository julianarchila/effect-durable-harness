-- When the pager delivered the escalation's page; NULL until then.
ALTER TABLE escalations ADD COLUMN delivered_at INTEGER;
