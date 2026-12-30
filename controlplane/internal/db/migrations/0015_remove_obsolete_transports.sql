UPDATE keys
SET enabled = false, updated_at = now()
WHERE transport IN ('yandex', 'vyandex', 'volga', 'yandex_multistream', 'boards', 'oneme', 'max', 'direct')
  AND enabled = true;

ALTER TABLE keys ALTER COLUMN transport SET DEFAULT 'dion';
