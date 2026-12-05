\set k random(1, 1000)
UPDATE kv SET ver = ver + 1 WHERE id = :k;
