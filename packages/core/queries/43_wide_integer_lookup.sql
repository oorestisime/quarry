SELECT t.big_user_id
FROM typed_samples AS t
WHERE t.big_user_id IN {p0:Array(UInt64)}
  AND t.big_user_id > {p1:UInt64}
