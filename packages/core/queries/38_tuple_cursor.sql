SELECT tuple(t.id, t.nickname) AS identity
FROM typed_samples AS t
WHERE tuple(t.created_at, t.id) > tuple({p0:DateTime64(3, 'UTC')}, {p1:Int64})
ORDER BY t.created_at ASC, t.id ASC
