SELECT t.id, position(t.label, {p0:String}) AS offset_bytes
FROM typed_samples AS t
WHERE position(t.nickname, {p1:String}) > {p2:UInt64}
