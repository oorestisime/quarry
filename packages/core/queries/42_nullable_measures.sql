SELECT
  m.id,
  count(m.reading) AS samples,
  quantileExactOrNull(0.95)(m.reading) AS p95,
  sum(m.reading) AS total,
  sumIf(m.reading, m.id > {p0:Int64}) AS positive,
  argMin(m.label, m.reading) AS first,
  argMax(m.label, m.reading) AS last
FROM (
  SELECT id, label, nullIf(id, {p1:Int64}) AS reading
  FROM typed_samples
) AS m
GROUP BY m.id
ORDER BY m.id ASC
