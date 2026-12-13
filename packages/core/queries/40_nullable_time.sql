SELECT
  age('year', nullIf(toDateTime64(t.created_at, 3), {p0:DateTime64(3, 'UTC')}), {p1:DateTime64(3, 'UTC')}) AS years,
  toUnixTimestamp64Milli(nullIf(toDateTime64(t.created_at, 3), {p2:DateTime64(3, 'UTC')})) AS epoch_ms
FROM typed_samples AS t
ORDER BY t.id ASC
