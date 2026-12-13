SELECT
  arrayElement(splitByChar({p0:String}, toString(e.event_date)), {p1:Int64}) AS day,
  multiIf(e.user_id = {p2:Int64}, {p3:String}, e.event_type = {p4:String}, {p5:String}, {p6:String}) AS segment
FROM event_logs AS e
ORDER BY e.created_at ASC
