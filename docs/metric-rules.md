# Metric windows and anomaly thresholds

Status: Proposed prototype rules; pending team agreement.

## Window rules

- Use one-minute tumbling windows based on UTC event_time.

- Each window includes its start time and excludes its end time.

- Count only records where is_valid is true.

- Each valid log record counts as one request.

- Use a proposed two-minute watermark for late events.

- Events older than the watermark may be excluded from aggregation.

- Windows without requests do not need an output row.

## Metrics

- Request count: total valid requests in each window.

- 404 count: valid requests with status 404, grouped by remote_addr.

- 5xx count: valid requests with status 500 through 599.

- 5xx rate: 5xx count divided by total valid requests in the window.

- Response-time metrics are deferred until logs include a duration field.

## Proposed alert thresholds

| Rule | Scope | Threshold |
|---|---|---|
| High traffic volume | All traffic per window | More than 100 requests |
| Repeated 404 responses | Each client IP per window | At least 10 |
| Server errors | All traffic per window | At least 5 responses AND a 5xx rate of at least 10% |

These are configurable demonstration thresholds, not production baselines.

High traffic volume uses a fixed threshold, not historical spike detection.

## Expected outcomes

| Test case | Expected result |
|---|---|
| 99 total requests | No traffic-volume flag |
| 100 total requests | No traffic-volume flag |
| 101 total requests | Traffic-volume flag |
| 9 / 10 / 11 responses with status 404 from one IP | No flag / flag / flag |
| 4 server errors out of 20 requests | No server-error flag: count below 5 |
| 5 server errors out of 100 requests | No server-error flag: rate below 10% |
| 5 server errors out of 50 requests | Server-error flag |
| 6 server errors out of 50 requests | Server-error flag |
| An invalid record | Excluded from all metrics |
| Event at 12:00 to 12:01 window |
| Event at 12:01 to 12:02 window |

## Completion criteria

Confirm the proposed windows, late-event policy, thresholds, and expected

outcomes with the team before marking task #15 complete.
