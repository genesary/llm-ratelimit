# ADR 0007 — Who reaches their quotas

- **Status:** accepted (2026-11-24)
- **Sources:** `docs/design.md` D11, D20, D35; ADR 0001, ADR 0004, ADR 0006; `docs/observability.md`; agentgateway v1.7.0 (`http/remoteratelimit.rs`, `proxy/httpproxy.rs`, `llm/mod.rs`, `protos/proto/rls.proto`) and v1.6.0, the workspace gateways' version, whose `hits_addend` construction in `http/remoteratelimit.rs` is the same; Loki's documentation (LogQL `| json` and label filters, the ruler, `max_query_series`)

## Context

Platform admins want to see in Grafana **who** reaches their quotas and **how many** people do, to tell whether limits are too low or too high:

- how many distinct users were demoted to best-effort on a model's budget today, and for how long;
- how many were denied by a model's per-minute limit, and how many by its daily cap;
- whether users live at 20 % or at 95 % of their limits.

The service cannot answer this today:

- **The per-limit counters** (`over_limit`, `near_limit`, `soft_over_limit`, …) are summed over all users and count hits, not requests or people. `soft_over_limit` counts decisions, usually two per request.
- **`detailed_metric: true`** puts request values into stat names: about twelve series per user and per limit, which the shipped mapper keeps forever (no `ttl`), and the user's ID ends up glued to the entry's key in `key1`.
- **Debug logs** are not a stable format (`observability.md`: "Do not parse them").

The deployment to design for: one instance per workspace, several dozen instances, **all on one Valkey**, hundreds of active users a week. A user reaches several instances when they work in several workspaces.

What we build on, checked in the code and in agentgateway v1.7.0:

- **A check cannot always be told from its amendment.** agentgateway sets the request's `hits_addend` to 0 on both calls. A `requests` descriptor makes one call, with the descriptor's `hits_addend` unset (1) or set to its `cost`. A `tokens` descriptor with a `cost` checks with `hits_addend: 0` and amends with the cost; without a `cost`, it checks with the input tokens, and its amendment can be 0. **The amendment's answer is ignored.** v1.6.0 builds these the same way (`remoteratelimit.rs` differs from v1.7.0's by one `trace!` line). It amends from fewer places, though: chat responses and dropped streams only. Embeddings, rerank and opaque responses never amend there, and a `concurrency` slot taken for them is held until its lease ends.
- **What a decision knows after the backend call:**

  | Window | Known |
  |---|---|
  | `fixed` (Redis) | The count after `INCRBY`; before is taken as after − hits. |
  | `fixed` (Memcached) | The value read, plus hits. Not atomic. |
  | `anchored` | The count and the anchor, from its script. |
  | `token_bucket` | The full-at deadline before and after, so the level before and after, and the wait until admitted. |
  | `concurrency` | `in_flight`, and whether the slot was acquired. |
  | Local cache answer | Nothing but over: no count. |

- **A soft limit's over is only visible in `settle_soft`,** which turns it into `OK` before anything else reads it (ADR 0006).
- **Stats** have counters, gauges and timers. A timer takes an `f64`; statsd writes it with six decimals; DogStatsD truncates it to whole milliseconds; the Prometheus exporter makes it a histogram when a mapping says `timer_type: histogram`, and each observation takes the exporter's global mutex.
- **Logs:** a line can be written to stderr under the shared output lock whatever `LOG_LEVEL` is, as the standard-library logger already does.

## Decision

Two features, both off by default and independent of each other:

1. **Limit events:** a stable JSON log line when a limit is found over for a subject, at most once per limit, subject and period, per instance.
2. **A usage histogram:** per limit, one observation per request of how much of the limit is used, with no user in its labels.

Events answer "who" and "how many"; the histogram answers "at what share of their limits do users live".

### 1. Limit events

#### When one is written

At most one event per **(event, domain, descriptor, limit name, request values, check or not)** and per **period** P, aligned on `floor(now / P)` (default 60 s), as long as decisions keep finding the limit over. There is no event when it goes back under.

| Event | A decision that… |
|---|---|
| `limit_over` | finds a hard limit's status `OVER_LIMIT`, before shadow mode and before quota groups decide; or finds a `soft` limit over, in `settle_soft`. Local-cache denials count. |
| `concurrency_full` | asks a `concurrency` window for a slot and does not get one, or would not without shadow mode. The read-only path taken when another limit denies, and slots given back because another limit denied, do not count. |

**Why periods, not transitions.** The first idea was `limit_over` when a key goes over and `limit_under` when a soft limit comes back under. A token bucket hovering at its limit (a hard one, or a soft one in debt) goes over and under at each refill, so transitions would flood the logs at the request rate of the user they are meant to summarise. And a soft bucket's return under has no request that sees it happen: the bucket stores a deadline, not whether it was over.

With periods, "for how long" is counted in **periods over**: minutes over per user and per day, with P = 60 s. It is not the duration of an episode.

**A check** is a decision whose descriptor `hits_addend` is unset or 0, and not a refund: the histogram's rule. With agentgateway, it is the check of a `requests` descriptor without `cost` and of a `tokens` descriptor with a `cost`; their amendments are not checks.

**Checks and the rest are deduplicated apart.** With one key for both, a period whose first decision over is an amendment would hide the denied checks that follow it, and counting denials on checks would lose that period. So a period has at most two events per limit and subject: one for checks, one for other decisions.

**An amendment counts, and can say `denied: true`.** `denied` is the response's code, and agentgateway ignores an amendment's response: an amendment that pushes a bucket into debt, or finds a window over, is over and `denied` although nobody is denied. The service cannot tell it from a request with hits. **To count denials, count checks:** `check: true` and `denied: true`. To count who is over, count both.

#### Deduplication

Per instance, in memory, **with no Valkey call**:

- **Key:** the tuple above, never the storage key, which changes with each `fixed` window.
- **Structure:** a sharded map, so that a flood of denials does not serialise on one lock. `LIMIT_EVENTS_MAX_PER_SECOND` is checked before any lock.
- **Bounds:** emptied at each period boundary, and capped at 2 × `LIMIT_EVENTS_MAX_PER_SECOND` × P entries (12,000 by default), as a key can be there twice, checked or not. An event that does not fit, or past the rate cap, is not written.
- **A configuration reload** leaves it alone: a limit that changed waits for the next period, and clearing it would only make duplicates.

**Several instances write the same event.** A user working in three workspaces over a limit gives up to three events per period. Every event carries `period_start`, and the guide's queries count distinct **(subject, limit, `period_start`)** triples, so users and periods over stay exact. A crash between deciding and writing loses that event: delivery is at most once per instance, at least once in practice across instances.

**Counters**, under `ratelimit.limit_events.`:

| Counter | What it counts |
|---|---|
| `written` | Events written. |
| `dropped` | Events not written, past `LIMIT_EVENTS_MAX_PER_SECOND` or with the map full. |

They are unmapped by the shipped mapper, so Prometheus has them as `ratelimit_limit_events_written` and `ratelimit_limit_events_dropped`. `dropped` above 0 means the counts in Loki are short.

**Cost.** Events on, nothing over: one branch per limit. A limit over: a hash lookup, and once per period a line written. No Valkey call either way.

#### The format

One JSON object per line on stderr, **whatever `LOG_LEVEL` and `LOG_FORMAT` are**, under the same output lock as other lines. `"logger":"limit_event"` tells them apart; `@timestamp` is written as JSON logs write it, so one Loki parser reads both.

```json
{"@timestamp":"2026-11-24T10:15:03.123456Z","logger":"limit_event","event":"limit_over",
 "period_start":"2026-11-24T10:15:00Z","domain":"llm","descriptor":"user.model_qwen3",
 "limit":{"name":"budget","soft":true,"window":"token_bucket","value":8000000,"duration":"1h"},
 "subject":"alice","entries":{"user":"alice","model":"qwen3"},"hits":0,"check":true,
 "level":-120000,"under_at":"2026-11-24T10:16:02Z",
 "denied":false,"shadow":false,"global_shadow":false,"quota_group":null}
```

| Field | Meaning |
|---|---|
| `event` | `limit_over` or `concurrency_full`. |
| `period_start` | RFC 3339, the start of the aligned period. |
| `domain` | The domain. |
| `descriptor` | The descriptor's path in the configuration, with no request value: values from the configuration only, whatever `detailed_metric` and `value_to_metric` say. A new field, as `full_key` is rewritten with request values. |
| `limit.name` | The list limit's name; `null` for a `rate_limit:` limit and for xDS. |
| `limit.soft` | Whether it is a soft limit. |
| `limit.window` | `fixed`, `anchored`, `token_bucket`, `concurrency`; `null` for a `rate_limit:` limit. |
| `limit.value` | `requests_per_unit`; a bucket's capacity (`burst`); a concurrency's slots. |
| `limit.duration`, `limit.unit` | The window's duration, or the `rate_limit:` unit. |
| `subject` | See below. |
| `entries` | The descriptor's entries, as an object `{key: value}`. A repeated key gets `__2`, `__3`, … |
| `hits` | The descriptor's `hits_addend` for this decision; absent when the request did not set it (1 is then counted). |
| `check` | Whether the decision is a check, as defined above. |
| `used` | `fixed`, `anchored`: the count, this request's hits included. |
| `level` | `token_bucket`: the level before this request's hits, which is what decided. Negative in debt. |
| `in_flight` | `concurrency`: the slots taken after the attempt. |
| `resets_at` | `fixed`, `anchored`: when the window ends. |
| `under_at` | `token_bucket`: when the level is back above 0 if no more hits come. |
| `retry_after` | `concurrency`: the wait the answer gives. |
| `denied` | Whether the response's overall code is `OVER_LIMIT`. agentgateway ignores an amendment's response, so on an amendment (`check: false`) it does not mean anybody was denied. |
| `shadow` | The limit's `shadow_mode`. |
| `global_shadow` | `SHADOW_MODE`. |
| `quota_group` | The limit's `quota_mode` group, or `null`. |

An object rather than an array for `entries`, because LogQL's `| json` flattens objects (`entries.user` becomes `entries_user`) and skips arrays. A field named like a stream label becomes `<field>_extracted` in Loki; the docs say so.

**A contract**, documented as `/quota`'s: fields may be added, none renamed or removed before a major version. A state field is absent when the decision does not know it: a local-cache answer has no `used` or `level`, but `resets_at` or `under_at` when they can be computed.

#### The subject

The user is not always under `user`: in production, it is under `user`, `runaway_user`, `inflight_user`, or keys per model such as `user_<model>_requests_minute`. `LIMIT_EVENTS_SUBJECT_KEYS` lists entry keys; `subject` is the value of the first entry of the descriptor whose key matches an item of the list, items tried in order. `null` if none matches.

- An item is a glob where `*` matches any run of characters; an item without `*` matches exactly.
- **An item that is only `*` refuses to start:** it would match `model` too.
- A glob too wide can take a key that is not a user. `*user*` is right for a configuration whose user keys are `user`, `runaway_user`, `inflight_user`, `user_<model>_requests_minute` and `user_<model>_weighted_tokens_day`, and no other key holds `user`.
- **Empty by default.** Without it, `subject` is `null` and queries must group by `entries_<key>`, which needs the same key for the user in every descriptor.

The guide's queries and recording rule group by `subject`.

#### Values

`LIMIT_EVENTS_VALUES` applies to `subject` and to every value **supplied by the request**, a value a wildcard matched included. A value written in the configuration (`model: qwen3`) is always in clear, or dashboards per model would be unreadable.

| Value | Effect |
|---|---|
| `plain` (default) | As received. |
| `hashed` | `h1:` followed by the first 16 hex characters of HMAC-SHA256(`LIMIT_EVENTS_SALT`, value). The key is not hashed, so a user has the same `subject` under `user` and `runaway_user`. `h1` changes if the format changes. A missing or empty salt refuses to start. |
| `none` | Left out; `subject` is `null`. Events can then be counted, not distinct users. |

`plain` by default: the feature is opt-in, its point is "who", and the same IDs are already in the gateway's access logs. A salted hash keeps an ID from being found by dictionary without the salt; under GDPR it is pseudonymisation, not anonymisation.

#### `LIMIT_EVENTS_MAX_PER_SECOND`

Per instance, default 100. Past it, events are dropped and counted. It bounds what a client sending fresh values to tiny limits can write, and the deduplication map's size.

### 2. The usage histogram

#### What is observed

One observation per limit and per request, of the share used at the decision that admits or denies it:

| Window | Ratio |
|---|---|
| `fixed`, `anchored` | count before this request's hits / `requests_per_unit` |
| `token_bucket` | (capacity − level before the hits) / capacity, above 1 in debt |
| `concurrency` | slots in flight before this check takes one / slots: 1 or more when it is refused (more after a reload lowered the limit, or slots forced in shadow mode) |

Counts and levels are taken before the request's hits, so that a window's last admitted request and its first denied one read apart: `(limit − 1) / limit`, then 1.

**On which decision:** when the descriptor's `hits_addend` is unset or 0, and it is not a refund. With agentgateway:

| Descriptor | Observations per request |
|---|---|
| `requests` without `cost` | 1 |
| `tokens` with `cost` | 1, at the check |
| `requests` with `cost` | 0 |
| `tokens` without `cost` | 1 or 0, as the input tokens are 0 or not |

The docs say that a `tokens` descriptor needs a `cost` for the histogram. Local-cache answers have no count and are not observed; `over_limit_with_local_cache` counts them. A `concurrency` window's check is the one that asks for a slot (`hits_addend: 0`), and, when another limit denies, the one that only reads what is in flight.

**Not observed:** a limit a client sends in its request (`limit`), which has no place in the configuration to name a histogram after, and a limit of 0, which has no share.

#### How it is sent

A timer `ratelimit.service.rate_limit.<config path>.usage_ratio`, of the ratio × 1024:

- **Prometheus:** the shipped mapper gets a rule with `timer_type: histogram`, `scale: 0.0009765625` (1/1024), labels `domain`, `key1`, `key2`, `limit` as the per-limit counters have, and buckets `0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 1, 1.25, 1.5, 2`. 0.8 is `NEAR_LIMIT_RATIO`'s default.
- **statsd:** `870.400000|ms` for 0.85. An external statsd_exporter divides timers by 1000: its own mapping needs `scale: 0.9765625` (1000/1024) to give the ratio back.
- **DogStatsD:** `870.000000|ms`: its truncation to whole milliseconds costs less than 1/1024 of a share. Queries divide by 1024.

**Why 1024.** A share must survive DogStatsD's truncation, so it is sent multiplied. The exporter applies `scale` by multiplication, as upstream's statsd_exporter does (`exporter.go`, v0.26.1), and the response-time histograms keep that for parity. With × 1000 and `scale: 0.001`, 700 × 0.001 is 0.7000000000000001 and 950 × 0.001 is 0.9500000000000001: a request at exactly 7/10 or 19/20 of its limit would land in the bucket above, `le` being inclusive. Multiplying by 1024 and by 1/1024 is exact for any share, so every bucket bound is hit exactly. The cost is readability on statsd and DogStatsD, not correctness.

**The name uses the configuration path, always**, never request values, whatever `detailed_metric` and `value_to_metric` say. Under `detailed_metric`, the counters' labels hold the user: a histogram there would make about fifteen series per user and per limit, never removed. Per-user figures come from events. A `value_to_metric` on a wildcard `model` is not in the histogram's labels; ADR 0006's blocks per model put the model in `key2` anyway.

#### Cost and default

Off by default (`USAGE_HISTOGRAM_ENABLED`). The decision already has the values; the cost is the sink, chiefly the Prometheus exporter's global mutex taken for each observation. It is turned on by default in a later release only if the benchmark below shows, on the Prometheus sink: at most 3 % less throughput at saturation, at most 5 % more p99, and no cliff at four times the concurrency.

### Interactions

| Subject | Events | Histogram |
|---|---|---|
| `shadow_mode` (per descriptor) | Written, `shadow: true`, `denied` as answered. | Observed. |
| `SHADOW_MODE` | Written, `global_shadow: true`. | Observed. |
| `quota_mode`, `QUOTA_MODE` | Written for each limit over, `quota_group` set; `denied` says whether the group denied. | Observed. |
| `replaces` | A replaced limit is not in the plan: nothing. A client-sent `limit` is: `limit.value` is the client's. | A replaced limit: nothing. A client-sent `limit`: not observed. |
| `soft` | `limit_over` when over, from `settle_soft`, `limit.soft: true`. A soft limit makes up to two decisions per request; deduplication makes that one event. | One, at the check. |
| The local cache | Its denials write `limit_over`, without `used` or `level`. It holds no soft, `anchored` or `concurrency` limit. | Not observed. |
| `STOP_CACHE_KEY_INCREMENT_WHEN_OVERLIMIT` | `used` is the current count. | Ratio from the current count. |
| `overflow: envoy` | `used` includes the denied hits, as the counter does. | Same. |
| Memcached | Supported for its `fixed` windows. Its read is not atomic: two concurrent requests can read the same value, so `used` can be short. | Same. |
| `rate_limit:` limits, xDS | Supported; `limit.name` and `limit.window` are `null`, `limit.unit` is set. | Supported. |

Neither feature changes an answer, a header, or an existing stat. A differential scenario runs with each on to prove it, against upstream.

### Variables

| Variable | Default | Meaning |
|---|---|---|
| `LIMIT_EVENTS_ENABLED` | `false` | Write limit events. |
| `LIMIT_EVENTS_PERIOD` | `60s` | P, a Go duration. 0 and below one second refuse to start. |
| `LIMIT_EVENTS_VALUES` | `plain` | `plain`, `hashed`, `none`. |
| `LIMIT_EVENTS_SALT` | empty | Required, not empty, with `hashed`. |
| `LIMIT_EVENTS_MAX_PER_SECOND` | `100` | Per instance. |
| `LIMIT_EVENTS_SUBJECT_KEYS` | empty | Comma-separated entry keys or globs; `*` alone refuses to start. |
| `USAGE_HISTOGRAM_ENABLED` | `false` | Observe `usage_ratio`. |

They are the first variables that are not upstream's, listed in `parity.md` as extensions. `LIMIT_*` is upstream's prefix for its response headers; a future upstream variable could collide.

### In Grafana

The guide for agentgateway gets a section "Who reaches their quotas": LogQL for short ranges, recording rules for days and weeks, PromQL on both, and an example dashboard in `docs/examples/` on generic Loki and Prometheus data sources.

#### LogQL, for an hour or so

Distinct subjects over, per limit; the same with `| check="true" | denied="true"` for subjects denied:

```logql
count by (limit_name) (
  count by (limit_name, subject) (
    count_over_time({app="ratelimit"} | json | logger="limit_event" | event="limit_over" | subject!="" [1h])))
```

`| json` gives strings: `check="true"`, `limit_soft="true"`. An absent field is an empty label, the same as no label, hence `subject!=""`. `hits=~"0?"` matches `hits` absent or 0 (matchers are anchored); `hits == 0` would fail on an absent value.

Grouping by `period_start` over a day makes up to 1,440 series per subject and limit, past Loki's `max_query_series` (500 by default): days need the rules below.

#### Loki recording rules

One group, evaluated every minute, written to Prometheus by the ruler's remote write. `{SELECTOR}` is the service's stream selector.

| Series | Labels | Expression |
|---|---|---|
| `ratelimit:limit_event_subjects:count2m` | `domain`, `descriptor`, `limit_name`, `limit_soft`, `event`, `check`, `denied`, `subject` | `count by (<labels>) (count_over_time({SELECTOR} \| json \| logger="limit_event" [2m]))` |
| `ratelimit:limit_event_periods:count2m` | the same, and `period_start` | the same, `period_start` included |

The value is a number of lines and is not used: what counts is which label sets have samples. The first series has about one series per subject and limit, cheap over weeks; it answers "how many distinct users". The second keeps `period_start`, so that minutes over stay exact whatever the duplicates between instances.

One Prometheus rule, evaluated every hour, rolls the second up for ranges past a day:

| Series | Labels | Expression |
|---|---|---|
| `ratelimit:limit_event_periods:count1h` | `domain`, `descriptor`, `limit_name`, `event`, `subject` | `count by (<labels>) (count by (<labels>, period_start) (count_over_time(ratelimit:limit_event_periods:count2m[1h])))` |

#### PromQL

| Question | Query |
|---|---|
| Distinct users over, per limit, over the range | `count by (domain, limit_name) (count by (domain, limit_name, subject) (count_over_time(ratelimit:limit_event_subjects:count2m{event="limit_over", subject!=""}[$__range])))` |
| Distinct users denied, per limit | The same, with `check="true", denied="true"`. |
| Distinct users without a slot | The same, with `event="concurrency_full", check="true"`. |
| Minutes over per user and limit, over a day | `count by (domain, limit_name, subject) (count by (domain, limit_name, subject, period_start) (count_over_time(ratelimit:limit_event_periods:count2m{event="limit_over"}[1d])))`, × P / 60 s if P is not 60 s |
| Minutes over per user and limit, over a week | `sum by (domain, limit_name, subject) (sum_over_time(ratelimit:limit_event_periods:count1h{event="limit_over"}[7d]))` |
| Median minutes over, among users over | `quantile by (domain, limit_name) (0.5, <minutes over per user>)` |
| p50, p90, p99 of usage, per limit | `histogram_quantile(0.9, sum by (domain, limit, le) (rate(ratelimit_service_rate_limit_usage_ratio_bucket[$__rate_interval])))` |
| Share of requests above 80 % | `1 - sum by (domain, limit) (rate(…_usage_ratio_bucket{le="0.8"}[…])) / sum by (domain, limit) (rate(…_usage_ratio_count[…]))` |

#### At the edges of the ruler's windows

- **Samples carry the evaluation's time, not the lines'.** Loki has no evaluation delay any more (v2.9's `ruler_evaluation_delay_duration` is gone); `evaluation.max_jitter` only shifts evaluations. A range of 2 minutes evaluated every minute sees each line twice, so **lines that reach Loki up to about a minute late are counted; later ones are lost.**
- **Seen twice is harmless.** A period seen by two evaluations, or written by several instances, is one label set: the distinct counts above collapse it.
- **Why `period_start` stays a label.** Evaluation windows are not aligned on periods, and jitter and lag move them. Recording a count of periods per evaluation would count a period split over two windows twice, and an overlap that guards against lag would count every period twice.
- **The hourly rollup** counts a period whose samples fall on both sides of an hour's evaluation in both hours: at most one minute too many per hour, per subject and limit.
- **Around midnight,** a `[1d]` range ending at midnight can hold samples from evaluations just after it carrying the last period before it, and the other way round: a minute at most.
- **Series churn.** The periods series makes one series per subject, limit and period over. About 50 of 300 users over two hours a day on two limits: some 12,000 series a day, 84,000 a week, fine for a 7-day panel on the hourly rollup. 300 users over all day on one limit: 432,000 a day; panels past a day must read the rollup.
- **Per evaluation**, the periods rule returns a series per subject over in the last two minutes, limit, `period_start` (two or three) and `check`/`denied`: past about 100 subjects over at once on two limits, it exceeds the default `max_query_series` of 500. Raise it for the ruler's tenant. A group `limit`, if set, must be above it too, as past it all the rule's samples are dropped.

### Benchmark

There is no harness today. One is added: an ignored test that starts the service and a local Redis or Valkey and sends `ShouldRateLimit` over gRPC on 64 and 256 concurrent streams, three list limits per request, all under their limits, Prometheus sink. Each feature off and on, six times 30 s each, the order alternated. A micro-benchmark of the exporter's mutex from N threads goes with it. The figures go in the PRs and in this ADR.

**The histogram, measured** (2026-12-17; Apple Silicon, 8 worker threads, a local Redis 8.10; three list limits per request, `fixed`, `anchored`, `token_bucket`; six runs of 30 s per configuration, their order alternated):

| Streams | Histogram | Requests/s | p50 | p99 |
|---|---|---|---|---|
| 64 | off | 28,554 | 2.24 ms | 2.44 ms |
| 64 | on | 29,500 | 2.16 ms | 2.58 ms |
| 256 | off | 28,757 | 8.90 ms | 9.25 ms |
| 256 | on | 29,500 | 8.67 ms | 9.22 ms |

- **No measurable cost.** Throughput is the same at 64 and 256 streams: Redis is what saturates. The 3 % in favour of "on", in every run whatever the order, is not a gain the code can explain; it reads as the scheduling noise of this machine.
- **p99 at 64 streams is 5.8 % higher with it on**, over the 5 % bar, from two runs of six at 2.75 ms. The histogram stays off by default; a run on the deployment's own hardware decides.
- **The exporter's mutex:** 1.8 µs per observation from one thread, 3.6 µs from 8 or 32, so at most about 275,000 observations a second per instance, some 90,000 requests a second with three limits each: three times what a Redis serves here.

### Delivery

Two PRs: the histogram, its mapper rule and the benchmark first; then the events, with the guide, the recording rule and the dashboard.

## Consequences

- **Users and periods over are exact only after deduplication in Loki.** A raw count of lines overcounts users who work in several workspaces.
- **"For how long" is periods over, not episodes.** A demotion of 90 s is one or two minutes over, depending on where the boundaries fall.
- **An amendment can make a `limit_over` with `denied: true` for a request nobody denied,** as agentgateway ignores its answer. Denials are counted on checks.
- **Denials are only counted for checks agentgateway makes as such:** `requests` without `cost`, `tokens` with `cost`. A `requests` descriptor with `cost` is never a check, as for the histogram.
- **On agentgateway v1.6.0,** embeddings, rerank and opaque responses are never amended: their periods over come from checks only.
- **`dropped` above 0 means short counts** in Loki; the rate cap may need raising.
- **Minutes over need Loki's ruler and remote write,** with `max_query_series` raised past about 100 subjects over at once.
- **Without `LIMIT_EVENTS_SUBJECT_KEYS`, entry keys must be uniform,** or queries count only some limits.
- **`plain` writes user IDs to the log pipeline.** Retention and access in Loki become part of the data's handling.
- **The histogram is wrong for two agentgateway shapes:** `requests` with `cost` are never observed, `tokens` without `cost` sometimes.
- **The event format is a contract** from its first release.

## Rejected alternatives

- **Transition events (`limit_over` / `limit_under`):** they flood for buckets at their limit, and a soft bucket's return under has no request that sees it.
- **A marker in Valkey (`SET NX` on over decisions) for global deduplication:** exact without Loki-side work, but a call on the over path and state in the server; `period_start` gets the same counts from duplicates.
- **Detecting the crossing from the backend's before and after:** free and atomic for `fixed` windows, but floods for buckets at their limit, as transitions do.
- **`detailed_metric` on the user entry with a mapper:** about twelve series per user and per limit, kept forever by the shipped mapper, and the ID glued to the key.
- **A job polling `/quota` for each active user:** nothing gives it the list of users, and it samples instead of seeing every decision.
- **A set or HyperLogLog of users over, in Valkey:** a write per over decision, and LogQL already counts distinct subjects from events.
- **The histogram with the counters' labels:** per-user series under `detailed_metric`.
- **Events in the debug log:** tied to `LOG_LEVEL`, and not a stable format.

## Challenge

As `AGENTS.md` asks, a subagent challenged each recommendation against the code and agentgateway v1.7.0's source, before the maintainer chose. What it changed:

- **The histogram's decision.** The first rule was "observe the check, at 0 hits". A `tokens` descriptor without `cost` checks with its input tokens, and its amendment can be 0: the rule now says which shapes it covers, and the docs require a `cost`.
- **The deduplication key.** A marker keyed by storage key would have written an event per `fixed` window: it is keyed by limit and values.
- **The histogram's encoding.** DogStatsD truncates timers to whole milliseconds, so a ratio of 0.85 would be sent as 0: it is sent multiplied. × 1000 was chosen first; building it showed the bounds 0.7 and 0.95 missed (see "Why 1024"), and the maintainer chose × 1024 after a further challenge.
- **The histogram's labels.** It first took the counters' labels; under `detailed_metric` that is per-user series: it takes the configuration path.
- **The descriptor field.** `full_key` holds request values under `detailed_metric`: a new field.
- **Repeated keys.** `#2` may be read by LogQL as `_2` and collide: `__2`.
- **Daily queries.** Grouping by `period_start` over a day exceeds Loki's series limit: a recording rule.
- **The token bucket's figures.** `level` before the hits, `under_at` from the wait already computed, `limit.value` the capacity rather than `requests_per_unit`.
- **Variable names.** `*_ENABLED`, as upstream names its booleans.
- **The deduplication map.** Bounded explicitly and sharded, as a single lock would serialise a flood of denials.

The maintainer then removed Valkey from deduplication (per instance, with `period_start` and distinct counts in Loki), added `subject` with `LIMIT_EVENTS_SUBJECT_KEYS`, then `hits`, the `written` counter and the recording rules. A last challenge, on those, changed:

- **Checks apart in deduplication.** With one key, a period opened by an amendment hid the denied checks after it, and denials counted on checks lost it. The key includes whether the decision is a check, a `check` field says so, and the map's bound doubles.
- **v1.6.0.** Its `hits_addend` construction is v1.7.0's; it amends from fewer places, which the Context says.
- **No evaluation delay in Loki.** The overlap of the 2-minute range is the only guard against late lines.
- **Two Loki rules instead of one, and an hourly rollup.** Distinct users from series without `period_start`, cheap over weeks; minutes over from series with it, rolled up hourly, as a week of per-period series can reach millions.
- **`max_query_series`** caps a rule's evaluation, not only ad-hoc queries.
