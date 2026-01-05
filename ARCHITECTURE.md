# X-Ray Architecture

## Overview

X-Ray provides visibility into multi-step, non-deterministic AI pipelines. When your competitor matcher picks a laptop stand for a phone case, X-Ray shows you exactly which step failed and why.

```
┌─────────────────────────────────────────────────────────────┐
│                          SDK                                │
│                                                             │
│   with xray.run("pipeline", input={...}) as run:            │
│       with run.step("name", type="filter") as step:         │
│           step.input(candidates)                            │
│           step.output(filtered)                             │
│           step.rejected(rejected, group_by="reason")        │
│           step.reasoning("LLM explanation...")              │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼ (async, fail-open)
┌─────────────────────────────────────────────────────────────┐
│                         API                                 │
│                                                             │
│   POST /runs          → Ingest complete run + steps         │
│   GET  /runs/{id}     → Full run with all steps             │
│   GET  /runs          → Query runs (pipeline, status, tag)  │
│   GET  /steps         → Cross-pipeline step queries         │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                      Database                               │
│                                                             │
│   runs:  run_id, pipeline, status, input, output, tags      │
│   steps: step_id, run_id, name, step_type, sequence,        │
│          input_count, output_count, reasoning, payload      │
└─────────────────────────────────────────────────────────────┘
```

---

## Data Model

### Schema

```sql
CREATE TABLE runs (
    run_id TEXT PRIMARY KEY,
    pipeline TEXT NOT NULL,           -- "competitor_match", "categorization"
    status TEXT NOT NULL,             -- "completed", "failed"
    tags TEXT,                        -- JSON: ["debug", "prod"]
    input TEXT,                       -- JSON: pipeline input
    output TEXT,                      -- JSON: final result
    error TEXT,
    duration_ms INTEGER,
    created_at TEXT,
    completed_at TEXT
);

CREATE TABLE steps (
    step_id TEXT PRIMARY KEY,
    run_id TEXT REFERENCES runs(run_id),
    
    -- Queryable columns (fast SQL filtering)
    name TEXT NOT NULL,               -- "filter_by_price", "rank_candidates"
    step_type TEXT NOT NULL,          -- "filter", "llm", "search", "select"
    sequence INTEGER NOT NULL,
    input_count INTEGER,
    output_count INTEGER,
    duration_ms INTEGER,
    
    -- Full-text searchable
    reasoning TEXT,
    
    -- Flexible payload (JSONB)
    payload TEXT,
    
    created_at TEXT
);
```

### Why This Structure?

**Considered alternatives:**

| Approach | Rejected Because |
|----------|------------------|
| Single table with nested JSON | Can't efficiently query across runs |
| Fully normalized (candidates table, rejections table) | Over-engineering for debugging tool |
| Document store (MongoDB) | Loses JOIN capability for cross-pipeline queries |
| Event sourcing | Great for audit trails, painful for debugging queries |

**This design wins because:**

1. **Two tables = simple mental model.** Run contains steps. Steps belong to runs.

2. **Extracted columns enable fast queries.** `step_type`, `input_count`, `output_count` are SQL columns, not buried in JSON. Query "all filter steps with >90% drop" without JSON parsing:
   ```sql
   SELECT * FROM steps 
   WHERE step_type = 'filter' 
   AND (1.0 - output_count::float / input_count) > 0.9
   ```

3. **JSONB payload handles variability.** Different pipelines have different data shapes. The `payload` field absorbs this without schema changes.

4. **Text `reasoning` column enables search.** Find all runs where LLM mentioned "wrong category":
   ```sql
   SELECT * FROM steps WHERE reasoning LIKE '%wrong category%'
   ```
   (In production: use `TSVECTOR` for proper full-text search)

---

## Debugging Walkthrough

**Scenario:** Competitor selection returns a **laptop stand** for a **phone case**.

### Step 1: Find the run

```sql
SELECT run_id, status, output->>'title' as matched_title
FROM runs 
WHERE pipeline = 'competitor_match'
AND input->>'asin' = 'B08PHONECASE';
```

Result:
```
run_id: abc-123
status: completed
matched_title: "Rain Design mStand Laptop Stand"  ← Wrong!
```

### Step 2: Examine all steps

```sql
SELECT sequence, name, step_type, input_count, output_count,
       ROUND(1.0 - output_count::float / NULLIF(input_count, 0), 2) as drop_rate
FROM steps 
WHERE run_id = 'abc-123'
ORDER BY sequence;
```

Result:
```
seq | name              | type   | in   | out | drop_rate
----+-------------------+--------+------+-----+----------
1   | generate_keywords | llm    | NULL | 4   | NULL
2   | search_catalog    | search | 4    | 8   | NULL
3   | filter_candidates | filter | 8    | 3   | 0.63
4   | rank_candidates   | llm    | 3    | 3   | 0.00
5   | select_best       | select | 3    | 1   | 0.67
```

**Observation:** Filter only removed 63% of candidates. That seems low. Let's look at what passed through.

### Step 3: Check the LLM keyword generation

```sql
SELECT reasoning, payload->>'output' as keywords
FROM steps 
WHERE run_id = 'abc-123' AND name = 'generate_keywords';
```

Result:
```
reasoning: "Analyzed 'Phone Stand Holder'. Extracted key nouns: 'Stand', 'Holder'. 
           Generated keywords focusing on stand-related products."
keywords: ["stand", "holder", "mount", "desk stand"]
```

**Root cause found:** The LLM focused on "Stand" and "Holder" instead of "Phone". This caused the search to return laptop stands alongside phone stands.

### Step 4: Verify with rejection summary

```sql
SELECT payload->'rejected_summary' as rejections
FROM steps 
WHERE run_id = 'abc-123' AND name = 'filter_candidates';
```

Result:
```json
{
  "total": 5,
  "by_reason": {
    "price_out_of_range": 2,
    "self_match": 1,
    "low_rating": 0,
    "insufficient_reviews": 2
  }
}
```

**Note:** No "wrong_category" rejections. The filter didn't catch the category mismatch because it wasn't filtering by category at all—it only filtered by price, rating, and reviews.

**Fix:** Either improve keyword generation prompts OR add category-based filtering.

---

## Queryability

### The Challenge

Different pipelines have different steps:
- `competitor_match`: generate_keywords → search → filter → rank → select
- `categorization`: extract_attributes → match_categories → disambiguate → select
- `listing_optimization`: analyze → extract_patterns → generate → score → select

How do you query across all of them?

### The Solution: Step Type Convention

Every step declares a `step_type` from a controlled vocabulary:

| Type | Meaning | Standard Metrics |
|------|---------|------------------|
| `llm` | LLM generation/analysis | reasoning text |
| `filter` | Reduces candidate set | input_count, output_count |
| `search` | Retrieves candidates | input_count, output_count |
| `select` | Final selection | alternatives, confidence |
| `transform` | Data transformation | - |

**Cross-pipeline query examples:**

```sql
-- All filter steps with >90% drop rate (any pipeline)
SELECT r.pipeline, s.name, s.input_count, s.output_count
FROM steps s
JOIN runs r ON s.run_id = r.run_id
WHERE s.step_type = 'filter'
AND s.input_count > 0
AND (1.0 - s.output_count::float / s.input_count) > 0.9;

-- All LLM steps mentioning "category" (any pipeline)
SELECT r.pipeline, s.name, s.reasoning
FROM steps s
JOIN runs r ON s.run_id = r.run_id
WHERE s.step_type = 'llm'
AND s.reasoning LIKE '%category%';

-- Average drop rates by step type across all pipelines
SELECT step_type, 
       AVG(1.0 - output_count::float / NULLIF(input_count, 0)) as avg_drop
FROM steps
WHERE input_count > 0
GROUP BY step_type;
```

### Developer Contract

The SDK enforces conventions automatically:

```python
with run.step("my_filter", type="filter") as step:
    step.input(items)      # Auto-sets input_count = len(items)
    step.output(filtered)  # Auto-sets output_count = len(filtered)
```

Developers can't forget to set counts—the SDK handles it.

---

## Performance & Scale

### The 5,000 → 30 Problem

A filter step takes 5,000 candidates and outputs 30. Storing all 5,000 is expensive. Storing only 30 loses debugging information.

### Solution: Smart Sampling

The SDK automatically aggregates rejected items:

```python
step.rejected(rejected_items, group_by="reason", sample_per_group=5)
```

**What gets stored:**

```json
{
  "rejected_summary": {
    "total": 4970,
    "by_reason": {
      "price_out_of_range": 2500,
      "wrong_category": 2400,
      "low_rating": 70
    }
  },
  "rejected_samples": {
    "price_out_of_range": [
      {"asin": "B07X", "price": 150, "threshold": 100},
      {"asin": "B07Y", "price": 200, "threshold": 100}
    ],
    "wrong_category": [
      {"asin": "B09Z", "category": "Office Products"}
    ],
    "low_rating": [
      {"asin": "B08W", "rating": 3.2}
    ]
  }
}
```

**Why this works:**

1. **Summary tells you the distribution.** "2400 rejected for wrong category" immediately flags a problem.

2. **Samples let you inspect examples.** You see actual items that failed, not just counts.

3. **Grouped by reason.** You get samples of each failure type, not random samples that might all be the same reason.

4. **Bounded storage.** 5 samples per reason × 10 reasons = 50 items max, regardless of input size.

### Trade-offs

| Approach | Storage | Debug Value | Who Decides |
|----------|---------|-------------|-------------|
| Store all rejected | High | Complete | - |
| Random sample | Low | Incomplete | System |
| **Grouped sample** | Medium | High | **System + Developer** |
| Summary only | Minimal | Limited | - |

**Developer override:**

```python
# Full capture for debugging specific issues
step.rejected(items, sample_per_group=None)  # Store all

# Minimal for high-volume production
step.rejected(items, sample_per_group=2)
```

---

## Developer Experience

### Minimal Instrumentation

Wrap your pipeline in 10 lines:

```python
from xray import XRay
xray = XRay("http://localhost:8000")

def my_pipeline(input_data):
    with xray.run("my_pipeline", input=input_data) as run:
        
        result = existing_pipeline_code(input_data)
        
        run.output(result)
        return result
```

**What you get:** Run timing, input/output capture, success/failure status.

### Full Instrumentation

Add step-level visibility:

```python
def my_pipeline(input_data):
    with xray.run("my_pipeline", input=input_data) as run:
        
        with run.step("step1", type="llm") as step:
            result1 = llm_call(input_data)
            step.output(result1)
            step.reasoning(llm.last_response)
        
        with run.step("step2", type="filter") as step:
            step.input(result1)
            result2, rejected = filter_items(result1)
            step.output(result2)
            step.rejected(rejected, group_by="reason")
        
        with run.step("step3", type="select") as step:
            final = select_best(result2)
            step.output(final)
            step.alternatives(result2[1:5])
        
        run.output(final)
        return final
```

### Backend Unavailable

The SDK is designed to **fail open**:

```python
xray = XRay("http://localhost:8000", fail_open=True)  # Default

with xray.run("pipeline", input=data) as run:
    # If X-Ray API is down:
    # - Pipeline continues normally
    # - SDK logs error locally
    # - No exceptions raised
    # - Data is lost (acceptable trade-off)
    
    result = do_work()
    run.output(result)
    return result  # Always returns, even if X-Ray fails
```

**Why fail-open is the right default:**

1. Observability should never break production.
2. Missing some debug data is acceptable; crashing pipelines is not.
3. Developers can set `fail_open=False` for testing.

---

## Real-World Application

### System I've Worked On

**Content recommendation pipeline:**

1. User visits page → extract user signals (LLM)
2. Query content index → retrieve 500 candidates
3. Apply business rules → filter to 100
4. Score by relevance → rank all 100
5. Apply diversity rules → select final 10

**Debugging nightmare:** When users complained about irrelevant recommendations, we had no visibility into why specific items were selected. We'd add print statements, re-run with the same user, try to reproduce.

**How X-Ray would help:**

```python
with xray.run("recommendations", input={"user_id": user_id}) as run:
    
    with run.step("extract_signals", type="llm") as step:
        signals = extract_user_signals(user)
        step.output(signals)
        step.reasoning(llm.response)  # Why these signals?
    
    with run.step("retrieve", type="search") as step:
        candidates = index.search(signals)
        step.output_summary(count=len(candidates), sample=candidates[:20])
    
    with run.step("business_rules", type="filter") as step:
        step.input(candidates)
        filtered, rejected = apply_rules(candidates)
        step.output(filtered)
        step.rejected(rejected, group_by="rule_violated")  # Which rules killed what?
    
    with run.step("rank", type="llm") as step:
        ranked = score_relevance(filtered, user)
        step.output(ranked)
        step.reasoning(scoring_explanation)
    
    with run.step("diversify", type="select") as step:
        final = apply_diversity(ranked)
        step.output(final)
        step.alternatives(ranked[:20])  # What else was close?
```

**Retrofit approach:**

1. Add SDK import and `xray.run()` wrapper (5 minutes)
2. Add `run.step()` wrappers around existing function calls (30 minutes)
3. Add `.rejected()` calls to filter functions (15 minutes)
4. Add `.reasoning()` to LLM calls (10 minutes)

Total: ~1 hour to instrument existing pipeline.

---

## What's Next?

If shipping this SDK for production:

### Immediate (Week 1-2)

1. **Batch ingestion** — Accept multiple runs in one API call
2. **Compression** — GZIP payloads over the wire
3. **Retry with backoff** — SDK retries failed sends
4. **Local buffer** — Queue to disk if API is down, replay later

### Short-term (Month 1)

1. **PostgreSQL migration** — SQLite won't scale
2. **Proper full-text search** — TSVECTOR/GIN indexes for reasoning
3. **Computed columns** — `drop_rate` as generated column
4. **Retention policy** — Auto-delete runs older than N days

### Medium-term (Month 2-3)

1. **Web UI** — Visual pipeline explorer, not just JSON
2. **Alerting** — Notify when drop rates spike or confidence drops
3. **Comparison** — Side-by-side diff of two runs
4. **Replay** — Re-run a step with modified inputs

### Long-term

1. **Multi-language SDKs** — TypeScript, Go
2. **Streaming ingestion** — For long-running pipelines
3. **ML-powered anomaly detection** — Auto-flag unusual runs
4. **Integration with tracing** — Link X-Ray runs to OpenTelemetry traces

---

## Summary

| Aspect | Decision | Rationale |
|--------|----------|-----------|
| Data model | 2 tables + JSONB | Simple, queryable, flexible |
| Query strategy | Extracted columns + step_type | Fast cross-pipeline queries |
| Scale handling | Grouped sampling | Bounded storage, high debug value |
| SDK design | Context managers | Pythonic, exception-safe |
| Reliability | Fail-open, async | Never break production |
