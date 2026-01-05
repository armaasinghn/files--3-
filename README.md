# X-Ray SDK

Debug non-deterministic AI pipelines. When your competitor matcher picks a laptop stand for a phone case, X-Ray shows you exactly which step failed and why.

## Quick Start

```bash
# Install dependencies
pip install fastapi uvicorn httpx

# Start API server
uvicorn api:app --port 8000

# Run demo (in another terminal)
python demo.py
```

## Usage

```python
from xray import XRay

xray = XRay("http://localhost:8000")

with xray.run("competitor_match", input={"asin": "B07X"}) as run:
    
    # Step 1: Generate keywords
    with run.step("generate_keywords", type="llm") as step:
        keywords = llm.generate(product)
        step.output(keywords)
        step.reasoning(llm.last_response)
    
    # Step 2: Filter candidates
    with run.step("filter", type="filter") as step:
        step.input(candidates)           # Auto-captures count
        filtered, rejected = filter(candidates)
        step.output(filtered)            # Auto-captures count
        step.rejected(rejected, group_by="reason")  # Smart sampling
    
    # Step 3: Select best
    with run.step("select", type="select") as step:
        best = select_best(filtered)
        step.output(best)
        step.alternatives(filtered[1:5])  # Show runner-ups
        step.metric("confidence", 0.92)
    
    run.output(best)
```

## Debugging

Find the bad run:
```bash
curl "http://localhost:8000/runs?pipeline=competitor_match&status=failed"
```

Get full details:
```bash
curl "http://localhost:8000/runs/{run_id}"
```

Find aggressive filters:
```bash
curl "http://localhost:8000/steps?step_type=filter&min_drop_rate=0.9"
```

Search LLM reasoning:
```bash
curl "http://localhost:8000/steps?search=wrong%20category"
```

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `POST /runs` | Ingest a complete run with steps |
| `GET /runs/{id}` | Get run with all steps |
| `GET /runs` | Query runs (pipeline, status, tag) |
| `GET /steps` | Query steps across runs |
| `GET /stats` | Aggregate statistics |

## Files

```
xray.py          # SDK (150 lines)
api.py           # FastAPI server (300 lines)
demo.py          # Working demo (200 lines)
ARCHITECTURE.md  # Design decisions
```

## Key Features

- **Fail-open**: SDK never crashes your pipeline
- **Smart sampling**: 5000 rejected items → summary + samples
- **Cross-pipeline queries**: Find all filter steps with >90% drop rate
- **Full-text search**: Search LLM reasoning across all runs

## License

MIT
