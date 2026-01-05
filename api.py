"""
X-Ray API: Ingest and query pipeline debugging data.

Run:
    uvicorn api:app --reload --port 8000
"""

import json
import sqlite3
from datetime import datetime
from typing import Optional, Any
from contextlib import contextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

# ============================================================================
# Database Setup
# ============================================================================

DATABASE_PATH = Path("xray.db")

SCHEMA = """
-- Runs table: One row per pipeline execution
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    pipeline TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'running',
    tags TEXT,  -- JSON array
    input TEXT,  -- JSON
    output TEXT,  -- JSON
    error TEXT,
    duration_ms INTEGER,
    created_at TEXT DEFAULT (datetime('now')),
    completed_at TEXT
);

-- Steps table: One row per step in a pipeline
CREATE TABLE IF NOT EXISTS steps (
    step_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    
    -- Queryable columns (the "skeleton")
    name TEXT NOT NULL,
    step_type TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    input_count INTEGER,
    output_count INTEGER,
    duration_ms INTEGER,
    
    -- Computed: drop_rate (SQLite doesn't support generated columns well, compute on read)
    
    -- Full-text searchable
    reasoning TEXT,
    
    -- Flexible payload (the "body")
    payload TEXT,  -- JSON
    
    created_at TEXT DEFAULT (datetime('now'))
);

-- Indexes for common queries
CREATE INDEX IF NOT EXISTS idx_runs_pipeline ON runs(pipeline);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS idx_runs_created ON runs(created_at);
CREATE INDEX IF NOT EXISTS idx_steps_run_id ON steps(run_id);
CREATE INDEX IF NOT EXISTS idx_steps_type ON steps(step_type);
CREATE INDEX IF NOT EXISTS idx_steps_name ON steps(name);
"""


def init_db():
    """Initialize database with schema."""
    with sqlite3.connect(DATABASE_PATH) as conn:
        conn.executescript(SCHEMA)
        conn.commit()


@contextmanager
def get_db():
    """Get database connection."""
    conn = sqlite3.connect(DATABASE_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


# Initialize on module load
init_db()


# ============================================================================
# Pydantic Models
# ============================================================================

class StepPayload(BaseModel):
    input: Optional[Any] = None
    output: Optional[Any] = None
    rejected_summary: Optional[dict] = None
    rejected_samples: Optional[dict] = None
    alternatives: Optional[list] = None
    metrics: Optional[dict] = None
    error: Optional[str] = None


class StepCreate(BaseModel):
    step_id: str
    name: str
    step_type: str
    sequence: int
    input_count: Optional[int] = None
    output_count: Optional[int] = None
    duration_ms: Optional[int] = None
    reasoning: Optional[str] = None
    payload: Optional[StepPayload] = None


class RunCreate(BaseModel):
    run_id: str
    pipeline: str
    status: str = "completed"
    tags: Optional[list[str]] = None
    input: Optional[dict] = None
    output: Optional[Any] = None
    error: Optional[str] = None
    duration_ms: Optional[int] = None
    steps: list[StepCreate] = []


class StepResponse(BaseModel):
    step_id: str
    run_id: str
    name: str
    step_type: str
    sequence: int
    input_count: Optional[int]
    output_count: Optional[int]
    drop_rate: Optional[float]
    duration_ms: Optional[int]
    reasoning: Optional[str]
    payload: Optional[dict]
    created_at: str


class RunResponse(BaseModel):
    run_id: str
    pipeline: str
    status: str
    tags: Optional[list[str]]
    input: Optional[dict]
    output: Optional[Any]
    error: Optional[str]
    duration_ms: Optional[int]
    created_at: str
    completed_at: Optional[str]
    steps: Optional[list[StepResponse]] = None


class RunListResponse(BaseModel):
    runs: list[RunResponse]
    total: int
    limit: int
    offset: int


class StepListResponse(BaseModel):
    steps: list[StepResponse]
    total: int
    limit: int
    offset: int


# ============================================================================
# FastAPI App
# ============================================================================

app = FastAPI(
    title="X-Ray API",
    description="Debug non-deterministic AI pipelines",
    version="1.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ============================================================================
# Helper Functions
# ============================================================================

def compute_drop_rate(input_count: Optional[int], output_count: Optional[int]) -> Optional[float]:
    """Compute drop rate from input/output counts."""
    if input_count is None or output_count is None or input_count == 0:
        return None
    return round(1 - (output_count / input_count), 4)


def row_to_step(row: sqlite3.Row) -> StepResponse:
    """Convert database row to StepResponse."""
    payload = json.loads(row["payload"]) if row["payload"] else None
    return StepResponse(
        step_id=row["step_id"],
        run_id=row["run_id"],
        name=row["name"],
        step_type=row["step_type"],
        sequence=row["sequence"],
        input_count=row["input_count"],
        output_count=row["output_count"],
        drop_rate=compute_drop_rate(row["input_count"], row["output_count"]),
        duration_ms=row["duration_ms"],
        reasoning=row["reasoning"],
        payload=payload,
        created_at=row["created_at"]
    )


def row_to_run(row: sqlite3.Row, include_steps: bool = False) -> RunResponse:
    """Convert database row to RunResponse."""
    tags = json.loads(row["tags"]) if row["tags"] else None
    input_data = json.loads(row["input"]) if row["input"] else None
    output_data = json.loads(row["output"]) if row["output"] else None
    
    return RunResponse(
        run_id=row["run_id"],
        pipeline=row["pipeline"],
        status=row["status"],
        tags=tags,
        input=input_data,
        output=output_data,
        error=row["error"],
        duration_ms=row["duration_ms"],
        created_at=row["created_at"],
        completed_at=row["completed_at"],
        steps=None  # Populated separately if needed
    )


# ============================================================================
# Endpoints
# ============================================================================

@app.get("/")
def root():
    """Health check."""
    return {"status": "ok", "service": "xray-api"}


@app.post("/runs", response_model=RunResponse)
def create_run(run: RunCreate):
    """
    Ingest a complete pipeline run with all steps.
    
    This is the primary ingestion endpoint. The SDK sends the entire run
    (including all steps) in a single request after the pipeline completes.
    """
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Insert run
        cursor.execute("""
            INSERT INTO runs (run_id, pipeline, status, tags, input, output, error, duration_ms, completed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, datetime('now'))
        """, (
            run.run_id,
            run.pipeline,
            run.status,
            json.dumps(run.tags) if run.tags else None,
            json.dumps(run.input) if run.input else None,
            json.dumps(run.output) if run.output is not None else None,
            run.error,
            run.duration_ms
        ))
        
        # Insert steps
        for step in run.steps:
            cursor.execute("""
                INSERT INTO steps (step_id, run_id, name, step_type, sequence, input_count, output_count, duration_ms, reasoning, payload)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                step.step_id,
                run.run_id,
                step.name,
                step.step_type,
                step.sequence,
                step.input_count,
                step.output_count,
                step.duration_ms,
                step.reasoning,
                json.dumps(step.payload.model_dump()) if step.payload else None
            ))
        
        conn.commit()
        
        # Fetch and return the created run
        cursor.execute("SELECT * FROM runs WHERE run_id = ?", (run.run_id,))
        row = cursor.fetchone()
        return row_to_run(row)


@app.get("/runs/{run_id}", response_model=RunResponse)
def get_run(run_id: str):
    """
    Get a single run with all its steps.
    
    This is the primary debugging endpoint. Returns the full run
    including all steps with their payloads.
    """
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Get run
        cursor.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,))
        run_row = cursor.fetchone()
        
        if not run_row:
            raise HTTPException(status_code=404, detail="Run not found")
        
        # Get steps
        cursor.execute("""
            SELECT * FROM steps 
            WHERE run_id = ? 
            ORDER BY sequence
        """, (run_id,))
        step_rows = cursor.fetchall()
        
        run = row_to_run(run_row)
        run.steps = [row_to_step(row) for row in step_rows]
        
        return run


@app.get("/runs", response_model=RunListResponse)
def list_runs(
    pipeline: Optional[str] = Query(None, description="Filter by pipeline name"),
    status: Optional[str] = Query(None, description="Filter by status (completed, failed)"),
    tag: Optional[str] = Query(None, description="Filter by tag"),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0)
):
    """
    Query runs with filters.
    
    Examples:
        GET /runs?pipeline=competitor_match&status=failed
        GET /runs?tag=debug&limit=10
    """
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Build query
        conditions = []
        params = []
        
        if pipeline:
            conditions.append("pipeline = ?")
            params.append(pipeline)
        
        if status:
            conditions.append("status = ?")
            params.append(status)
        
        if tag:
            conditions.append("tags LIKE ?")
            params.append(f'%"{tag}"%')
        
        where_clause = " AND ".join(conditions) if conditions else "1=1"
        
        # Get total count
        cursor.execute(f"SELECT COUNT(*) FROM runs WHERE {where_clause}", params)
        total = cursor.fetchone()[0]
        
        # Get runs
        cursor.execute(f"""
            SELECT * FROM runs 
            WHERE {where_clause}
            ORDER BY created_at DESC
            LIMIT ? OFFSET ?
        """, params + [limit, offset])
        
        runs = [row_to_run(row) for row in cursor.fetchall()]
        
        return RunListResponse(
            runs=runs,
            total=total,
            limit=limit,
            offset=offset
        )


@app.get("/steps", response_model=StepListResponse)
def list_steps(
    run_id: Optional[str] = Query(None, description="Filter by run ID"),
    step_type: Optional[str] = Query(None, description="Filter by step type (filter, llm, search, select)"),
    name: Optional[str] = Query(None, description="Filter by step name"),
    min_drop_rate: Optional[float] = Query(None, ge=0, le=1, description="Minimum drop rate (0-1)"),
    search: Optional[str] = Query(None, description="Full-text search in reasoning"),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0)
):
    """
    Query steps across all runs.
    
    This enables cross-pipeline analysis like:
        - "Show all filter steps with >90% drop rate"
        - "Find all LLM steps mentioning 'category'"
    
    Examples:
        GET /steps?step_type=filter&min_drop_rate=0.9
        GET /steps?search=wrong%20category
    """
    with get_db() as conn:
        cursor = conn.cursor()
        
        # Build query
        conditions = []
        params = []
        
        if run_id:
            conditions.append("run_id = ?")
            params.append(run_id)
        
        if step_type:
            conditions.append("step_type = ?")
            params.append(step_type)
        
        if name:
            conditions.append("name = ?")
            params.append(name)
        
        if min_drop_rate is not None:
            # Compute drop rate in query
            conditions.append("""
                input_count > 0 
                AND (1.0 - (CAST(output_count AS FLOAT) / input_count)) >= ?
            """)
            params.append(str(min_drop_rate))
        
        if search:
            # Simple LIKE search (use FTS in production)
            conditions.append("reasoning LIKE ?")
            params.append(f"%{search}%")
        
        where_clause = " AND ".join(conditions) if conditions else "1=1"
        
        # Get total count
        cursor.execute(f"SELECT COUNT(*) FROM steps WHERE {where_clause}", params)
        total = cursor.fetchone()[0]
        
        # Get steps
        cursor.execute(f"""
            SELECT * FROM steps 
            WHERE {where_clause}
            ORDER BY created_at DESC
            LIMIT ? OFFSET ?
        """, params + [limit, offset])
        
        steps = [row_to_step(row) for row in cursor.fetchall()]
        
        return StepListResponse(
            steps=steps,
            total=total,
            limit=limit,
            offset=offset
        )


@app.get("/stats")
def get_stats(pipeline: Optional[str] = None):
    """
    Get aggregate statistics.
    
    Useful for dashboards and monitoring.
    """
    with get_db() as conn:
        cursor = conn.cursor()
        
        pipeline_filter = "WHERE pipeline = ?" if pipeline else ""
        params = [pipeline] if pipeline else []
        
        # Run counts by status
        cursor.execute(f"""
            SELECT status, COUNT(*) as count
            FROM runs {pipeline_filter}
            GROUP BY status
        """, params)
        status_counts = {row["status"]: row["count"] for row in cursor.fetchall()}
        
        # Average drop rates by step type
        cursor.execute("""
            SELECT 
                s.step_type,
                AVG(1.0 - (CAST(s.output_count AS FLOAT) / NULLIF(s.input_count, 0))) as avg_drop_rate,
                COUNT(*) as count
            FROM steps s
            JOIN runs r ON s.run_id = r.run_id
            WHERE s.input_count > 0
            GROUP BY s.step_type
        """)
        drop_rates = {
            row["step_type"]: {
                "avg_drop_rate": round(row["avg_drop_rate"], 4) if row["avg_drop_rate"] else None,
                "count": row["count"]
            }
            for row in cursor.fetchall()
        }
        
        # Recent runs
        cursor.execute(f"""
            SELECT COUNT(*) as count
            FROM runs 
            WHERE created_at > datetime('now', '-1 hour')
            {' AND pipeline = ?' if pipeline else ''}
        """, params)
        recent_count = cursor.fetchone()["count"]
        
        return {
            "runs_by_status": status_counts,
            "drop_rates_by_step_type": drop_rates,
            "runs_last_hour": recent_count
        }


@app.delete("/runs/{run_id}")
def delete_run(run_id: str):
    """Delete a run and its steps."""
    with get_db() as conn:
        cursor = conn.cursor()
        
        cursor.execute("DELETE FROM steps WHERE run_id = ?", (run_id,))
        cursor.execute("DELETE FROM runs WHERE run_id = ?", (run_id,))
        
        if cursor.rowcount == 0:
            raise HTTPException(status_code=404, detail="Run not found")
        
        conn.commit()
        return {"deleted": run_id}


@app.delete("/runs")
def delete_all_runs():
    """Delete all runs and steps. Use with caution."""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM steps")
        cursor.execute("DELETE FROM runs")
        conn.commit()
        return {"deleted": "all"}


# ============================================================================
# Main
# ============================================================================

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
