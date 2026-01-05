"""
X-Ray SDK: Debug non-deterministic AI pipelines.

Usage:
    from xray import XRay
    
    xray = XRay("http://localhost:8000")
    
    with xray.run("competitor_match", input={"asin": "B07X"}) as run:
        with run.step("filter", type="filter") as step:
            step.input(candidates)
            step.output(filtered)
            step.rejected(rejected_items, group_by="reason")
        
        run.output(result)
"""

import uuid
import time
import random
import logging
import threading
from datetime import datetime
from typing import Any, Optional
from collections import defaultdict
from dataclasses import dataclass, field
from contextlib import contextmanager

try:
    import httpx
    HAS_HTTPX = True
except ImportError:
    httpx = None  # type: ignore
    HAS_HTTPX = False

# httpx is imported lazily inside the send methods so the package
# is optional at runtime. This avoids hard dependency during import.

if not HAS_HTTPX:
    httpx = None  # type: ignore

logger = logging.getLogger("xray")


@dataclass
class StepData:
    """Internal representation of a step."""
    id: str
    name: str
    step_type: str
    sequence: int
    started_at: datetime = field(default_factory=datetime.utcnow)
    completed_at: Optional[datetime] = None
    duration_ms: Optional[int] = None
    
    input_data: Optional[Any] = None
    output_data: Optional[Any] = None
    input_count: Optional[int] = None
    output_count: Optional[int] = None
    
    rejected_summary: Optional[dict] = None
    rejected_samples: Optional[dict] = None
    
    alternatives: Optional[list] = None
    reasoning: Optional[str] = None
    metrics: dict = field(default_factory=dict)
    error: Optional[str] = None

    def to_dict(self) -> dict:
        """Convert to API payload."""
        return {
            "step_id": self.id,
            "name": self.name,
            "step_type": self.step_type,
            "sequence": self.sequence,
            "input_count": self.input_count,
            "output_count": self.output_count,
            "duration_ms": self.duration_ms,
            "reasoning": self.reasoning,
            "payload": {
                "input": self._truncate(self.input_data),
                "output": self._truncate(self.output_data),
                "rejected_summary": self.rejected_summary,
                "rejected_samples": self.rejected_samples,
                "alternatives": self.alternatives,
                "metrics": self.metrics,
                "error": self.error,
            }
        }
    
    def _truncate(self, data: Any, max_items: int = 100) -> Any:
        """Truncate large lists to prevent payload explosion."""
        if isinstance(data, list) and len(data) > max_items:
            return {
                "_truncated": True,
                "_total_count": len(data),
                "items": data[:max_items]
            }
        return data


class StepContext:
    """Context manager for a single step in a pipeline."""
    
    def __init__(self, step_data: StepData):
        self._data = step_data
    
    def input(self, data: Any) -> "StepContext":
        """Record step input. Auto-captures count if list."""
        self._data.input_data = data
        if isinstance(data, (list, tuple)):
            self._data.input_count = len(data)
        return self
    
    def output(self, data: Any) -> "StepContext":
        """Record step output. Auto-captures count if list."""
        self._data.output_data = data
        if isinstance(data, (list, tuple)):
            self._data.output_count = len(data)
        return self
    
    def rejected(
        self, 
        items: list, 
        group_by: Optional[str] = None,
        sample_per_group: int = 5,
        total_sample: int = 50
    ) -> "StepContext":
        """
        Record rejected items with smart sampling.
        
        Args:
            items: List of rejected items
            group_by: Key to group rejections by (e.g., "reason", "rejection_reason")
            sample_per_group: Number of samples to keep per group
            total_sample: Total samples if not grouping
        """
        if not items:
            self._data.rejected_summary = {"total": 0}
            self._data.rejected_samples = {}
            return self
        
        if group_by:
            # Group by reason and sample each group
            grouped = defaultdict(list)
            for item in items:
                if isinstance(item, dict):
                    reason = item.get(group_by, "unknown")
                else:
                    reason = "unknown"
                grouped[reason].append(item)
            
            self._data.rejected_summary = {
                "total": len(items),
                "by_reason": {r: len(v) for r, v in grouped.items()}
            }
            self._data.rejected_samples = {
                r: v[:sample_per_group] for r, v in grouped.items()
            }
        else:
            # Random sample without grouping
            sample = random.sample(items, min(total_sample, len(items)))
            self._data.rejected_summary = {"total": len(items)}
            self._data.rejected_samples = {"_ungrouped": sample}
        
        return self
    
    def alternatives(self, items: list, max_items: int = 10) -> "StepContext":
        """Record alternative options that were considered."""
        self._data.alternatives = items[:max_items]
        return self
    
    def reasoning(self, text: str) -> "StepContext":
        """Record LLM reasoning or decision explanation."""
        self._data.reasoning = text
        return self
    
    def metric(self, key: str, value: Any) -> "StepContext":
        """Record arbitrary metric."""
        self._data.metrics[key] = value
        return self
    
    def metrics(self, data: dict) -> "StepContext":
        """Record multiple metrics at once."""
        self._data.metrics.update(data)
        return self
    
    def error(self, message: str) -> "StepContext":
        """Record an error that occurred in this step."""
        self._data.error = message
        return self
    
    
class RunContext:
    """Context manager for a complete pipeline run."""
    
    def __init__(
        self, 
        run_id: str,
        pipeline: str, 
        input_data: dict, 
        tags: Optional[list] = None,
        client: Optional["XRayClient"] = None
    ):
        self.run_id = run_id
        self.pipeline = pipeline
        self.input_data = input_data
        self.tags = tags or []
        self.output_data: Optional[Any] = None
        self.status = "running"
        self.steps: list[StepData] = []
        self._step_sequence = 0
        self._client = client
        self._started_at = datetime.now()
        self._error: Optional[str] = None
    
    @contextmanager
    def step(self, name: str, type: str):
        """
        Create a step context.
        
        Args:
            name: Human-readable step name (e.g., "filter_by_price")
            type: Step type for cross-pipeline queries ("filter", "llm", "search", "select", "transform")
        """
        self._step_sequence += 1
        step_data = StepData(
            id=str(uuid.uuid4()),
            name=name,
            step_type=type,
            sequence=self._step_sequence
        )
        
        ctx = StepContext(step_data)
        start_time = time.time()
        
        try:
            yield ctx
        except Exception as e:
            step_data.error = str(e)
            raise
        finally:
            step_data.completed_at = datetime.now()
            step_data.duration_ms = int((time.time() - start_time) * 1000)
            self.steps.append(step_data)
    
    def output(self, data: Any) -> "RunContext":
        """Record final pipeline output."""
        self.output_data = data
        return self
    
    def tag(self, *tags: str) -> "RunContext":
        """Add tags to this run."""
        self.tags.extend(tags)
        return self
    
    def fail(self, error: str) -> "RunContext":
        """Mark run as failed with error message."""
        self.status = "failed"
        self._error = error
        return self
    
    def to_dict(self) -> dict:
        """Convert to API payload."""
        completed_at = datetime.now()
        duration_ms = int((completed_at - self._started_at).total_seconds() * 1000)
        
        return {
            "run_id": self.run_id,
            "pipeline": self.pipeline,
            "status": self.status,
            "tags": self.tags,
            "input": self.input_data,
            "output": self.output_data,
            "error": self._error,
            "duration_ms": duration_ms,
            "steps": [s.to_dict() for s in self.steps]
        }
    
    
class XRayClient:
    """HTTP client for X-Ray API with async sending."""
    
    def __init__(self, endpoint: str, timeout: float = 5.0, async_send: bool = True):
        self.endpoint = endpoint.rstrip("/")
        self.timeout = timeout
        self.async_send = async_send
        self._queue: list[dict] = []
        self._lock = threading.Lock()
    
    def send_run(self, run_data: dict) -> bool:
        """Send run data to API."""
        if not HAS_HTTPX:
            logger.warning("httpx not installed, skipping send")
            return False

        if self.async_send:
            self._send_async(run_data)
            return True
        else:
            return self._send_sync(run_data)
    
    def _send_sync(self, run_data: dict) -> bool:
        """Synchronous send."""
        try:
          with httpx.Client(timeout=self.timeout) as client:
                response = client.post(f"{self.endpoint}/runs", json=run_data)
                response.raise_for_status()
                return True
        except Exception as e:
            logger.error(f"Failed to send run: {e}")
            return False
    
    def _send_async(self, run_data: dict):
        """Fire-and-forget async send."""
        thread = threading.Thread(
            target=self._send_sync,
            args=(run_data,),
            daemon=True
        )
        thread.start()
    
    
class XRay:
    """
    X-Ray SDK entry point.
    
    Usage:
        xray = XRay("http://localhost:8000")
        
        with xray.run("pipeline_name", input={"key": "value"}) as run:
            with run.step("step_name", type="filter") as step:
                step.input(data)
                step.output(result)
            
            run.output(final_result)
    """
    
    def __init__(
        self, 
        endpoint: str = "http://localhost:8000",
        enabled: bool = True,
        async_send: bool = True,
        fail_open: bool = True
    ):
        """
        Initialize X-Ray SDK.
        
        Args:
            endpoint: X-Ray API endpoint
            enabled: Whether to actually send data (False for testing)
            async_send: Send data asynchronously (non-blocking)
            fail_open: If True, exceptions in X-Ray never crash the pipeline
        """
        self.endpoint = endpoint
        self.enabled = enabled
        self.fail_open = fail_open
        self._client = XRayClient(endpoint, async_send=async_send) if enabled else None
    
    @contextmanager
    def run(
        self, 
        pipeline: str, 
        input: dict,
        tags: Optional[list[str]] = None
    ):
        """
        Start a new pipeline run.
        
        Args:
            pipeline: Pipeline name (e.g., "competitor_match", "categorization")
            input: Pipeline input data
            tags: Optional tags for filtering runs
        
        Yields:
            RunContext for recording steps and output
        """
        run_id = str(uuid.uuid4())
        run_ctx = RunContext(
            run_id=run_id,
            pipeline=pipeline,
            input_data=input,
            tags=tags,
            client=self._client
        )
        
        try:
            yield run_ctx
            
            # Mark as completed if not explicitly failed
            if run_ctx.status == "running":
                run_ctx.status = "completed"
                
        except Exception as e:
            run_ctx.status = "failed"
            run_ctx._error = str(e)
            
            if not self.fail_open:
                raise
            else:
                logger.error(f"Pipeline error (fail_open=True): {e}")
                raise  # Still raise, but X-Ray won't cause additional failures
                
        finally:
            # Send data to API
            if self._client and self.enabled:
                try:
                    self._client.send_run(run_ctx.to_dict())
                except Exception as e:
                    if self.fail_open:
                        logger.error(f"X-Ray send failed (fail_open=True): {e}")
                    else:
                        raise
    
    
# Convenience: Create a disabled instance for testing
class NoOpXRay:
    """A no-op X-Ray instance that does nothing."""
    
    @contextmanager
    def run(self, *args, **kwargs):
        yield NoOpRunContext()
    
    
class NoOpRunContext:
    """A no-op run context that does nothing."""
    
    @contextmanager  
    def step(self, *args, **kwargs):
        yield NoOpStepContext()
    
    def output(self, *args, **kwargs):
        return self
    
    def tag(self, *args, **kwargs):
        return self
    
    
class NoOpStepContext:
    """A no-op step context that does nothing."""
    
    def input(self, *args, **kwargs): return self
    def output(self, *args, **kwargs): return self
    def rejected(self, *args, **kwargs): return self
    def alternatives(self, *args, **kwargs): return self
    def reasoning(self, *args, **kwargs): return self
    def metric(self, *args, **kwargs): return self
    def metrics(self, *args, **kwargs): return self
    def error(self, *args, **kwargs): return self
    
    
# Export
__all__ = ["XRay", "NoOpXRay", "RunContext", "StepContext"]
