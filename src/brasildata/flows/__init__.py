"""Flows e tasks Prefect 3 do pipeline Medalhão BrasilData."""

from brasildata.flows.medallion_flow import (
    brasildata_medallion_flow,
    serve_pipeline,
)

__all__ = ["brasildata_medallion_flow", "serve_pipeline"]

