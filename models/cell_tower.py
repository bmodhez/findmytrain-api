"""Pydantic models for cell-tower crowd-sourced data."""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field


class CellTowerReport(BaseModel):
    """A single cell-tower observation sent by a client device."""

    mcc: int = Field(..., description="Mobile Country Code")
    mnc: int = Field(..., description="Mobile Network Code")
    lac: int = Field(..., description="Location Area Code")
    cellId: int = Field(..., description="Cell ID")
    lat: float = Field(..., description="Device latitude at observation time")
    lon: float = Field(..., description="Device longitude at observation time")
    trainNo: Optional[str] = Field(None, description="Train number if known")
    ts: Optional[str] = Field(None, description="ISO-8601 timestamp of observation")


class CellTowerLocation(BaseModel):
    """Resolved location for a cell tower (averaged from reports)."""

    mcc: int
    mnc: int
    lac: int
    cellId: int
    lat: float
    lon: float
    sample_count: int = Field(0, description="Number of reports used to compute the average")
    nearest_station: Optional[dict] = Field(None, description="Closest railway station if matched")
    storage: Optional[str] = Field(None, description="Storage backend serving this lookup")
