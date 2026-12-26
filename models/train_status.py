"""Pydantic models for train running status."""

from __future__ import annotations

from typing import List, Optional

from pydantic import BaseModel, Field


class TrainStop(BaseModel):
    """A single halt/station in the train's journey."""

    s: str = Field(..., description="Station code")
    n: str = Field(..., description="Station name")
    sa: Optional[str] = Field(None, description="Scheduled arrival (HH:MM)")
    sd: Optional[str] = Field(None, description="Scheduled departure (HH:MM)")
    aa: Optional[str] = Field(None, description="Actual/estimated arrival (HH:MM)")
    ad: Optional[str] = Field(None, description="Actual/estimated departure (HH:MM)")
    km: Optional[int] = Field(None, description="Distance from source in km")
    pf: Optional[str] = Field(None, description="Platform number")
    p: Optional[str] = Field(
        None,
        description="Status: arrived / departed / upcoming / not_departed / destination_reached",
    )


class TrainStatus(BaseModel):
    """Full live running status of a train."""

    tn: str = Field(..., description="Train number")
    nm: str = Field(..., description="Train name")
    dl: Optional[str] = Field(None, description="Delay string, e.g. 'Right Time' or '15 min late'")
    cs: Optional[str] = Field(
        None, description="Current station code (last reported)"
    )
    lu: Optional[str] = Field(None, description="Last updated ISO timestamp")
    status: Optional[str] = Field("on_time", description="on_time / late / very_late / cancelled")
    lat: Optional[float] = Field(None, description="Current train latitude")
    lng: Optional[float] = Field(None, description="Current train longitude")
    stops: List[TrainStop] = Field(default_factory=list, description="Ordered list of stops")
