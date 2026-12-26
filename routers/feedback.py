"""Public submission APIs for Issue Reports, Feature Suggestions, and User Feedback."""

from __future__ import annotations

from typing import Any, Dict, Optional

from fastapi import APIRouter, HTTPException, Response
from pydantic import BaseModel, Field

from services import feedback_store
from services.feedback_store import FeedbackStorageError

router = APIRouter(prefix="/api", tags=["Feedback & Support"])


class IssueReportRequest(BaseModel):
    userId: Optional[str] = Field(None, max_length=64)
    category: str = Field(..., min_length=2, max_length=64)
    description: str = Field(..., min_length=10, max_length=2000)
    contact: Optional[str] = Field(None, max_length=120)
    clientRequestId: Optional[str] = Field(None, max_length=64)


class FeatureSuggestionRequest(BaseModel):
    userId: Optional[str] = Field(None, max_length=64)
    title: str = Field(..., min_length=3, max_length=160)
    description: str = Field(..., min_length=10, max_length=2000)
    clientRequestId: Optional[str] = Field(None, max_length=64)


class UserFeedbackRequest(BaseModel):
    userId: Optional[str] = Field(None, max_length=64)
    rating: int = Field(..., ge=1, le=5)
    message: str = Field("", max_length=2000)
    clientRequestId: Optional[str] = Field(None, max_length=64)


@router.post("/issues", status_code=201)
async def submit_issue_report(
    body: IssueReportRequest,
    response: Response,
) -> Dict[str, Any]:
    """Validate and persist a user Issue Report into the database."""
    response.headers["Cache-Control"] = "no-store"
    try:
        row, deduplicated = await feedback_store.create_issue_report(
            category=body.category,
            description=body.description,
            contact=body.contact,
            user_id=body.userId,
            client_request_id=body.clientRequestId,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except FeedbackStorageError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    return {
        "status": "ok",
        "saved": True,
        "deduplicated": deduplicated,
        "storage": feedback_store.active_storage_mode(),
        "record": row,
    }


@router.post("/suggestions", status_code=201)
async def submit_feature_suggestion(
    body: FeatureSuggestionRequest,
    response: Response,
) -> Dict[str, Any]:
    """Validate and persist a Feature Suggestion into the database."""
    response.headers["Cache-Control"] = "no-store"
    try:
        row, deduplicated = await feedback_store.create_feature_suggestion(
            title=body.title,
            description=body.description,
            user_id=body.userId,
            client_request_id=body.clientRequestId,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except FeedbackStorageError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    return {
        "status": "ok",
        "saved": True,
        "deduplicated": deduplicated,
        "storage": feedback_store.active_storage_mode(),
        "record": row,
    }


@router.post("/feedback", status_code=201)
async def submit_user_feedback(
    body: UserFeedbackRequest,
    response: Response,
) -> Dict[str, Any]:
    """Validate and persist an in-app rating / feedback entry into the database."""
    response.headers["Cache-Control"] = "no-store"
    try:
        row, deduplicated = await feedback_store.create_user_feedback(
            rating=body.rating,
            message=body.message,
            user_id=body.userId,
            client_request_id=body.clientRequestId,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except FeedbackStorageError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    return {
        "status": "ok",
        "saved": True,
        "deduplicated": deduplicated,
        "storage": feedback_store.active_storage_mode(),
        "record": row,
    }
