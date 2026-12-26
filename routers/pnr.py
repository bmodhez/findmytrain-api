"""PNR validation & official Indian Railways enquiry metadata endpoint."""

from __future__ import annotations

import re
from typing import Any, Dict

from fastapi import APIRouter, HTTPException, Response

router = APIRouter(prefix="/api/pnr", tags=["PNR"])

OFFICIAL_PNR_URL = "https://www.indianrail.gov.in/enquiry/PNR/PnrEnquiry.html"


@router.get("/{pnr}")
async def get_pnr_info(pnr: str, response: Response) -> Dict[str, Any]:
    """Validate 10-digit PNR and return official WebView enquiry target."""
    clean_pnr = pnr.strip()
    if not re.fullmatch(r"\d{10}", clean_pnr):
        raise HTTPException(status_code=400, detail="Invalid 10-digit PNR number")

    response.headers["Cache-Control"] = "private, no-store"
    return {
        "pnr": clean_pnr,
        "valid": True,
        "mode": "official_webview",
        "officialUrl": OFFICIAL_PNR_URL,
    }
