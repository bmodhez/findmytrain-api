"""Play Store compliance pages: landing site, terms, data deletion, and contact."""

from __future__ import annotations

import html
import os

from fastapi import APIRouter
from fastapi.responses import HTMLResponse

router = APIRouter(tags=["Legal & Play Store"])


def _support_email() -> str:
    return (os.getenv("SUPPORT_EMAIL") or "support@findmytrain.app").strip()


def _render_page(title: str, active: str, body_html: str) -> HTMLResponse:
    """Render a minimal, mobile-friendly HTML page matching Find My Train (#1976D2)."""
    safe_title = html.escape(title)
    nav_items = [
        ("/site", "Home", "site"),
        ("/privacy", "Privacy", "privacy"),
        ("/terms", "Terms", "terms"),
        ("/data-deletion", "Data Deletion", "deletion"),
        ("/contact", "Contact", "contact"),
    ]
    nav_links = " ".join(
        f'<a href="{href}" class="nav{" active" if key == active else ""}">{label}</a>'
        for href, label, key in nav_items
    )
    doc = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{safe_title} – Find My Train</title>
  <style>
    :root {{ color-scheme: light dark; }}
    body {{
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      max-width: 780px;
      margin: 0 auto;
      padding: 20px 16px 48px;
      line-height: 1.6;
      color: #212121;
      background: #f5f5f5;
    }}
    @media (prefers-color-scheme: dark) {{
      body {{ color: #e8eaed; background: #12151a; }}
      .card {{ background: #1c2128 !important; border-color: #2d3440 !important; }}
      a {{ color: #64b5f6; }}
      .nav {{ color: #cfd8dc !important; }}
      .nav.active {{ background: #1976d2 !important; color: #fff !important; }}
    }}
    .topbar {{
      background: #1976d2;
      color: #fff;
      padding: 16px 18px;
      border-radius: 8px;
      margin-bottom: 14px;
    }}
    .topbar h1 {{ margin: 0; font-size: 1.35rem; }}
    .topbar p {{ margin: 4px 0 0; font-size: 0.9rem; opacity: 0.92; }}
    .navbar {{
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      margin-bottom: 16px;
    }}
    .nav {{
      text-decoration: none;
      padding: 6px 12px;
      border-radius: 6px;
      font-size: 0.9rem;
      color: #1976d2;
      background: rgba(25, 118, 210, 0.08);
    }}
    .nav.active {{
      background: #1976d2;
      color: #fff;
      font-weight: 600;
    }}
    .card {{
      background: #fff;
      border: 1px solid #e0e4ea;
      border-radius: 8px;
      padding: 18px;
      margin-bottom: 14px;
    }}
    h2 {{ color: #1976d2; font-size: 1.08rem; margin-top: 0; }}
    ul {{ padding-left: 20px; margin: 8px 0 0; }}
    .muted {{ font-size: 0.86rem; opacity: 0.8; }}
  </style>
</head>
<body>
  <div class="topbar">
    <h1>Find My Train</h1>
    <p>Independent Indian Railways, Local &amp; Metro Transit Utility</p>
  </div>
  <nav class="navbar">{nav_links}</nav>
  {body_html}
  <p class="muted">
    Disclaimer: Find My Train is an independent utility app and is NOT affiliated with
    Indian Railways, IRCTC, CRIS, or any government entity.
  </p>
</body>
</html>"""
    return HTMLResponse(content=doc, status_code=200)


@router.get("/site", response_class=HTMLResponse)
async def site_home() -> HTMLResponse:
    """Serve the Play Store app landing page."""
    return _render_page(
        "Home",
        "site",
        """
  <div class="card">
    <h2>About Find My Train</h2>
    <p>Find My Train helps commuters track Indian Railways Express trains, check offline Mumbai Local timetables, plan Metro routes across major Indian cities, and check PNR status via the official Indian Railways portal.</p>
    <ul>
      <li><strong>Express Live Status:</strong> Real-time station timeline, delays, and platform consensus.</li>
      <li><strong>Offline Local &amp; Metro:</strong> Fast offline timetables and shortest-path Metro routing.</li>
      <li><strong>Inside This Train:</strong> Optional GPS and anonymous cell-tower proximity tracking.</li>
    </ul>
  </div>
  <div class="card">
    <h2>Important Links</h2>
    <ul>
      <li><a href="/privacy">Privacy Policy &amp; Data Attributions</a></li>
      <li><a href="/terms">Terms &amp; Conditions</a></li>
      <li><a href="/data-deletion">Data Deletion &amp; Opt-Out</a></li>
      <li><a href="/contact">Developer Contact &amp; Support</a></li>
    </ul>
  </div>""",
    )


@router.get("/terms", response_class=HTMLResponse)
async def terms_of_service() -> HTMLResponse:
    """Serve the Terms & Conditions page."""
    return _render_page(
        "Terms & Conditions",
        "terms",
        """
  <div class="card">
    <h2>1. Independent Utility</h2>
    <p>Find My Train is an independent, unofficial transit utility. It is not affiliated with, endorsed by, or connected to Indian Railways, IRCTC, CRIS, or any metro rail corporation.</p>
  </div>
  <div class="card">
    <h2>2. Schedule &amp; Live Data Disclaimer</h2>
    <p>Train running status, schedules, platform numbers, and metro estimates are provided for informational purposes only. Always verify critical travel timings and boarding platforms with official railway announcements.</p>
  </div>
  <div class="card">
    <h2>3. Ticket Booking &amp; External Links</h2>
    <p>Find My Train does not issue tickets or process payments. Booking and PNR links redirect you to official portals (IRCTC / Indian Railways / UTS) or authorized partners governed by their own terms.</p>
  </div>""",
    )


@router.get("/data-deletion", response_class=HTMLResponse)
async def data_deletion() -> HTMLResponse:
    """Serve the Google Play Data Safety Data Deletion & Opt-Out page."""
    email = html.escape(_support_email())
    return _render_page(
        "Data Deletion & Opt-Out",
        "deletion",
        f"""
  <div class="card">
    <h2>No User Account Required</h2>
    <p>Find My Train does not require sign-up, login, email, or phone number. Your recent searches, PNR history, and favorites are stored only locally on your device.</p>
  </div>
  <div class="card">
    <h2>How to Delete Your Data</h2>
    <ul>
      <li><strong>Local App Data:</strong> Clear recent searches/PNR history inside the app, or uninstall the app / clear app storage in Android Settings.</li>
      <li><strong>Cell-Tower Crowdsourcing Opt-Out:</strong> Go to <em>Settings &rarr; Offline Cell-Tower Tracking</em> and turn it off anytime. Uploaded pings are anonymous and not linked to any personal identity.</li>
      <li><strong>Support Request:</strong> For any data removal inquiry, email <a href="mailto:{email}">{email}</a>.</li>
    </ul>
  </div>""",
    )


@router.get("/contact", response_class=HTMLResponse)
async def contact_page() -> HTMLResponse:
    """Serve the Developer Contact & Support page."""
    email = html.escape(_support_email())
    return _render_page(
        "Contact & Support",
        "contact",
        f"""
  <div class="card">
    <h2>Developer &amp; Support</h2>
    <ul>
      <li><strong>App Name:</strong> Find My Train</li>
      <li><strong>Developer:</strong> Bhavin Modh</li>
      <li><strong>Support Email:</strong> <a href="mailto:{email}">{email}</a></li>
      <li><strong>Response Time:</strong> Usually within 24&ndash;48 hours</li>
    </ul>
  </div>""",
    )
