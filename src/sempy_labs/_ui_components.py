"""
Shared UI building blocks used by interactive widgets in Semantic Link Labs
(e.g. ``perspective_editor`` and ``vertipaq_analyzer``).

This module centralizes:

- A library of monochrome SVG ``ICONS`` (use ``currentColor`` so they adapt to
  light/dark themes).
- Light/dark theme CSS variable blocks.
- Helpers to render a reusable widget header (title, dataset/workspace
  subtitle, and a light/dark theme toggle button) and the small bit of
  JavaScript that powers the theme toggle for static-HTML widgets.
- Immediate, consistent press feedback for buttons in every interactive tool.
- The tool info button and popup (purpose, features and use cases) which every
  interactive tool and subtool shows: :data:`TOOL_INFO_JS`, :func:`tool_info`
  and :func:`tool_info_script`. Its content lives in ``_app._TOOLS`` (launcher
  tools) or ``sempy_labs._tool_info.TOOL_INFO`` (everything else) and must be
  updated whenever a tool's features are added or changed.

The components here are intentionally framework-agnostic: they return plain
strings (HTML / CSS / JS) so they can be embedded in ``IPython.display.HTML``
output, an ``anywidget`` widget, or any other surface that renders raw HTML.
"""

from typing import Dict, List, Optional, Sequence, Tuple
import contextlib
import functools
import io
import logging
import os
import re
import sys
import uuid
import warnings

# ---------------------------------------------------------------------------
# Icons (monochrome SVGs that use currentColor)
# ---------------------------------------------------------------------------
ICONS: dict[str, str] = {
    # Tabular object icons --------------------------------------------------
    "table": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="2.5" y="3" width="11" height="10" rx="1.8"/>'
        '<path d="M2.5 6.75h11M8 6.75v6.25"/></svg>'
    ),
    "calculation_group": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="2.5" y="3" width="11" height="10" rx="1.8"/>'
        '<path d="M2.5 6.75h11M5.25 9.5h5.5M5.25 11.4h3.5"/></svg>'
    ),
    "column": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="6" y="2.5" width="4" height="11" rx="1.6"/></svg>'
    ),
    "column_chunk": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="6" y="2.5" width="4" height="11" rx="1.6"/>'
        '<path d="M6 6.25h4M6 9.75h4"/></svg>'
    ),
    "measure": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M12 3H4l4.5 5L4 13h8"/></svg>'
    ),
    "hierarchy": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="8" cy="3.25" r="1.4"/>'
        '<circle cx="3.75" cy="12.75" r="1.4"/>'
        '<circle cx="12.25" cy="12.75" r="1.4"/>'
        '<path d="M8 4.65V8M8 8H3.75v3.35M8 8h4.25v3.35"/></svg>'
    ),
    "calculation_item": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="2.5" y="2.5" width="11" height="11" rx="2.4"/>'
        '<path d="M9.75 5.75H7.4q-.9 0-.9.95V11M5.6 8.2h2.6"/></svg>'
    ),
    "partition": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.4" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="3" y="1.5" width="10" height="4" rx="1"/>'
        '<rect x="3" y="6.5" width="10" height="4" rx="1"/>'
        '<rect x="3" y="11.5" width="10" height="3" rx="1"/></svg>'
    ),
    "relationship": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.4" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="4" cy="8" r="2.5"/><circle cx="12" cy="8" r="2.5"/>'
        '<line x1="6.5" y1="8" x2="9.5" y2="8"/></svg>'
    ),
    "calculated_table": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="2.5" y="3" width="11" height="10" rx="1.8"/>'
        '<path d="M2.5 6.75h11"/>'
        '<path d="M9.7 8.1c-1.1-.4-1.9.1-2.1 1.1l-.7 3.6M6.3 9.9h3"/></svg>'
    ),
    "calculation_group": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="3" y="1.5" width="10" height="13" rx="2"/>'
        '<rect x="5" y="3.4" width="6" height="2.3" rx="0.6"/>'
        '<path d="M5.5 8.5h.01M8 8.5h.01M10.5 8.5h.01M5.5 10.7h.01M8 10.7h.01'
        'M10.5 10.7h.01M5.5 12.9h.01M8 12.9h.01M10.5 12.9h.01"/></svg>'
    ),
    "date_table": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="2.5" y="3.5" width="11" height="10" rx="1.8"/>'
        '<path d="M2.5 6.75h11"/>'
        '<path d="M5.5 2v2.6M10.5 2v2.6"/>'
        '<path d="M5.2 9.2h.01M8 9.2h.01M10.8 9.2h.01M5.2 11.4h.01'
        'M8 11.4h.01"/></svg>'
    ),
    "field_parameter": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.35" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="1.6" y="2" width="8.6" height="8.6" rx="1.2"/>'
        '<path d="M1.6 4.85h8.6M1.6 7.75h8.6"/>'
        '<path d="M4.5 2v8.6M7.4 2v8.6"/>'
        '<path d="M10.8 11.45c.1-1 .9-1.55 1.65-1.4.8.16 1.15.98.72 '
        '1.7-.27.45-.72.55-.72 1.25"/>'
        '<path d="M12.45 14.5h.01"/></svg>'
    ),
    "calculated_column": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="5" y="2.5" width="6" height="11" rx="1.8"/>'
        '<path stroke-width="1.3" d="M9.6 5.4c-.4-1.3-1.8-1.3-2.2.2l-1.2 5.8'
        'M6.3 8h2.8"/></svg>'
    ),
    # UI icons --------------------------------------------------------------
    "sun": (
        '<svg width="16" height="16" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="8" cy="8" r="3"/>'
        '<path d="M8 1.5v1.5M8 13v1.5M1.5 8h1.5M13 8h1.5'
        "M3.3 3.3l1.05 1.05M11.65 11.65l1.05 1.05"
        'M3.3 12.7l1.05-1.05M11.65 4.35l1.05-1.05"/></svg>'
    ),
    "moon": (
        '<svg width="16" height="16" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M13.5 9.5A5.5 5.5 0 0 1 6.5 2.5a5.5 5.5 0 1 0 7 7z"/></svg>'
    ),
    "info": (
        '<svg width="16" height="16" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="8" cy="8" r="6"/><path d="M8 7.25v4"/>'
        '<path d="M8 4.5h.01"/></svg>'
    ),
    "search": (
        '<svg viewBox="0 0 20 20" fill="currentColor" aria-hidden="true">'
        '<path fill-rule="evenodd" d="M8 4a4 4 0 100 8 4 4 0 000-8zM2 8a6 6 '
        "0 1110.89 3.476l4.817 4.817a1 1 0 01-1.414 1.414l-4.816-4.816A6 6 "
        '0 012 8z" clip-rule="evenodd"/></svg>'
    ),
    "dax_performance": (
        '<svg width="24" height="24" viewBox="0 0 24 24" fill="none" '
        'stroke="currentColor" stroke-width="1.9" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M4.1 17.5a8.5 8.5 0 1 1 15.8 0"/>'
        '<path d="m12 14.5 4.1-4.8"/>'
        '<circle cx="12" cy="14.5" r="1" fill="currentColor" stroke="none"/>'
        "</svg>"
    ),
    "activity": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M3 12h4l3-9 4 18 3-9h4"/></svg>'
    ),
    "cpu": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<rect width="16" height="16" x="4" y="4" rx="2"/>'
        '<rect width="6" height="6" x="9" y="9" rx="1"/>'
        '<path d="M15 2v2M15 20v2M2 15h2M2 9h2M20 15h2M20 9h2M9 2v2M9 20v2"/>'
        "</svg>"
    ),
    "database": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<ellipse cx="12" cy="5" rx="9" ry="3"/>'
        '<path d="M3 5v14c0 1.7 4 3 9 3s9-1.3 9-3V5"/>'
        '<path d="M3 12c0 1.7 4 3 9 3s9-1.3 9-3"/>'
        "</svg>"
    ),
    "vertipaq": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.3" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<ellipse cx="8" cy="3.3" rx="5.3" ry="1.7"/>'
        '<path d="M2.7 3.3v9.4c0 .94 2.37 1.7 5.3 1.7s5.3-.76 5.3-1.7V3.3"/>'
        '<circle cx="7" cy="7.4" r="3.1"/>'
        '<path d="M5.4 6.5a2.1 2.1 0 0 0-.2 2.3"/>'
        '<path d="M9.3 9.7 12.6 13"/></svg>'
    ),
    "zap": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M4 14a1 1 0 0 1-.78-1.63l9-11a.5.5 0 0 1 .87.43L11.92 8h7.18a1 1 0 0 1 .78 1.63l-9 11a.5.5 0 0 1-.87-.43l1.17-6.2z"/>'
        "</svg>"
    ),
    "list_tree": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M21 12h-8"/><path d="M21 6H8"/><path d="M21 18h-8"/>'
        '<path d="M3 6v4c0 1.1.9 2 2 2h3"/>'
        '<path d="M3 10v6c0 1.1.9 2 2 2h3"/></svg>'
    ),
    "git_branch": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<line x1="6" x2="6" y1="3" y2="15"/>'
        '<circle cx="18" cy="6" r="3"/><circle cx="6" cy="18" r="3"/>'
        '<path d="M18 9a9 9 0 0 1-9 9"/></svg>'
    ),
    "workflow": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<rect width="8" height="8" x="3" y="3" rx="2"/>'
        '<path d="M7 11v4a2 2 0 0 0 2 2h4"/>'
        '<rect width="8" height="8" x="13" y="13" rx="2"/></svg>'
    ),
    "plus": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.8" stroke-linecap="round" '
        'aria-hidden="true"><path d="M8 3.25v9.5M3.25 8h9.5"/></svg>'
    ),
    "caret_right": (
        "<svg width='8' height='10' viewBox='0 0 8 10' fill='currentColor'>"
        "<path d='M1 0l6 5-6 5V0z'/></svg>"
    ),
    "folder": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M2 4.25c0-.7.55-1.25 1.25-1.25h3l1.5 1.75h4.75c.7 0 '
        "1.25.55 1.25 1.25v6c0 .7-.55 1.25-1.25 1.25H3.25C2.55 13.25 2 "
        '12.7 2 12V4.25z"/></svg>'
    ),
    # A folder with an arrow going into it: move to a folder.
    "folder_move": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M2 4.25c0-.7.55-1.25 1.25-1.25h3l1.5 1.75h4.75c.7 0 '
        "1.25.55 1.25 1.25v6c0 .7-.55 1.25-1.25 1.25H3.25C2.55 13.25 2 "
        '12.7 2 12V4.25z"/>'
        '<path d="M5.5 9h5M8.75 7.25 10.5 9l-1.75 1.75"/></svg>'
    ),
    "level": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.8" stroke-linecap="round" '
        'aria-hidden="true">'
        '<path d="M2.5 4h11M5.5 8h8M8.5 12h5"/></svg>'
    ),
    "play": (
        '<svg viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">'
        '<path d="M4 2.5v11l9-5.5z"/></svg>'
    ),
    "stop": (
        '<svg viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">'
        '<rect x="4" y="4" width="8" height="8" rx="1.2"/></svg>'
    ),
    "eraser": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="m7 21-4.3-4.3c-1-1-1-2.5 0-3.4l9.6-9.6c1-1 2.5-1 3.4 0l4.6 4.6c1 1 1 2.5 0 3.4L11 21"/>'
        '<path d="M22 21H7"/><path d="m5 11 9 9"/></svg>'
    ),
    "trash": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M3 6h18"/><path d="M8 6V4h8v2"/>'
        '<path d="M19 6l-1 14H6L5 6"/>'
        '<path d="M10 11v5M14 11v5"/></svg>'
    ),
    "camera": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M14.5 4 16 7h3a2 2 0 0 1 2 2v9a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V9a2 2 0 0 1 2-2h3l1.5-3z"/>'
        '<circle cx="12" cy="13" r="3"/></svg>'
    ),
    "report_file": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/>'
        '<path d="M14 2v6h6M8 17v-3M12 17v-6M16 17v-2"/></svg>'
    ),
    # Spreadsheet document marked with an X; stands in for an Excel workbook
    # without reproducing the Microsoft Excel brand asset.
    "excel": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.4" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M9.4 1.6H4.3c-.7 0-1.3.6-1.3 1.3v10.2c0 .7.6 1.3 1.3 '
        '1.3h7.4c.7 0 1.3-.6 1.3-1.3V5.2z"/>'
        '<path d="M9.4 1.6v3.6H13"/>'
        '<path d="m6.1 8.2 3.8 3.8M9.9 8.2l-3.8 3.8"/></svg>'
    ),
    "chevron_down": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true"><path d="m6 9 6 6 6-6"/></svg>'
    ),
    "check": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true"><path d="m5 12 4 4L19 6"/></svg>'
    ),
    "refresh": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M13.5 8a5.5 5.5 0 1 1-1.61-3.89"/>'
        '<path d="M13.5 2.5v3h-3"/></svg>'
    ),
    "swap": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M2.5 5.5h9"/><path d="M9 3l2.5 2.5L9 8"/>'
        '<path d="M13.5 10.5h-9"/><path d="M7 8l-2.5 2.5L7 13"/></svg>'
    ),
    "sort_asc": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M5 12.5V3.5"/><path d="M2.5 6L5 3.5L7.5 6"/></svg>'
    ),
    "sort_desc": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M5 3.5v9"/><path d="M2.5 10L5 12.5L7.5 10"/></svg>'
    ),
    "panel_collapse": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<rect x="2" y="3" width="12" height="10" rx="1.5"/>'
        '<path d="M6.5 3v10"/><path d="M10.5 6.5L8.5 8l2 1.5"/></svg>'
    ),
    "panel_expand": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<rect x="2" y="3" width="12" height="10" rx="1.5"/>'
        '<path d="M6.5 3v10"/><path d="M8.5 6.5L10.5 8l-2 1.5"/></svg>'
    ),
    "hammer": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="m15 12-9.373 9.373a1 1 0 0 1-3.001-3L12 9"/>'
        '<path d="m18 15 4-4"/>'
        '<path d="m21.5 11.5-1.914-1.914A2 2 0 0 1 19 8.172v-.344a2 2 0 0 0-.586-1.414l-1.657-1.657A6 6 0 0 0 12.516 3H9l1.243 1.243A6 6 0 0 1 12 8.485V10l2 2h1.172a2 2 0 0 1 1.414.586L18.5 14.5"/></svg>'
    ),
    "shield_check": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true"><path d="M20 13c0 5-3.5 7.5-8 9-4.5-1.5-8-4-8-9V5l8-3 8 3v8z"/>'
        '<path d="m9 12 2 2 4-4"/></svg>'
    ),
    "users": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true"><path d="M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2"/>'
        '<circle cx="9" cy="7" r="4"/><path d="M22 21v-2a4 4 0 0 0-3-3.9M16 3.1a4 4 0 0 1 0 7.8"/></svg>'
    ),
    "user": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="2" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true"><path d="M20 21a8 8 0 0 0-16 0"/>'
        '<circle cx="12" cy="7" r="4"/></svg>'
    ),
    "close": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M4 4l8 8M12 4l-8 8"/></svg>'
    ),
    # A "maximize / full-screen" mark (four outward corner arrows) used by the
    # header button that expands the whole tool to fill the screen.
    "fullscreen": (
        '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" '
        'stroke="currentColor" stroke-width="2" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M3 9 V5 a2 2 0 0 1 2 -2 h4"/>'
        '<path d="M21 9 V5 a2 2 0 0 0 -2 -2 h-4"/>'
        '<path d="M3 15 v4 a2 2 0 0 0 2 2 h4"/>'
        '<path d="M21 15 v4 a2 2 0 0 1 -2 2 h-4"/></svg>'
    ),
    # An "exit full-screen" mark (four inward corner arrows).
    "fullscreen_exit": (
        '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" '
        'stroke="currentColor" stroke-width="2" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M9 3 v4 a2 2 0 0 1 -2 2 H3"/>'
        '<path d="M15 3 v4 a2 2 0 0 0 2 2 h4"/>'
        '<path d="M9 21 v-4 a2 2 0 0 0 -2 -2 H3"/>'
        '<path d="M15 21 v-4 a2 2 0 0 1 2 -2 h4"/></svg>'
    ),
    "back": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.8" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M10 3L5 8l5 5"/></svg>'
    ),
    "refresh": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="currentColor" '
        'aria-hidden="true">'
        '<path d="M8 2a6 6 0 0 1 5.196 3H11.5a.5.5 0 0 0 0 1h2.9A.6.6 0 0 0 '
        "15 5.4V2.5a.5.5 0 0 0-1 0v1.55A7 7 0 1 0 15 8a.5.5 0 0 0-1 0A6 6 0 "
        '1 1 8 2z"/></svg>'
    ),
    "history": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M2.5 3v3.5H6"/>'
        '<path d="M3 6.2A5.5 5.5 0 1 1 2.8 10"/>'
        '<path d="M8 4.5V8l2.5 1.5"/></svg>'
    ),
    "source": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<ellipse cx="8" cy="3.75" rx="5" ry="1.5"/>'
        '<path d="M3 3.75v8.5c0 .83 2.24 1.5 5 1.5s5-.67 5-1.5v-8.5"/>'
        '<path d="M3 8c0 .83 2.24 1.5 5 1.5s5-.67 5-1.5"/></svg>'
    ),
    "more": (
        '<svg width="16" height="16" viewBox="0 0 16 16" fill="currentColor" '
        'aria-hidden="true">'
        '<circle cx="3" cy="8" r="1.5"/>'
        '<circle cx="8" cy="8" r="1.5"/>'
        '<circle cx="13" cy="8" r="1.5"/></svg>'
    ),
    # Delta Analyzer badge: a delta (triangle) with mini bars — marks stats
    # sourced from the Delta Analyzer, distinct from the plain data-bars icon.
    "delta_stats": (
        '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" '
        'stroke="currentColor" stroke-width="2" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M12 4 20.5 20 3.5 20 Z"/>'
        '<line x1="9" y1="17.5" x2="9" y2="15"/>'
        '<line x1="12" y1="17.5" x2="12" y2="12.5"/>'
        '<line x1="15" y1="17.5" x2="15" y2="14.5"/></svg>'
    ),
    "sync": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M3 8a5 5 0 0 1 8.6-3.5"/>'
        '<path d="M11.6 2.5v2.5h-2.5"/>'
        '<path d="M13 8a5 5 0 0 1-8.6 3.5"/>'
        '<path d="M4.4 13.5V11h2.5"/></svg>'
    ),
    "pencil": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M11.5 2.5l2 2L5 13H3v-2z"/>'
        '<path d="M10 4l2 2"/></svg>'
    ),
    # Vertipaq Analyzer: a database cylinder examined by a magnifying glass,
    # mirroring the VertiPaq Analyzer mark (same drawing as the Tools app's
    # semantic model explorer sub-tool icon).
    "vertipaq": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.3" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<ellipse cx="8" cy="3.3" rx="5.3" ry="1.7"/>'
        '<path d="M2.7 3.3v9.4c0 .94 2.37 1.7 5.3 1.7s5.3-.76 5.3-1.7V3.3"/>'
        '<circle cx="7" cy="7.4" r="3.1"/>'
        '<path d="M5.4 6.5a2.1 2.1 0 0 0-.2 2.3"/>'
        '<path d="M9.3 9.7 12.6 13"/></svg>'
    ),
    "swap": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M3 5.5h9"/>'
        '<path d="M9.5 3l2.5 2.5L9.5 8"/>'
        '<path d="M13 10.5H4"/>'
        '<path d="M6.5 8L4 10.5 6.5 13"/></svg>'
    ),
    "link": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M6.5 9.5L9.5 6.5"/>'
        '<path d="M7 4.5l1-1a2.5 2.5 0 1 1 3.5 3.5l-1 1"/>'
        '<path d="M9 11.5l-1 1a2.5 2.5 0 1 1-3.5-3.5l1-1"/></svg>'
    ),
    "database": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<ellipse cx="8" cy="3.5" rx="5" ry="1.8"/>'
        '<path d="M3 3.5v9c0 1 2.24 1.8 5 1.8s5-.8 5-1.8v-9"/>'
        '<path d="M3 8c0 1 2.24 1.8 5 1.8s5-.8 5-1.8"/></svg>'
    ),
    # Lucide icons used by the backup / copy / restore tool (as in the Tools app).
    "database_backup": (
        '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" '
        'stroke="currentColor" stroke-width="2" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<ellipse cx="12" cy="5" rx="9" ry="3"/>'
        '<path d="M3 12a9 3 0 0 0 5 2.69"/>'
        '<path d="M21 9.3V5"/>'
        '<path d="M3 5v14a9 3 0 0 0 6.47 2.88"/>'
        '<path d="M12 12v4h4"/>'
        '<path d="M13 20a5 5 0 0 0 9-3 4.5 4.5 0 0 0-4.5-4.5c-1.33 0-2.54.54-3.41 1.41L12 16"/></svg>'
    ),
    "hard_drive_upload": (
        '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" '
        'stroke="currentColor" stroke-width="2" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="m16 6-4-4-4 4"/>'
        '<path d="M12 2v8"/>'
        '<rect width="20" height="8" x="2" y="14" rx="2"/>'
        '<path d="M6 18h.01"/>'
        '<path d="M10 18h.01"/></svg>'
    ),
    "hard_drive_download": (
        '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" '
        'stroke="currentColor" stroke-width="2" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M12 2v8"/>'
        '<path d="m16 6-4 4-4-4"/>'
        '<rect width="20" height="8" x="2" y="14" rx="2"/>'
        '<path d="M6 18h.01"/>'
        '<path d="M10 18h.01"/></svg>'
    ),
    "folder_sync": (
        '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" '
        'stroke="currentColor" stroke-width="2" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M9 20H4a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h3.9a2 2 0 0 1 1.69.9l.81 1.2a2 2 0 0 0 1.67.9H20a2 2 0 0 1 2 2v.5"/>'
        '<path d="M12 10v4h4"/>'
        '<path d="m12 14 1.535-1.605a5 5 0 0 1 8 1.5"/>'
        '<path d="M22 22v-4h-4"/>'
        '<path d="m22 18-1.535 1.605a5 5 0 0 1-8-1.5"/></svg>'
    ),
    "archive_restore": (
        '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" '
        'stroke="currentColor" stroke-width="2" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect width="20" height="5" x="2" y="3" rx="1"/>'
        '<path d="M4 8v11a2 2 0 0 0 2 2h2"/>'
        '<path d="M20 8v11a2 2 0 0 1-2 2h-2"/>'
        '<path d="m9 15 3-3 3 3"/>'
        '<path d="M12 12v9"/></svg>'
    ),
    "database_zap": (
        '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" '
        'stroke="currentColor" stroke-width="2" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<ellipse cx="12" cy="5" rx="9" ry="3"/>'
        '<path d="M3 5V19A9 3 0 0 0 15 21.84"/>'
        '<path d="M21 5V8"/>'
        '<path d="M21 12L18 17H22L19 22"/>'
        '<path d="M3 12A9 3 0 0 0 14.59 14.87"/></svg>'
    ),
    "report": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="3.5" y="2" width="9" height="12" rx="1.6"/>'
        '<path d="M6 11v-2M8 11V6.5M10 11V8.5"/></svg>'
    ),
    "check_circle": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="8" cy="8" r="6"/>'
        '<path d="M5.5 8.2l1.8 1.8 3.2-3.6"/></svg>'
    ),
    "alert": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M8 2.5l5.5 9.5H2.5z"/>'
        '<path d="M8 6.5v2.5M8 11h.01"/></svg>'
    ),
    "external_link": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M9 3.5h3.5V7"/>'
        '<path d="M12.5 3.5L7.5 8.5"/>'
        '<path d="M11 9v3a1 1 0 0 1-1 1H4a1 1 0 0 1-1-1V6a1 1 0 0 1 1-1h3"/></svg>'
    ),
    "zoom_in": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="7" cy="7" r="4.2"/>'
        '<path d="M10.2 10.2L13.5 13.5"/>'
        '<path d="M7 5.4v3.2M5.4 7h3.2"/></svg>'
    ),
    "zoom_out": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="7" cy="7" r="4.2"/>'
        '<path d="M10.2 10.2L13.5 13.5"/>'
        '<path d="M5.4 7h3.2"/></svg>'
    ),
    "text_size": (
        '<svg width="16" height="16" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M1.5 13L5.5 3l4 10M2.9 9.5h5.2"/>'
        '<path d="M10.5 13l2.25-5.5L15 13M11.3 11h2.9"/></svg>'
    ),
    "close": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.8" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M4 4l8 8M12 4l-8 8"/></svg>'
    ),
    "chevron_left": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.7" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M10 3.5L5.5 8l4.5 4.5"/></svg>'
    ),
    "chevron_right": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.7" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M6 3.5L10.5 8L6 12.5"/></svg>'
    ),
    "workflow": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<rect x="2" y="2.5" width="4.5" height="4.5" rx="1"/>'
        '<rect x="9.5" y="9" width="4.5" height="4.5" rx="1"/>'
        '<path d="M4.25 7v2.25a1.5 1.5 0 0 0 1.5 1.5h3.75"/></svg>'
    ),
    # A model grid seen through an eye: a perspective is a curated view of the
    # semantic model's objects.
    "perspective": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M20.5 11V6a2 2 0 0 0-2-2H5.5a2 2 0 0 0-2 2v12a2 2 0 0 0 2 2H10"/>'
        '<path d="M3.5 9h17"/>'
        '<path d="M8.5 9v11"/>'
        '<path d="M22 17.2s-1.9 3-4.6 3-4.6-3-4.6-3 1.9-3 4.6-3 4.6 3 4.6 3z"/>'
        '<circle cx="17.4" cy="17.2" r="1.2"/></svg>'
    ),
    "mini_model_manager": (
        '<svg width="40" height="40" viewBox="0 0 72 72" fill="none" '
        'xmlns="http://www.w3.org/2000/svg" aria-hidden="true">'
        '<rect width="72" height="72" rx="17" fill="var(--slls-accent-soft)"/>'
        '<path d="M43 22H23a4 4 0 0 0-4 4v20" stroke="currentColor" '
        'stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/>'
        '<rect x="31" y="31" width="25" height="25" rx="4" '
        'stroke="currentColor" stroke-width="3"/></svg>'
    ),
    "expand_rows": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M5 6.5l3-3 3 3"/><path d="M5 9.5l3 3 3-3"/></svg>'
    ),
    "collapse_rows": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M5 3.5l3 2.75 3-2.75"/>'
        '<path d="M5 12.5l3-2.75 3 2.75"/></svg>'
    ),
    "scan": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M2.5 5V3.5A1 1 0 0 1 3.5 2.5H5"/>'
        '<path d="M11 2.5h1.5a1 1 0 0 1 1 1V5"/>'
        '<path d="M13.5 11v1.5a1 1 0 0 1-1 1H11"/>'
        '<path d="M5 13.5H3.5a1 1 0 0 1-1-1V11"/>'
        '<circle cx="8" cy="8" r="2"/></svg>'
    ),
    "history": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M2.6 8a5.4 5.4 0 1 0 1.7-3.9"/>'
        '<path d="M2.5 2.8v2.6h2.6"/>'
        '<path d="M8 5.2V8l2 1.4"/></svg>'
    ),
    "scan_search": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M2.5 5V3.5A1 1 0 0 1 3.5 2.5H5"/>'
        '<path d="M11 2.5h1.5a1 1 0 0 1 1 1V5"/>'
        '<path d="M13.5 11v1.5a1 1 0 0 1-1 1H11"/>'
        '<path d="M5 13.5H3.5a1 1 0 0 1-1-1V11"/>'
        '<circle cx="7.2" cy="7.2" r="2.2"/>'
        '<path d="M8.9 8.9L11 11"/></svg>'
    ),
    "fullscreen": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M2.5 6V3.5a1 1 0 0 1 1-1H6"/>'
        '<path d="M10 2.5h2.5a1 1 0 0 1 1 1V6"/>'
        '<path d="M13.5 10v2.5a1 1 0 0 1-1 1H10"/>'
        '<path d="M6 13.5H3.5a1 1 0 0 1-1-1V10"/></svg>'
    ),
    "fullscreen_exit": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M6 2.5V5a1 1 0 0 1-1 1H2.5"/>'
        '<path d="M13.5 6H11a1 1 0 0 1-1-1V2.5"/>'
        '<path d="M10 13.5V11a1 1 0 0 1 1-1h2.5"/>'
        '<path d="M2.5 10H5a1 1 0 0 1 1 1v2.5"/></svg>'
    ),
    "expand_diagonal": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.8" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M9.5 2.5h4v4M13.5 2.5 9 7"/>'
        '<path d="M6.5 13.5h-4v-4M2.5 13.5 7 9"/></svg>'
    ),
    "collapse_diagonal": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.8" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M13.5 2.5 9 7M9 3v4h4"/>'
        '<path d="M2.5 13.5 7 9M7 13V9H3"/></svg>'
    ),
    "save": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.4" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M3.25 2.5h7.1l3.15 3.15V12.5a1 1 0 0 1-1 1H3.5'
        'a1 1 0 0 1-1-1v-9a1 1 0 0 1 .75-.97z"/>'
        '<path d="M5 2.5h5v3H5z"/>'
        '<rect x="5" y="8.25" width="6" height="5.25" rx="0.5"/></svg>'
    ),
    "wrench": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M11.6 2.6a3 3 0 0 0-3.85 3.85l-4.9 4.9a1.25 1.25 0 0 0 '
        '1.77 1.77l4.9-4.9a3 3 0 0 0 3.85-3.85l-1.9 1.9-1.47-.3-.3-1.47z"/></svg>'
    ),
    "eye": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M1.5 8s2.4-4 6.5-4 6.5 4 6.5 4-2.4 4-6.5 4-6.5-4-6.5-4z"/>'
        '<circle cx="8" cy="8" r="1.9"/></svg>'
    ),
    "eye_off": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M6.3 3.7A6.9 6.9 0 0 1 8 3.5c4.1 0 6.5 4 6.5 4a12 12 0 0 1-2 2.5"/>'
        '<path d="M11.2 11.2A6.6 6.6 0 0 1 8 12c-4.1 0-6.5-4-6.5-4a12 12 0 0 1 '
        '3.2-3.4"/>'
        '<path d="M6.7 6.7a1.9 1.9 0 0 0 2.6 2.6"/>'
        '<path d="M2 2l12 12"/></svg>'
    ),
    "wand": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M9.6 4.3l2.1 2.1-7 7-2.1-2.1z"/>'
        '<path d="M11 2.9l.5 1.1 1.1.5-1.1.5-.5 1.1-.5-1.1L9.4 4.5l1.1-.5z"/>'
        '<path d="M13.4 8.1l.35.8.8.35-.8.35-.35.8-.35-.8-.8-.35.8-.35z"/>'
        '<path d="M4.3 2.2l.35.8.8.35-.8.35-.35.8-.35-.8-.8-.35.8-.35z"/></svg>'
    ),
    "undo": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M6 4L3 7l3 3"/>'
        '<path d="M3 7h6a3.5 3.5 0 0 1 0 7H5.5"/></svg>'
    ),
    "redo": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M10 4l3 3-3 3"/>'
        '<path d="M13 7H7a3.5 3.5 0 0 0 0 7h3.5"/></svg>'
    ),
    "error_circle": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="8" cy="8" r="6"/>'
        '<path d="M6 6l4 4M10 6l-4 4"/></svg>'
    ),
    "check": (
        '<svg width="12" height="12" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="2.2" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M3.2 8.4l3.2 3.2 6.4-7"/></svg>'
    ),
    "reset": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M13.4 8a5.4 5.4 0 1 1-1.7-3.9"/>'
        '<path d="M13.5 2.7v3.1h-3.1"/>'
        '<circle cx="8" cy="8" r="1.15" fill="currentColor" stroke="none"/></svg>'
    ),
    "sliders": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="4.5" cy="5" r="1.9"/><path d="M6.8 5h6.7"/>'
        '<circle cx="11.5" cy="11" r="1.9"/><path d="M9.2 11H2.5"/></svg>'
    ),
    "info": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="8" cy="8" r="6"/>'
        '<path d="M8 7.4v3.2M8 5.2h.01"/></svg>'
    ),
    "shield_check": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M8 1.8l5 1.9v4.1c0 3-2.1 5.2-5 6.4-2.9-1.2-5-3.4-5-6.4V3.7z"/>'
        '<path d="M5.9 7.9l1.5 1.5 2.7-3"/></svg>'
    ),
    "activity": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M1.5 8h3l1.8-4.8 3 9.6L11.1 8h3.4"/></svg>'
    ),
    # Statistics: a bar chart on an axis.
    "bar_chart": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M2 2v10.5A1.5 1.5 0 0 0 3.5 14H14"/>'
        '<path d="M5.5 11V8.5"/><path d="M8.5 11V4.5"/><path d="M11.5 11V6.5"/></svg>'
    ),
    "code": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M5.4 4.5L2 8l3.4 3.5"/><path d="M10.6 4.5L14 8l-3.4 3.5"/>'
        '<path d="M9.2 3l-2.4 10"/></svg>'
    ),
    "settings": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.4" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="8" cy="8" r="2.1"/>'
        '<path d="M12.9 9.8a1.1 1.1 0 0 0 .22 1.21l.04.04a1.33 1.33 0 1 1-1.88 1.88'
        "l-.04-.04a1.1 1.1 0 0 0-1.21-.22 1.1 1.1 0 0 0-.67 1v.11a1.33 1.33 0 1 1-2.66 0"
        "v-.06a1.1 1.1 0 0 0-.72-1 1.1 1.1 0 0 0-1.21.22l-.04.04a1.33 1.33 0 1 1-1.88-1.88"
        "l.04-.04a1.1 1.1 0 0 0 .22-1.21 1.1 1.1 0 0 0-1-.67h-.11a1.33 1.33 0 1 1 0-2.66"
        "h.06a1.1 1.1 0 0 0 1-.72 1.1 1.1 0 0 0-.22-1.21l-.04-.04a1.33 1.33 0 1 1 1.88-1.88"
        "l.04.04a1.1 1.1 0 0 0 1.21.22h.05a1.1 1.1 0 0 0 .67-1v-.11a1.33 1.33 0 1 1 2.66 0"
        "v.06a1.1 1.1 0 0 0 .67 1 1.1 1.1 0 0 0 1.21-.22l.04-.04a1.33 1.33 0 1 1 1.88 1.88"
        "l-.04.04a1.1 1.1 0 0 0-.22 1.21v.05a1.1 1.1 0 0 0 1 .67h.11a1.33 1.33 0 1 1 0 2.66"
        'h-.06a1.1 1.1 0 0 0-1 .67z"/></svg>'
    ),
    "text_type": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M3 4.2V3h10v1.2"/><path d="M8 3v10"/><path d="M6 13h4"/></svg>'
    ),
    "play": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M4.5 3.2l8 4.8-8 4.8z"/></svg>'
    ),
    "upload": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M2.5 10.5v2a1 1 0 0 0 1 1h9a1 1 0 0 0 1-1v-2"/>'
        '<path d="M5.2 5.2L8 2.4l2.8 2.8"/><path d="M8 2.6v7.6"/></svg>'
    ),
    "download": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M2.5 10.5v2a1 1 0 0 0 1 1h9a1 1 0 0 0 1-1v-2"/>'
        '<path d="M5.2 7.4L8 10.2l2.8-2.8"/><path d="M8 10v-7.6"/></svg>'
    ),
    "trash": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.6" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<path d="M2.5 4.5h11M6 2.5h4M4.5 4.5l.6 9h5.8l.6-9"/>'
        '<path d="M6.5 7v4M9.5 7v4"/></svg>'
    ),
    "minus": (
        '<svg width="14" height="14" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="2" stroke-linecap="round" '
        'aria-hidden="true"><path d="M3.5 8h9"/></svg>'
    ),
    # Two branches with opposing arrows: the "compare these two things" mark.
    "globe": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="8" cy="8" r="6"/><path d="M2 8h12"/>'
        '<path d="M8 2c1.7 1.7 2.5 3.7 2.5 6S9.7 12.3 8 14'
        'C6.3 12.3 5.5 10.3 5.5 8S6.3 3.7 8 2Z"/></svg>'
    ),
    "git_compare": (
        '<svg width="15" height="15" viewBox="0 0 16 16" fill="none" '
        'stroke="currentColor" stroke-width="1.5" stroke-linecap="round" '
        'stroke-linejoin="round" aria-hidden="true">'
        '<circle cx="4" cy="12.2" r="1.7"/><circle cx="12" cy="3.8" r="1.7"/>'
        '<path d="M4 10.5V6.2a2 2 0 0 1 2-2h3.4"/>'
        '<path d="M8.1 2.6 9.9 4.2 8.1 5.8"/>'
        '<path d="M12 5.5v4.3a2 2 0 0 1-2 2H6.6"/>'
        '<path d="M7.9 10.2 6.1 11.8l1.8 1.6"/></svg>'
    ),
    "sparkles": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M11.5 3.2 13 7.5l4.3 1.5-4.3 1.5-1.5 4.3L10 10.5 5.7 9 10 7.5z"/>'
        '<path d="m18.4 14.2.85 2.25 2.25.85-2.25.85-.85 2.25-.85-2.25-2.25-.85 '
        '2.25-.85z"/>'
        '<path d="m5.6 15.3.6 1.6 1.6.6-1.6.6-.6 1.6-.6-1.6-1.6-.6 1.6-.6z"/></svg>'
    ),
    # The Semantic Link Labs mark: an infinity symbol held in a lab flask.
    "semantic_link_labs": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M9.2 2.8h5.6"/>'
        '<path d="M10.4 2.8v6.5L5.5 17.5a2.1 2.1 0 0 0 1.8 3.2h9.4a2.1 2.1 0 0 '
        '0 1.8-3.2l-4.9-8.2V2.8"/>'
        '<g transform="translate(7.44 11.74) scale(0.38)" stroke-width="3.68">'
        '<path d="M12 12c-1.9-2.6-3.8-3.9-5.8-3.9a3.9 3.9 0 1 0 0 7.8c2 0 '
        '3.9-1.3 5.8-3.9z"/>'
        '<path d="M12 12c1.9 2.6 3.8 3.9 5.8 3.9a3.9 3.9 0 0 0 0-7.8c-2 0-3.9 '
        '1.3-5.8 3.9z"/>'
        "</g></svg>"
    ),
    "book": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M12 7.4C10.7 6.1 8.9 5.4 7 5.4H3.6v13.2H7c1.9 0 3.7.7 5 2 '
        '1.3-1.3 3.1-2 5-2h3.4V5.4H17c-1.9 0-3.7.7-5 2z"/>'
        '<path d="M12 7.4v13.2"/></svg>'
    ),
    # A small model nested inside a larger one: the "mini model" mark.
    "mini_model": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M15 5.5H7a2 2 0 0 0-2 2V16"/>'
        '<rect x="10" y="10" width="9.5" height="9.5" rx="2"/></svg>'
    ),
    "warehouse": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M18 21V10a1 1 0 0 0-1-1H7a1 1 0 0 0-1 1v11"/>'
        '<path d="M22 19a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V8a2 2 0 0 1 '
        '1.132-1.803l7.95-3.974a2 2 0 0 1 1.837 0l7.948 3.974A2 2 0 0 1 22 8z"/>'
        '<path d="M6 13h12"/>'
        '<path d="M6 17h12"/></svg>'
    ),
    # The warehouse's house with water (waves) inside: a lakehouse.
    "lakehouse": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M22 19a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V8a2 2 0 0 1 '
        '1.132-1.803l7.95-3.974a2 2 0 0 1 1.837 0l7.948 3.974A2 2 0 0 1 22 8z"/>'
        '<path d="M5.5 12c1.1 1 2.4 1 3.5 0s2.4-1 3.5 0 2.4 1 3.5 0 2.4-1 3 0"/>'
        '<path d="M5.5 16.5c1.1 1 2.4 1 3.5 0s2.4-1 3.5 0 2.4 1 3.5 0 2.4-1 3 0"/></svg>'
    ),
    "file": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M15 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 '
        '2-2V7z"/>'
        '<path d="M14 2v4a2 2 0 0 0 2 2h4"/></svg>'
    ),
    "home": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M3.5 10.4 12 3.6l8.5 6.8V19a1.6 1.6 0 0 1-1.6 1.6H5.1'
        'A1.6 1.6 0 0 1 3.5 19z"/>'
        '<path d="M9.6 20.6v-6.2h4.8v6.2"/></svg>'
    ),
    "arrow_left": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M19.5 12H4.5"/><path d="m11 19-7-7 7-7"/></svg>'
    ),
    "telescope": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="m10.065 12.493-6.18 1.318a.934.934 0 0 1-1.108-.702l-.537-2.15'
        'a1.07 1.07 0 0 1 .691-1.265l13.504-4.44"/>'
        '<path d="m13.56 11.747 4.332-.924"/>'
        '<path d="m16 21-3.105-6.21"/>'
        '<path d="M16.485 5.94a2 2 0 0 1 1.455-2.425l1.09-.272a1 1 0 0 1 '
        '1.212.727l1.515 6.06a1 1 0 0 1-.727 1.213l-1.09.272a2 2 0 0 1-2.425-1.455z"/>'
        '<path d="m6.158 8.633 1.114 4.456"/>'
        '<path d="m8 21 3.105-6.21"/>'
        '<circle cx="12" cy="13" r="2"/></svg>'
    ),
    # Lucide globe, used for cultures (distinct from the smaller ``globe``).
    "culture": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<circle cx="12" cy="12" r="10"/>'
        '<path d="M12 2a14.5 14.5 0 0 0 0 20 14.5 14.5 0 0 0 0-20"/>'
        '<path d="M2 12h20"/></svg>'
    ),
    "arrow_up": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="m5 12 7-7 7 7"/><path d="M12 19V5"/></svg>'
    ),
    "arrow_down": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M12 5v14"/><path d="m19 12-7 7-7-7"/></svg>'
    ),
    "package": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M11 21.73a2 2 0 0 0 2 0l7-4A2 2 0 0 0 21 16V8a2 2 0 0 0-1-1.73'
        'l-7-4a2 2 0 0 0-2 0l-7 4A2 2 0 0 0 3 8v8a2 2 0 0 0 1 1.73z"/>'
        '<path d="M12 22V12"/><path d="m3.3 7 7.703 4.734a2 2 0 0 0 1.994 0L20.7 7"/>'
        '<path d="m7.5 4.27 9 5.15"/></svg>'
    ),
    "calendar": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M8 2v4"/><path d="M16 2v4"/>'
        '<rect width="18" height="18" x="3" y="4" rx="2"/><path d="M3 10h18"/></svg>'
    ),
    # Incremental refresh: partitions growing over time, the newest one
    # refreshed.
    "incremental_refresh": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M3 21h11"/><path d="M5 21v-5"/><path d="M9 21v-8"/>'
        '<path d="M13 21v-4"/>'
        '<path d="M21 9a4.5 4.5 0 1 1-1.32-3.18"/><path d="M21 3v3h-3"/></svg>'
    ),
    "network": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<rect x="16" y="16" width="6" height="6" rx="1"/>'
        '<rect x="2" y="16" width="6" height="6" rx="1"/>'
        '<rect x="9" y="2" width="6" height="6" rx="1"/>'
        '<path d="M5 16v-3a1 1 0 0 1 1-1h12a1 1 0 0 1 1 1v3"/><path d="M12 12V8"/></svg>'
    ),
    "key_round": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M2.586 17.414A2 2 0 0 0 2 18.828V21a1 1 0 0 0 1 1h3a1 1 0 0 0 1-1v-1'
        "a1 1 0 0 1 1-1h1a1 1 0 0 0 1-1v-1a1 1 0 0 1 1-1h.172a2 2 0 0 0 1.414-.586"
        'l.814-.814a6.5 6.5 0 1 0-4-4z"/>'
        '<circle cx="16.5" cy="7.5" r=".5" fill="currentColor"/></svg>'
    ),
    "focus": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<circle cx="12" cy="12" r="3"/><path d="M3 7V5a2 2 0 0 1 2-2h2"/>'
        '<path d="M17 3h2a2 2 0 0 1 2 2v2"/><path d="M21 17v2a2 2 0 0 1-2 2h-2"/>'
        '<path d="M7 21H5a2 2 0 0 1-2-2v-2"/></svg>'
    ),
    "lightbulb": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M15 14c.2-1 .7-1.7 1.5-2.5 1-.9 1.5-2.2 1.5-3.5A6 6 0 0 0 6 8'
        'c0 1 .2 2.2 1.5 3.5.7.7 1.3 1.5 1.5 2.5"/>'
        '<path d="M9 18h6"/><path d="M10 22h4"/></svg>'
    ),
    "snowflake": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<line x1="2" x2="22" y1="12" y2="12"/><line x1="12" x2="12" y1="2" y2="22"/>'
        '<path d="m20 16-4-4 4-4"/><path d="m4 8 4 4-4 4"/>'
        '<path d="m16 4-4 4-4-4"/><path d="m8 20 4-4 4 4"/></svg>'
    ),
    "languages": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="m5 8 6 6"/><path d="m4 14 6-6 2-3"/><path d="M2 5h12"/>'
        '<path d="M7 2h1"/><path d="m22 22-5-10-5 10"/><path d="M14 18h6"/></svg>'
    ),
    "unlink": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="m18.84 12.25 1.72-1.71h-.02a5.004 5.004 0 0 0-.12-7.07 '
        '5.006 5.006 0 0 0-6.95 0l-1.72 1.71"/>'
        '<path d="m5.17 11.75-1.71 1.71a5.004 5.004 0 0 0 .12 7.07 '
        '5.006 5.006 0 0 0 6.95 0l1.71-1.71"/>'
        '<line x1="8" x2="8" y1="2" y2="5"/><line x1="2" x2="5" y1="8" y2="8"/>'
        '<line x1="16" x2="16" y1="19" y2="22"/><line x1="19" x2="22" y1="16" y2="16"/></svg>'
    ),
    "arrow_left_right": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M8 3 4 7l4 4"/><path d="M4 7h16"/>'
        '<path d="m16 21 4-4-4-4"/><path d="M20 17H4"/></svg>'
    ),
    "cable": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M17 21v-2a1 1 0 0 1-1-1v-1a2 2 0 0 1 2-2h2a2 2 0 0 1 2 2v1a1 1 0 0 1-1 1"/>'
        '<path d="M19 15V6.5a1 1 0 0 0-7 0v11a1 1 0 0 1-7 0V9"/><path d="M21 21v-2h-4"/>'
        '<path d="M3 5h4V3"/>'
        '<path d="M7 5a1 1 0 0 1 1 1v1a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V6a1 1 0 0 1 1-1V3"/></svg>'
    ),
    "layers": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="m12.83 2.18a2 2 0 0 0-1.66 0L2.6 6.08a1 1 0 0 0 0 1.83l8.58 3.91'
        'a2 2 0 0 0 1.66 0l8.58-3.9a1 1 0 0 0 0-1.83Z"/>'
        '<path d="m22 17.65-9.17 4.16a2 2 0 0 1-1.66 0L2 17.65"/>'
        '<path d="m22 12.65-9.17 4.16a2 2 0 0 1-1.66 0L2 12.65"/></svg>'
    ),
    # A cube drawn as a small network: three related nodes on its outline,
    # joined to a central hub.
    "semantic_model": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M19.62 9.85L19.62 15.8L14.47 18.78M9.53 18.78L4.38 15.8L4.38 9.85M6.85 5.57L12 2.6L17.15 5.58"/>'
        '<path d="M9.36 9.88L6.85 8.42M14.64 9.88L17.15 8.43M12 14.45L12 17.35"/>'
        '<circle cx="19.62" cy="7" r="2.1"/>'
        '<circle cx="12" cy="20.2" r="2.1"/>'
        '<circle cx="4.38" cy="7" r="2.1"/>'
        '<circle cx="12" cy="11.4" r="2.3" fill="currentColor" stroke="none"/></svg>'
    ),
    # A scalloped seal with a check mark: the Best Practice Analyzer.
    "best_practice_analyzer": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M15.21 4.24A3.47 3.47 0 0 1 19.76 8.79A3.47 3.47 0 0 1 19.76 15.21'
        "A3.47 3.47 0 0 1 15.21 19.76A3.47 3.47 0 0 1 8.79 19.76A3.47 3.47 0 0 1 4.24 15.21"
        'A3.47 3.47 0 0 1 4.24 8.79A3.47 3.47 0 0 1 8.79 4.24A3.47 3.47 0 0 1 15.21 4.24Z"/>'
        '<path d="m8.6 12.2 2.4 2.4 4.6-4.9"/></svg>'
    ),
    # An asymmetric network: an off-centre hub node linked to smaller nodes of
    # varied sizes: the semantic layer a semantic view defines over the lakehouse.
    "semantic_view": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.3" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="'
        "M11 12.5L3.5 5.5M11 12.5L4 18M11 12.5L16 3.5"
        "M11 12.5L20.5 11M11 12.5L16.5 20.5M3.5 5.5L16 3.5"
        "M16 3.5L20.5 11M20.5 11L16.5 20.5M4 18L16.5 20.5"
        '"/>'
        '<circle cx="11" cy="12.5" r="3.1" fill="currentColor" stroke="none"/>'
        '<circle cx="3.5" cy="5.5" r="1.9" fill="currentColor" stroke="none"/>'
        '<circle cx="4" cy="18" r="2.2" fill="currentColor" stroke="none"/>'
        '<circle cx="16" cy="3.5" r="1.7" fill="currentColor" stroke="none"/>'
        '<circle cx="20.5" cy="11" r="2.4" fill="currentColor" stroke="none"/>'
        '<circle cx="16.5" cy="20.5" r="1.8" fill="currentColor" stroke="none"/>'
        "</svg>"
    ),
    "waves": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M2 6c.6.5 1.2 1 2.5 1C7 7 7 5 9.5 5c2.6 0 2.4 2 5 2 2.5 0 2.5-2 5-2 '
        '1.3 0 1.9.5 2.5 1"/>'
        '<path d="M2 12c.6.5 1.2 1 2.5 1 2.5 0 2.5-2 5-2 2.6 0 2.4 2 5 2 2.5 0 2.5-2 '
        '5-2 1.3 0 1.9.5 2.5 1"/>'
        '<path d="M2 18c.6.5 1.2 1 2.5 1 2.5 0 2.5-2 5-2 2.6 0 2.4 2 5 2 2.5 0 2.5-2 '
        '5-2 1.3 0 1.9.5 2.5 1"/></svg>'
    ),
    "flame": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M8.5 14.5A2.5 2.5 0 0 0 11 12c0-1.38-.5-2-1-3-1.072-2.143-.224-4.054 '
        "2-6 .5 2.5 2 4.9 4 6.5 2 1.6 3 3.5 3 5.5a7 7 0 1 1-14 0c0-1.153.433-2.294 "
        '1-3a2.5 2.5 0 0 0 2.5 2.5z"/></svg>'
    ),
    "server": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<rect width="20" height="8" x="2" y="2" rx="2" ry="2"/>'
        '<rect width="20" height="8" x="2" y="14" rx="2" ry="2"/>'
        '<line x1="6" x2="6.01" y1="6" y2="6"/><line x1="6" x2="6.01" y1="18" y2="18"/></svg>'
    ),
    "file_box": (
        '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" '
        'stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M14.5 22H18a2 2 0 0 0 2-2V7l-5-5H6a2 2 0 0 0-2 2v4"/>'
        '<path d="M14 2v4a2 2 0 0 0 2 2h4"/>'
        '<path d="M3 13.1a2 2 0 0 0-1 1.76v3.24a2 2 0 0 0 .97 1.78L6 21.7a2 2 0 0 0 '
        '2.03.01L11 19.9a2 2 0 0 0 1-1.76V14.9a2 2 0 0 0-.97-1.78L8 11.3a2 2 0 0 0-2.03-.01Z"/>'
        '<path d="M7 17v5"/><path d="M11.7 14.2 7 17l-4.7-2.8"/></svg>'
    ),
    # A table's columns, e.g. a button which lists them.
    "columns": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<rect x="2" y="2.5" width="12" height="11" rx="1.8"/>'
        '<path d="M6 2.5v11M10 2.5v11"/></svg>'
    ),
    # Column data types (e.g. a lakehouse table's columns). Text and date reuse
    # ``text_type`` and ``date_table``.
    "type_integer": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M6.2 2.5 5 13.5M11 2.5l-1.2 11M2.5 5.8h11M2 10.2h11"/></svg>'
    ),
    "type_decimal": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M2.5 4.6 4.6 3v10"/><path d="M7.6 12.9h.01"/>'
        '<rect x="10" y="3" width="4" height="10" rx="2"/></svg>'
    ),
    "type_boolean": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<rect x="1.5" y="4.5" width="13" height="7" rx="3.5"/>'
        '<circle cx="11" cy="8" r="1.7"/></svg>'
    ),
    "type_timestamp": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<circle cx="8" cy="8" r="5.8"/><path d="M8 4.8V8l2.2 1.4"/></svg>'
    ),
    "type_binary": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<rect x="2" y="3" width="4.2" height="10" rx="2.1"/>'
        '<path d="M9.8 4.6 11.9 3v10"/></svg>'
    ),
    "type_struct": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M5.8 2.5c-1.3 0-1.9.6-1.9 1.9v1.7c0 .9-.5 1.5-1.4 1.9.9.4 '
        '1.4 1 1.4 1.9v1.7c0 1.3.6 1.9 1.9 1.9"/>'
        '<path d="M10.2 2.5c1.3 0 1.9.6 1.9 1.9v1.7c0 .9.5 1.5 1.4 1.9-.9.4'
        '-1.4 1-1.4 1.9v1.7c0 1.3-.6 1.9-1.9 1.9"/></svg>'
    ),
    "type_array": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<path d="M5.5 2.5H3v11h2.5M10.5 2.5H13v11h-2.5"/>'
        '<path d="M6.5 8h.01M9.5 8h.01"/></svg>'
    ),
    "type_map": (
        '<svg viewBox="0 0 16 16" fill="none" stroke="currentColor" '
        'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" '
        'aria-hidden="true">'
        '<circle cx="4" cy="8" r="2"/><path d="M6.5 8h7M11.3 5.8 13.5 8l-2.2 2.2"/></svg>'
    ),
}


# Shared table-column resizing for interactive widgets. Call
# ``sllsInstallColumnResizers(table, config)`` after rendering a table.
TABLE_COLUMN_RESIZE_JS: str = r"""
function sllsInstallColumnResizers(table, config) {
    const options = config || {};
    const headers = Array.from(table.querySelectorAll("thead tr:first-child th"));
    if (!headers.length || table.dataset.resizable === "true") return;
    table.dataset.resizable = "true";

    const minWidth = Number(options.minWidth) || 56;
    const widthsStore = options.widths || new Map();
    const key = typeof options.key === "function"
        ? options.key(table) : String(options.key || table.className || "table");
    const saved = widthsStore.get(key);
    const colgroup = document.createElement("colgroup");
    const widths = headers.map((header, index) =>
        saved?.[index] || Number(header.dataset.columnWidth)
            || Math.max(minWidth, Math.ceil(header.getBoundingClientRect().width))
    );

    function applyWidths() {
        widths.forEach((width, index) => {
            colgroup.children[index].style.width = `${width}px`;
        });
        table.style.width = `${widths.reduce((sum, width) => sum + width, 0)}px`;
        if (typeof options.onWidthsChanged === "function") {
            options.onWidthsChanged(table, [...widths]);
        }
    }

    function contentWidth(index) {
        const canvas = document.createElement("canvas");
        const context = canvas.getContext("2d");
        const cells = Array.from(table.rows)
            .map(row => row.cells[index])
            .filter(Boolean);
        let widest = minWidth;
        cells.forEach(cell => {
            const style = getComputedStyle(cell);
            // The `font` shorthand reads as "" when a longhand it cannot
            // express is set (e.g. tabular-nums), so build it from its parts.
            context.font = style.font
                || `${style.fontStyle} ${style.fontWeight} ${style.fontSize} ${style.fontFamily}`;
            const letterSpacing = Number.parseFloat(style.letterSpacing) || 0;
            const horizontalChrome =
                (Number.parseFloat(style.paddingLeft) || 0)
                + (Number.parseFloat(style.paddingRight) || 0)
                + (Number.parseFloat(style.borderLeftWidth) || 0)
                + (Number.parseFloat(style.borderRightWidth) || 0);
            const lines = String(cell.textContent || "").split(/\r?\n/);
            lines.forEach(line => {
                const renderedLine = style.textTransform === "uppercase"
                    ? line.toUpperCase() : line;
                const spacing = Math.max(0, renderedLine.length - 1) * letterSpacing;
                widest = Math.max(
                    widest,
                    Math.ceil(context.measureText(renderedLine).width + spacing + horizontalChrome + 2),
                );
            });
        });
        return widest;
    }

    widths.forEach(width => {
        const col = document.createElement("col");
        col.style.width = `${width}px`;
        colgroup.appendChild(col);
    });
    table.insertBefore(colgroup, table.firstChild);
    table.style.tableLayout = "fixed";
    applyWidths();

    headers.forEach((header, index) => {
        header.classList.add(options.resizableClass || "slls-resizable");
        const handle = document.createElement("span");
        handle.className = options.handleClass || "slls-column-resizer";
        handle.setAttribute("role", "separator");
        handle.setAttribute("aria-label", `Resize ${header.textContent.trim()} column`);
        handle.addEventListener("dblclick", event => {
            event.preventDefault();
            event.stopPropagation();
            widths[index] = contentWidth(index);
            applyWidths();
            widthsStore.set(key, [...widths]);
        });
        handle.addEventListener("pointerdown", event => {
            event.preventDefault();
            event.stopPropagation();
            const startX = event.clientX;
            const startWidth = widths[index];
            handle.classList.add(options.resizingClass || "slls-resizing");
            handle.setPointerCapture(event.pointerId);
            const onMove = moveEvent => {
                widths[index] = Math.max(
                    minWidth,
                    startWidth + moveEvent.clientX - startX,
                );
                applyWidths();
            };
            const onEnd = () => {
                handle.classList.remove(options.resizingClass || "slls-resizing");
                widthsStore.set(key, [...widths]);
                handle.removeEventListener("pointermove", onMove);
                handle.removeEventListener("pointerup", onEnd);
                handle.removeEventListener("pointercancel", onEnd);
            };
            handle.addEventListener("pointermove", onMove);
            handle.addEventListener("pointerup", onEnd);
            handle.addEventListener("pointercancel", onEnd);
        });
        header.appendChild(handle);
    });
}
"""

# Backward-compatible name used by older widget implementations.
ICONS["builder"] = ICONS["hammer"]


def _glyph(paths: str) -> str:
    return (
        '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" '
        'stroke="currentColor" stroke-width="1.8" stroke-linecap="round" '
        f'stroke-linejoin="round" aria-hidden="true">{paths}</svg>'
    )


# Catalog objects: Fabric items, Purview sources and governance metadata, so tools can
# show "this source becomes this Fabric item, here" at a glance.
ICONS.update(
    {
        "fabric_domain": _glyph(
            '<path d="M12 3l8 4.5v9L12 21l-8-4.5v-9z"/>'
            '<path d="M12 12l8-4.5M12 12v9M12 12 4 7.5"/>'
        ),
        "purview_domain": _glyph(
            '<circle cx="12" cy="12" r="9"/>'
            '<path d="M3 12h18M12 3c3 3 3 15 0 18M12 3c-3 3-3 15 0 18"/>'
        ),
        "workspace": _glyph(
            '<rect x="3" y="3" width="8" height="8" rx="2"/>'
            '<rect x="13" y="3" width="8" height="8" rx="2"/>'
            '<rect x="3" y="13" width="8" height="8" rx="2"/>'
            '<rect x="13" y="13" width="8" height="8" rx="2"/>'
        ),
        "lakehouse": _glyph(
            '<path d="M3 11l9-7 9 7"/><path d="M5 10v9h14v-9"/>'
            '<path d="M8 16c1.3-1 2.7-1 4 0s2.7 1 4 0"/>'
        ),
        "shortcut": _glyph(
            '<path d="M10 14a4 4 0 0 0 5.7 0l3-3a4 4 0 0 0-5.7-5.7l-1 1"/>'
            '<path d="M14 10a4 4 0 0 0-5.7 0l-3 3a4 4 0 0 0 5.7 5.7l1-1"/>'
        ),
        "mirrored_database": _glyph(
            '<ellipse cx="8" cy="6" rx="5" ry="2.3"/><path d="M3 6v9c0 1.3 2.2 2.3 5 2.3"/>'
            '<ellipse cx="16" cy="9" rx="5" ry="2.3"/>'
            '<path d="M11 9v9c0 1.3 2.2 2.3 5 2.3s5-1 5-2.3V9"/>'
        ),
        "connection": _glyph(
            '<path d="M7 12h10"/><circle cx="5" cy="12" r="2.5"/>'
            '<circle cx="19" cy="12" r="2.5"/>'
        ),
        "storage_account": _glyph(
            '<rect x="3" y="4" width="18" height="6" rx="2"/>'
            '<rect x="3" y="14" width="18" height="6" rx="2"/><path d="M7 7h.01M7 17h.01"/>'
        ),
        "sql_database": _glyph(
            '<ellipse cx="12" cy="6" rx="7" ry="3"/>'
            '<path d="M5 6v12c0 1.7 3.1 3 7 3s7-1.3 7-3V6"/>'
            '<path d="M5 12c0 1.7 3.1 3 7 3s7-1.3 7-3"/>'
        ),
        "s3_bucket": _glyph(
            '<path d="M4 7l8-4 8 4v10l-8 4-8-4z"/><path d="M4 7l8 4 8-4M12 11v10"/>'
        ),
        "sap": _glyph(
            '<rect x="3" y="5" width="18" height="14" rx="2"/>'
            '<path d="M7 15l3-6 3 6M15 9v6"/>'
        ),
        "glossary": _glyph(
            '<path d="M4 4h10a4 4 0 0 1 4 4v12H8a4 4 0 0 1-4-4z"/><path d="M8 8h6M8 12h6"/>'
        ),
        "classification": _glyph(
            '<circle cx="12" cy="12" r="8"/><path d="M9 12l2 2 4-4"/>'
        ),
        "sensitivity_label": _glyph(
            '<path d="M12 3l7 3v6c0 4.5-3 7.5-7 9-4-1.5-7-4.5-7-9V6z"/>'
        ),
        "tag": _glyph(
            '<path d="M3 12V4h8l10 10-8 8z"/><circle cx="7.5" cy="7.5" r="1.3"/>'
        ),
        "description": _glyph('<path d="M5 6h14M5 10h14M5 14h9M5 18h6"/>'),
        "owner": _glyph(
            '<circle cx="12" cy="8" r="4"/><path d="M4 21c1.5-4 4.5-6 8-6s6.5 2 8 6"/>'
        ),
        "data_product": _glyph(
            '<path d="M21 8l-9-5-9 5 9 5z"/><path d="M3 8v8l9 5 9-5V8"/>'
        ),
        "critical_data_element": _glyph(
            '<path d="M12 3l2.6 5.6 6 .6-4.5 4 1.3 6-5.4-3.1-5.4 3.1 1.3-6-4.5-4 6-.6z"/>'
        ),
        "later": _glyph('<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>'),
        "guided": _glyph('<path d="M4 4h16v12H8l-4 4z"/><path d="M9 9h6M9 12h4"/>'),
        "arrow_right": _glyph('<path d="M4 12h15M14 6l6 6-6 6"/>'),
    }
)


# Styles for the handles added by ``sllsInstallColumnResizers`` when it is
# called with its default class names; inject via
# :func:`scoped_table_column_resize_css`.
TABLE_COLUMN_RESIZE_CSS: str = """\
thead th.slls-resizable {
    position: sticky;
}
.slls-column-resizer {
    position: absolute;
    z-index: 2;
    top: 0;
    /* Kept inside its own header: a sticky neighbour would paint over any overhang. */
    right: 0;
    width: 7px;
    height: 100%;
    cursor: col-resize;
    touch-action: none;
}
.slls-column-resizer::after {
    content: "";
    position: absolute;
    top: 20%;
    bottom: 20%;
    left: 6px;
    width: 1px;
    background: transparent;
}
.slls-column-resizer:hover::after, .slls-column-resizer.slls-resizing::after {
    background: var(--ui-accent);
}
"""


def scoped_table_column_resize_css(root_selector: str) -> str:
    """Return :data:`TABLE_COLUMN_RESIZE_CSS` with every rule prefixed by ``root_selector``.

    Parameters
    ----------
    root_selector : str
        A CSS selector for the widget's root container.

    Returns
    -------
    str
        The scoped CSS as a single string.
    """
    return _scope_css(root_selector, TABLE_COLUMN_RESIZE_CSS)


# ---------------------------------------------------------------------------
# Theme CSS variables (Light + Dark palettes)
# ---------------------------------------------------------------------------
LIGHT_THEME_VARS: str = """\
--ui-bg-solid: #ffffff;
--ui-bg: #ffffff;
--ui-bg-secondary: #f5f5f7;
--ui-bg-tertiary: #fbfbfd;
--ui-bg-hover: #f0f0f2;
--ui-surface: rgba(255, 255, 255, 0.85);
--ui-surface-2: rgba(0, 0, 0, 0.025);
--ui-border: rgba(0, 0, 0, 0.08);
--ui-border-strong: rgba(0, 0, 0, 0.14);
--ui-text: #1d1d1f;
--ui-text-secondary: #6e6e73;
--ui-text-tertiary: #86868b;
--ui-accent: #0071e3;
--ui-accent-hover: #0a6cdb;
--ui-accent-soft: rgba(0, 113, 227, 0.12);
--ui-on-accent: #ffffff;
--ui-danger: #dc2626;
--ui-danger-hover: #b91c1c;
--ui-danger-bg: rgba(220, 38, 38, 0.10);
--ui-danger-border: rgba(220, 38, 38, 0.35);
--ui-danger-text: #b91c1c;
--ui-warning-bg: #fef3c7;
--ui-warning-text: #92400e;
--ui-warning: #d97706;
--ui-shadow-sm: 0 1px 3px rgba(0,0,0,0.04), 0 1px 2px rgba(0,0,0,0.06);
--ui-shadow-md: 0 4px 14px rgba(0,0,0,0.08), 0 2px 6px rgba(0,0,0,0.04);
--ui-shadow-lg: 0 12px 40px rgba(0,0,0,0.12), 0 4px 12px rgba(0,0,0,0.06);
"""

DARK_THEME_VARS: str = """\
--ui-bg-solid: #0e1116;
--ui-bg: #0e1116;
--ui-bg-secondary: #2a2a30;
--ui-bg-tertiary: #26262b;
--ui-bg-hover: #2c2c33;
--ui-surface: rgba(255, 255, 255, 0.04);
--ui-surface-2: rgba(255, 255, 255, 0.03);
--ui-border: rgba(255, 255, 255, 0.08);
--ui-border-strong: rgba(255, 255, 255, 0.16);
--ui-text: #f5f5f7;
--ui-text-secondary: #b8b8bf;
--ui-text-tertiary: #8e8e94;
--ui-accent: #0A84FF;
--ui-accent-hover: #1a8cff;
--ui-accent-soft: rgba(10, 132, 255, 0.18);
--ui-on-accent: #ffffff;
--ui-danger: #dc2626;
--ui-danger-hover: #b91c1c;
--ui-danger-bg: rgba(248, 113, 113, 0.12);
--ui-danger-border: rgba(248, 113, 113, 0.35);
--ui-danger-text: #fca5a5;
--ui-warning-bg: rgba(250, 204, 21, 0.22);
--ui-warning-text: #fde047;
--ui-warning: #f59e0b;
--ui-shadow-sm: 0 1px 3px rgba(0,0,0,0.3), 0 1px 2px rgba(0,0,0,0.4);
--ui-shadow-md: 0 4px 14px rgba(0,0,0,0.4), 0 2px 6px rgba(0,0,0,0.3);
--ui-shadow-lg: 0 12px 40px rgba(0,0,0,0.5), 0 4px 12px rgba(0,0,0,0.3);
"""


# ---------------------------------------------------------------------------
# DAX / code syntax-highlight palette
# ---------------------------------------------------------------------------
# Theme-independent token colors used to colorize DAX (or similar code) in
# editors/highlighters. The values are tuned to read well on both the light
# and dark surfaces above, so the same block is injected once into a widget's
# base scope (it is not overridden in dark mode). Reference these via the
# ``--ui-syntax-*`` custom properties — never hard-code the hex values.
SYNTAX_HIGHLIGHT_VARS: str = """\
--ui-syntax-keyword: #5E9EFF;
--ui-syntax-function: #5E9EFF;
--ui-syntax-variable: #5AC8B8;
--ui-syntax-number: #FF9F45;
--ui-syntax-virtual-column: #FF7A8A;
--ui-syntax-string: #9BB87A;
--ui-syntax-comment: #6A9955;
--ui-syntax-operator: #A6A6A6;
--ui-syntax-punctuation: #A6A6A6;
"""

# Searchable single-select (the standard workspace / semantic model picker)
# ---------------------------------------------------------------------------
# Every tool which asks the user to pick a workspace, a semantic model or any
# other long list must use this control rather than a plain <select>, so that
# the list can always be filtered by typing.
SEARCH_SELECT_CSS: str = """\
.slls-ss { position: relative; display: flex; width: 100%; }
.slls-ss-btn {
    appearance: none; -webkit-appearance: none; width: 100%;
    background: var(--ui-bg); border: 1px solid var(--ui-border-strong);
    border-radius: 10px; padding: 10px 12px; font-size: 14px; font-family: inherit;
    color: var(--ui-text); cursor: pointer; display: inline-flex; align-items: center; gap: 8px;
    transition: border-color 120ms ease;
}
.slls-ss-btn:hover:not(:disabled) { border-color: var(--ui-text-tertiary); }
.slls-ss-btn:focus-visible { outline: none; border-color: var(--ui-accent); }
.slls-ss-btn:disabled { opacity: 0.55; cursor: not-allowed; }
.slls-ss-value { flex: 1 1 auto; min-width: 0; text-align: left; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.slls-ss-value.slls-ss-placeholder { color: var(--ui-text-tertiary); }
.slls-ss-caret { display: inline-flex; flex-shrink: 0; color: var(--ui-text-tertiary); transition: transform 140ms ease; }
.slls-ss-caret svg { display: block; width: 16px; height: 16px; }
.slls-ss.slls-ss-open .slls-ss-caret { transform: rotate(180deg); }
.slls-ss-panel {
    display: none; position: absolute; top: calc(100% + 6px); left: 0; right: 0; z-index: 70;
    min-width: 240px; padding: 6px; background: var(--ui-bg-solid);
    border: 1px solid var(--ui-border); border-radius: 12px; box-shadow: var(--ui-shadow-lg);
}
.slls-ss.slls-ss-open .slls-ss-panel { display: block; }
.slls-ss-searchwrap { position: relative; display: flex; align-items: center; margin-bottom: 5px; }
.slls-ss-searchicon { position: absolute; left: 10px; display: inline-flex; color: var(--ui-text-tertiary); pointer-events: none; }
.slls-ss-searchicon svg { display: block; width: 15px; height: 15px; }
.slls-ss-search {
    width: 100%; appearance: none; background: var(--ui-bg-secondary);
    border: 1px solid transparent; border-radius: 8px; padding: 7px 10px 7px 32px;
    font-size: 13px; font-family: inherit; color: var(--ui-text);
}
.slls-ss-search::placeholder { color: var(--ui-text-tertiary); }
.slls-ss-search:focus { outline: none; border-color: var(--ui-accent); }
.slls-ss-list { max-height: 240px; overflow-y: auto; }
.slls-ss-opt {
    display: block; width: 100%; padding: 7px 10px; border: none; background: transparent;
    color: var(--ui-text); font-family: inherit; font-size: 13px; text-align: left;
    border-radius: 7px; cursor: pointer; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;
}
.slls-ss-opt:hover, .slls-ss-opt.slls-ss-active { background: var(--ui-surface-2); }
.slls-ss-opt.slls-ss-selected { color: var(--ui-accent); font-weight: 500; }
.slls-ss-branch { color: var(--ui-text-tertiary); margin-right: 6px; font-weight: 400; }
.slls-ss-opticon { display: inline-flex; flex-shrink: 0; margin-left: 6px; vertical-align: -2px; color: var(--ui-text-tertiary); }
.slls-ss-opticon:empty { display: none; }
.slls-ss-opticon svg { display: block; width: 13px; height: 13px; }
.slls-ss-btn > .slls-ss-opticon { margin-left: -2px; vertical-align: 0; }
.slls-ss-btn.slls-ss-has-icon .slls-ss-value { flex: 0 1 auto; }
.slls-ss-btn.slls-ss-has-icon .slls-ss-caret { margin-left: auto; }
.slls-ss-empty { padding: 9px 10px; font-size: 12.5px; color: var(--ui-text-tertiary); }
"""

# JavaScript defining ``createSearchSelect(options)``. Embed this inside a
# widget's ESM module (or inside its ``render`` function) and call it to build a
# picker. ``options`` accepts ``placeholder``, ``searchPlaceholder``,
# ``ariaLabel``, ``emptyLabel`` and ``onChange``; the returned controller
# exposes ``el``, ``value``, ``label``, ``focus()``, ``setOptions(items, value)``,
# ``setEmptyLabel(text)``, ``setDisabled(flag)`` and ``destroy()`` (for a picker
# that has been removed from the page). Items are
# ``{value, label}``; for a hierarchy, an item's ``depth`` (> 0) indents it
# under the item before it, showing its ``short`` label (the full ``label`` is
# shown when filtering and on the button). An item's optional ``icon`` (SVG
# markup, e.g. ``ICONS["link"]`` for a shortcut) follows its label, with
# ``iconTitle`` as its tooltip.
SEARCH_SELECT_JS: str = """\
const __sllsSsOpen = new Set();
document.addEventListener("click", () => { for (const close of __sllsSsOpen) close(); });

function createSearchSelect(config) {
    const cfg = config || {};
    const MAX_LIST_HEIGHT = 240, MIN_LIST_HEIGHT = 120;
    let placeholder = cfg.placeholder || "Select\\u2026";
    let emptyLabel = cfg.emptyLabel || "No items";
    const onChange = cfg.onChange || function () {};

    const wrap = document.createElement("div");
    wrap.className = "slls-ss";

    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "slls-ss-btn";
    btn.setAttribute("aria-haspopup", "listbox");
    if (cfg.ariaLabel) btn.setAttribute("aria-label", cfg.ariaLabel);
    const valueLabel = document.createElement("span");
    valueLabel.className = "slls-ss-value";
    btn.appendChild(valueLabel);
    const valueIcon = document.createElement("span");
    valueIcon.className = "slls-ss-opticon";
    btn.appendChild(valueIcon);
    const caret = document.createElement("span");
    caret.className = "slls-ss-caret";
    caret.innerHTML = `__SLLS_SS_CARET__`;
    btn.appendChild(caret);
    wrap.appendChild(btn);

    const panel = document.createElement("div");
    panel.className = "slls-ss-panel";
    const searchWrap = document.createElement("div");
    searchWrap.className = "slls-ss-searchwrap";
    const searchIcon = document.createElement("span");
    searchIcon.className = "slls-ss-searchicon";
    searchIcon.innerHTML = `__SLLS_SS_SEARCH__`;
    searchWrap.appendChild(searchIcon);
    const search = document.createElement("input");
    search.className = "slls-ss-search";
    search.type = "search";
    search.placeholder = cfg.searchPlaceholder || "Search\\u2026";
    search.setAttribute("aria-label", cfg.searchPlaceholder || "Search");
    searchWrap.appendChild(search);
    panel.appendChild(searchWrap);
    const list = document.createElement("div");
    list.className = "slls-ss-list";
    list.setAttribute("role", "listbox");
    panel.appendChild(list);
    wrap.appendChild(panel);

    let options = [];
    let value = "";
    let disabled = false;
    // Index into the currently filtered options, for keyboard navigation.
    let activeIndex = -1;
    let shown = [];

    function clearNode(node) { while (node.firstChild) node.removeChild(node.firstChild); }
    function close() {
        wrap.classList.remove("slls-ss-open");
        btn.setAttribute("aria-expanded", "false");
        activeIndex = -1;
    }
    function open() {
        for (const other of __sllsSsOpen) if (other !== close) other();
        wrap.classList.add("slls-ss-open");
        btn.setAttribute("aria-expanded", "true");
        search.value = "";
        // The list always drops downward and is capped to the room below the
        // control, so it scrolls instead of overflowing the widget.
        const rect = btn.getBoundingClientRect();
        const room = window.innerHeight - rect.bottom - 70;
        list.style.maxHeight = `${Math.max(MIN_LIST_HEIGHT, Math.min(MAX_LIST_HEIGHT, room))}px`;
        activeIndex = -1;
        renderList();
        setActive(shown.findIndex((o) => o.value === value));
        search.focus();
    }
    __sllsSsOpen.add(close);

    function selectedOption() { return options.find((o) => o.value === value) || null; }
    function setIcon(node, option) {
        node.innerHTML = option && option.icon ? option.icon : "";
        node.title = option && option.icon ? (option.iconTitle || "") : "";
    }
    function renderValue() {
        const option = selectedOption();
        valueLabel.textContent = option ? option.label : (options.length === 0 ? emptyLabel : placeholder);
        valueLabel.classList.toggle("slls-ss-placeholder", !option);
        valueLabel.title = option ? option.label : "";
        setIcon(valueIcon, option);
        btn.classList.toggle("slls-ss-has-icon", !!(option && option.icon));
        btn.disabled = disabled || options.length === 0;
    }
    function setActive(index) {
        const rows = list.querySelectorAll(".slls-ss-opt");
        if (rows.length === 0) { activeIndex = -1; return; }
        activeIndex = Math.max(0, Math.min(index, rows.length - 1));
        rows.forEach((row, i) => row.classList.toggle("slls-ss-active", i === activeIndex));
        rows[activeIndex].scrollIntoView({ block: "nearest" });
    }
    function commit(option) {
        const changed = value !== option.value;
        value = option.value;
        renderValue();
        close();
        btn.focus();
        if (changed) onChange(option);
    }
    function renderList() {
        clearNode(list);
        const term = search.value.trim().toLowerCase();
        shown = term ? options.filter((o) => o.label.toLowerCase().includes(term)) : options;
        if (shown.length === 0) {
            const empty = document.createElement("div");
            empty.className = "slls-ss-empty";
            empty.textContent = options.length === 0 ? emptyLabel : "No matches";
            list.appendChild(empty);
            activeIndex = -1;
            return;
        }
        for (const option of shown) {
            const row = document.createElement("button");
            row.type = "button";
            row.tabIndex = -1;
            row.className = "slls-ss-opt" + (option.value === value ? " slls-ss-selected" : "");
            row.setAttribute("role", "option");
            row.setAttribute("aria-selected", String(option.value === value));
            // Unfiltered, nested options are indented under their parent and
            // show their short label; filtered, the full label gives context.
            if (option.depth > 0 && !term) {
                row.style.paddingLeft = `${10 + 16 * option.depth}px`;
                const branch = document.createElement("span");
                branch.className = "slls-ss-branch";
                branch.textContent = "\\u2514";
                row.append(branch, document.createTextNode(option.short || option.label));
            } else row.textContent = option.label;
            if (option.icon) {
                const icon = document.createElement("span");
                icon.className = "slls-ss-opticon";
                setIcon(icon, option);
                row.appendChild(icon);
            }
            row.title = option.label + (option.icon && option.iconTitle ? ` (${option.iconTitle})` : "");
            row.addEventListener("click", () => commit(option));
            list.appendChild(row);
        }
        if (activeIndex >= 0) setActive(activeIndex);
    }

    btn.addEventListener("click", (ev) => {
        ev.stopPropagation();
        if (wrap.classList.contains("slls-ss-open")) close(); else open();
    });
    btn.addEventListener("keydown", (ev) => {
        if (ev.key === "ArrowDown" || ev.key === "ArrowUp") {
            ev.preventDefault();
            if (!wrap.classList.contains("slls-ss-open")) open();
        }
    });
    panel.addEventListener("click", (ev) => ev.stopPropagation());
    search.addEventListener("input", () => { activeIndex = -1; renderList(); setActive(0); });
    search.addEventListener("keydown", (ev) => {
        if (ev.key === "ArrowDown") { ev.preventDefault(); setActive(activeIndex + 1); }
        else if (ev.key === "ArrowUp") { ev.preventDefault(); setActive(activeIndex <= 0 ? 0 : activeIndex - 1); }
        else if (ev.key === "Home") { ev.preventDefault(); setActive(0); }
        else if (ev.key === "End") { ev.preventDefault(); setActive(shown.length - 1); }
        else if (ev.key === "Enter") {
            ev.preventDefault();
            if (activeIndex >= 0 && shown[activeIndex]) commit(shown[activeIndex]);
        } else if (ev.key === "Escape" || ev.key === "Tab") {
            // Collapse first so Esc/Tab continue on to the surrounding UI rather
            // than stepping through the option list.
            ev.stopPropagation();
            ev.preventDefault();
            close();
            btn.focus();
        }
    });

    renderValue();

    return {
        el: wrap,
        get value() { return value; },
        get label() { const o = selectedOption(); return o ? o.label : ""; },
        focus() { btn.focus(); },
        setOptions(next, nextValue) {
            options = next || [];
            if (nextValue !== undefined) value = nextValue;
            if (!options.some((o) => o.value === value)) value = "";
            renderValue();
            renderList();
        },
        setEmptyLabel(text) { emptyLabel = text; renderValue(); renderList(); },
        setPlaceholder(text) { placeholder = text; renderValue(); },
        setDisabled(flag) { disabled = !!flag; if (disabled) close(); renderValue(); },
        // Unregisters a picker that is no longer shown, so redraws do not keep it alive.
        destroy() { close(); __sllsSsOpen.delete(close); },
    };
}
"""

SEARCH_SELECT_JS = SEARCH_SELECT_JS.replace(
    "__SLLS_SS_CARET__", ICONS["chevron_down"]
).replace("__SLLS_SS_SEARCH__", ICONS["search"])


# ---------------------------------------------------------------------------
# Widget background work
# ---------------------------------------------------------------------------
def run_widget_task(target, args: Sequence = ()):
    """Run a widget action on the kernel thread.

    Fabric PySpark notebooks route widget messages through the running cell, so
    trait updates emitted from a worker thread never reach the browser (the UI
    keeps showing its progress bar even though the work finished), and the
    first sempy/TOM call made there blocks on the Spark gateway. Widget work is
    therefore never moved off the kernel thread. The kernel is busy while the
    action runs, which is why long actions must report progress through traits
    rather than relying on the user being able to interact meanwhile.

    Parameters
    ----------
    target : typing.Callable
        The function to run.
    args : typing.Sequence, default=()
        Positional arguments passed to ``target``.

    Returns
    -------
    None
        Always None; the action has already completed when this returns.
    """

    target(*args)
    return None


# ---------------------------------------------------------------------------
# Keeping the notebook output clean
# ---------------------------------------------------------------------------
# Anything a widget's Python side prints (prints, warnings, log records, native
# output) is appended to the notebook cell: it shows above or below the UI and,
# since it is saved with the notebook, grows the notebook towards its size limit.
_logger = logging.getLogger(__name__)


class _Discard(io.TextIOBase):
    def writable(self) -> bool:
        return True

    def write(self, s) -> int:
        return len(s)


class _MuteFilter(logging.Filter):
    def filter(self, record) -> bool:
        return False


class _CommNoiseFilter(logging.Filter):
    def filter(self, record) -> bool:
        return not str(getattr(record, "msg", "")).startswith("No such comm")


_MUTE_FILTER = _MuteFilter()
_COMM_NOISE_FILTER = _CommNoiseFilter()
_silence_depth = 0


def silence_comm_warnings() -> None:
    """Stops the kernel's "No such comm: ..." warnings from reaching the notebook.

    The kernel logs one whenever the browser messages a widget the kernel no
    longer knows (e.g. an old output after the cell ran again or the session
    restarted). The warnings are harmless, but they are printed into the cell.
    """

    loggers = [logging.getLogger("Comm")]
    try:
        from IPython import get_ipython

        kernel = getattr(get_ipython(), "kernel", None)
        # Older ipykernel versions log them on the kernel's own logger.
        for owner in (kernel, getattr(kernel, "comm_manager", None)):
            log = getattr(owner, "log", None)
            log = getattr(log, "logger", log)
            if isinstance(log, logging.Logger):
                loggers.append(log)
    except Exception:
        pass
    for logger in loggers:
        logger.addFilter(_COMM_NOISE_FILTER)


def _notebook_log_handlers(streams) -> List[logging.Handler]:
    """Returns the logging handlers which write into the notebook output."""

    loggers = [logging.getLogger()] + [
        logger
        for logger in list(logging.Logger.manager.loggerDict.values())
        if isinstance(logger, logging.Logger)
    ]
    found: Dict[int, logging.Handler] = {}
    for logger in loggers:
        for handler in list(logger.handlers):
            stream = getattr(handler, "stream", None)
            if isinstance(handler, logging.StreamHandler) and (
                any(stream is s for s in streams)
                or type(stream).__name__ == "OutStream"
            ):
                found[id(handler)] = handler
    return list(found.values())


@contextlib.contextmanager
def _muted_native_output():
    """Points file descriptors 1 and 2 at the null device (e.g. .NET output)."""

    saved = []
    try:
        devnull = os.open(os.devnull, os.O_WRONLY)
    except OSError:
        yield
        return
    try:
        for fd in (1, 2):
            try:
                copy = os.dup(fd)
            except OSError:
                continue
            saved.append((fd, copy))
            try:
                os.dup2(devnull, fd)
            except OSError:
                pass
        yield
    finally:
        for fd, copy in saved:
            try:
                os.dup2(copy, fd)
            except OSError:
                pass
            os.close(copy)
        os.close(devnull)


@contextlib.contextmanager
def silence_output():
    """Discards everything that would be printed into the notebook output.

    Covers ``print`` / ``sys.stdout`` / ``sys.stderr``, warnings, log records
    written to the notebook, and native (file descriptor level) output. Rich
    output (``IPython.display.display``) is not affected, so a widget can still
    be displayed inside. Nested uses are free.
    """

    global _silence_depth
    _silence_depth += 1
    try:
        if _silence_depth > 1:
            yield
            return
        streams = tuple(
            s
            for s in (sys.stdout, sys.stderr, sys.__stdout__, sys.__stderr__)
            if s is not None
        )
        handlers = _notebook_log_handlers(streams)
        for handler in handlers:
            handler.addFilter(_MUTE_FILTER)
        try:
            for stream in streams:
                try:
                    stream.flush()
                except Exception:
                    pass
            with contextlib.ExitStack() as stack:
                stack.enter_context(contextlib.redirect_stdout(_Discard()))
                stack.enter_context(contextlib.redirect_stderr(_Discard()))
                stack.enter_context(warnings.catch_warnings())
                warnings.simplefilter("ignore")
                stack.enter_context(_muted_native_output())
                yield
        finally:
            for handler in handlers:
                handler.removeFilter(_MUTE_FILTER)
    finally:
        _silence_depth -= 1


def silent_ui(func):
    """Decorator for a function which displays an interactive UI.

    The function runs inside :func:`silence_output`, so the UI is the only
    thing it adds to the notebook output.
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        silence_comm_warnings()
        with silence_output():
            return func(*args, **kwargs)

    return wrapper


def _silence_widget_messages(widget) -> None:
    """Runs the widget's (and its children's) message handling silently."""

    for child in getattr(widget, "children", None) or ():
        _silence_widget_messages(child)
    comm = getattr(widget, "comm", None)
    handle = getattr(widget, "_handle_msg", None)
    if comm is None or handle is None or not hasattr(comm, "on_msg"):
        return

    def _on_msg(msg):
        with silence_output():
            try:
                handle(msg)
            except Exception:
                # The kernel would print the traceback into the cell.
                _logger.debug("Unhandled error in a widget callback.", exc_info=True)

    comm.on_msg(_on_msg)


def _scale_widget_font_sizes(widget) -> None:
    """Applies :func:`scale_font_sizes` to an anywidget's CSS and JS, and to
    those of any widgets it contains."""

    has_trait = getattr(widget, "has_trait", None)
    for name in ("_css", "_esm"):
        value = getattr(widget, name, None)
        if isinstance(value, str) and has_trait is not None and has_trait(name):
            scaled = scale_font_sizes(value)
            if scaled != value:
                setattr(widget, name, scaled)
    for child in getattr(widget, "children", None) or ():
        _scale_widget_font_sizes(child)


def display_widget(widget) -> None:
    """Displays an interactive UI widget without any other notebook output.

    Everything the widget's callbacks print (see :func:`silence_output`) is
    discarded, as are the kernel's "No such comm" warnings, which would
    otherwise be appended to the cell for as long as the session runs. The
    font sizes in its CSS and JS follow the text-size setting (see
    :func:`scale_font_sizes`).

    Parameters
    ----------
    widget : ipywidgets.Widget
        The widget to display.
    """
    from IPython.display import display

    silence_comm_warnings()
    _silence_widget_messages(widget)
    _scale_widget_font_sizes(widget)
    display(widget)


# Fabric times a notebook session out from the Livy endpoint on the session's
# own host: the Livy server (PySpark) or the Jupyter proxy's Livy-compatible API
# (Python notebooks). Only statements submitted through it and its reset-timeout
# call count as activity; kernel/widget traffic doesn't. The native API of the
# Python notebook proxy is the fallback.
_FABRIC_SESSION_APIS = (
    ("http://127.0.0.1:8998", "/sessions"),
    ("http://127.0.0.1:8000", "/api/sessions"),
)


def reset_fabric_session_timeout() -> int:
    """Resets the idle timeout of the notebook's Fabric session(s).

    Work started from a widget does not count as notebook activity, so a long
    widget action must call this periodically to keep the session alive.

    Returns
    -------
    int
        The number of sessions reset (0 outside a Fabric notebook).
    """

    import json
    import urllib.request

    def _call(method: str, url: str) -> bytes:
        req = urllib.request.Request(url, method=method)
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.read()

    for base, path in _FABRIC_SESSION_APIS:
        try:
            sessions = json.loads(_call("GET", base + path) or b"{}")
        except Exception:
            continue
        reset = 0
        for session in (sessions or {}).get("sessions") or []:
            if not isinstance(session, dict) or session.get("id") is None:
                continue
            try:
                _call("PUT", f"{base}{path}/{session['id']}/reset-timeout")
                reset += 1
            except Exception:
                pass
        if reset:
            return reset
    return 0


# ---------------------------------------------------------------------------
# Workspace / semantic model picker data
# ---------------------------------------------------------------------------
# Every interactive tool opens on a workspace + semantic model picker, and each
# used to build those lists itself via ``fabric.list_workspaces()``. That call
# is unreliable in Fabric PySpark notebooks, and because each tool wrapped it in
# a bare ``except`` the failure surfaced as a picker that never populated. The
# Fabric REST endpoints are queried first (they only return item identities, so
# they are also markedly faster than the equivalent semantic-link dataframes)
# and semantic link is kept as a fallback.
def _picker_items_from_api(request: str) -> List[Dict[str, str]]:
    """Collect ``{"id", "name"}`` entries from a paginated Fabric list endpoint."""

    from sempy_labs._helper_functions import _base_api

    responses = _base_api(request=request, uses_pagination=True, client="fabric_sp")
    return [
        {"id": str(value.get("id")), "name": str(value.get("displayName") or "")}
        for response in responses
        for value in response.get("value", [])
        if value.get("id")
    ]


def _picker_items_from_df(
    df, id_names: Sequence[str], name_names: Sequence[str]
) -> List[Dict[str, str]]:
    """Collect ``{"id", "name"}`` entries from a semantic-link dataframe."""

    if df is None or not hasattr(df, "columns"):
        return []
    columns = list(df.columns)
    id_column = next((c for c in id_names if c in columns), None)
    name_column = next((c for c in name_names if c in columns), None)
    if id_column is None or name_column is None:
        return []
    return [
        {"id": str(row[id_column]), "name": str(row[name_column])}
        for _, row in df.iterrows()
        if str(row[id_column])
    ]


def _picker_sorted(items: List[Dict[str, str]]) -> List[Dict[str, str]]:
    return sorted(items, key=lambda item: item["name"].lower())


def _picker_fallback(
    item_id: Optional[str], item_name: Optional[str]
) -> List[Dict[str, str]]:
    """The single current item, so a failed lookup still yields a usable picker."""

    if not item_id:
        return []
    return [{"id": str(item_id), "name": str(item_name or item_id)}]


def list_picker_workspaces(
    fallback_id: Optional[str] = None,
    fallback_name: Optional[str] = None,
) -> List[Dict[str, str]]:
    """
    Returns the workspaces to offer in an interactive tool's workspace picker.

    Queries the Fabric REST API first and also consults semantic link's
    ``list_workspaces`` when that fails or returns at most one workspace. When
    neither is available, ``fallback_id`` (usually the workspace the tool was
    opened against) is returned on its own so the picker is never empty.

    Parameters
    ----------
    fallback_id : str, default=None
        Workspace ID to return when the workspaces cannot be listed.
    fallback_name : str, default=None
        Display name paired with ``fallback_id``.

    Returns
    -------
    List[Dict[str, str]]
        A list of ``{"id": ..., "name": ...}`` dicts sorted by name.
    """

    rows, _ = _list_picker_workspaces_checked(fallback_id, fallback_name)
    return rows


def _list_picker_workspaces_checked(
    fallback_id: Optional[str] = None,
    fallback_name: Optional[str] = None,
) -> Tuple[List[Dict[str, str]], str]:
    """``list_picker_workspaces`` plus why the workspaces couldn't be listed
    ("" when they could), so a tool can report it rather than silently
    offering only the fallback workspace."""

    errors: List[str] = []
    rows: List[Dict[str, str]] = []
    try:
        rows = _picker_items_from_api("/v1/workspaces")
    except Exception as e:
        errors.append(f"Fabric REST API: {e}")
    # A single workspace usually means the REST call ran with a restricted
    # identity, so semantic link's list_workspaces is consulted as well.
    if len(rows) <= 1:
        try:
            import sempy.fabric as fabric

            listed = _picker_items_from_df(
                fabric.list_workspaces(), ["Id", "ID"], ["Name"]
            )
            # Merge by ID: the two sources can return different workspaces.
            seen = {row["id"].lower() for row in rows}
            for row in listed:
                if row["id"].lower() not in seen:
                    seen.add(row["id"].lower())
                    rows.append(row)
        except Exception as e:
            errors.append(f"list_workspaces: {e}")
    if not rows:
        return (
            _picker_fallback(fallback_id, fallback_name),
            "; ".join(errors) or "No workspaces were returned.",
        )
    return _picker_sorted(rows), ""


def list_picker_datasets(
    workspace_id: Optional[str],
    fallback_id: Optional[str] = None,
    fallback_name: Optional[str] = None,
) -> List[Dict[str, str]]:
    """
    Returns the semantic models to offer in an interactive tool's model picker.

    Queries the Fabric REST API first and falls back to semantic link.

    Parameters
    ----------
    workspace_id : str
        The workspace whose semantic models are listed.
    fallback_id : str, default=None
        Semantic model ID to return when the models cannot be listed.
    fallback_name : str, default=None
        Display name paired with ``fallback_id``.

    Returns
    -------
    List[Dict[str, str]]
        A list of ``{"id": ..., "name": ...}`` dicts sorted by name.
    """

    if not workspace_id:
        return []
    rows: List[Dict[str, str]] = []
    try:
        rows = _picker_items_from_api(f"/v1/workspaces/{workspace_id}/semanticModels")
    except Exception:
        rows = []
    if not rows:
        try:
            import sempy.fabric as fabric

            rows = _picker_items_from_df(
                fabric.list_datasets(workspace=workspace_id, mode="rest"),
                ["Dataset Id", "Dataset ID", "Id"],
                ["Dataset Name", "Name"],
            )
        except Exception:
            rows = []
    if not rows:
        return _picker_fallback(fallback_id, fallback_name)
    return _picker_sorted(rows)


def list_picker_lakehouses(
    workspace_id: Optional[str],
) -> List[Dict[str, str]]:
    """
    Returns the lakehouses to offer in an interactive tool's lakehouse picker.

    Queries the Fabric REST API first and falls back to semantic link.

    Parameters
    ----------
    workspace_id : str
        The workspace whose lakehouses are listed.

    Returns
    -------
    List[Dict[str, str]]
        A list of ``{"id": ..., "name": ...}`` dicts sorted by name.
    """

    if not workspace_id:
        return []
    rows: List[Dict[str, str]] = []
    try:
        rows = _picker_items_from_api(f"/v1/workspaces/{workspace_id}/lakehouses")
    except Exception:
        rows = []
    if not rows:
        try:
            from sempy_labs._list_functions import list_lakehouses

            rows = _picker_items_from_df(
                list_lakehouses(workspace=workspace_id),
                ["Lakehouse ID", "Lakehouse Id", "Id"],
                ["Lakehouse Name", "Name"],
            )
        except Exception:
            rows = []
    return _picker_sorted(rows)


def list_picker_warehouses(
    workspace_id: Optional[str],
) -> List[Dict[str, str]]:
    """
    Returns the warehouses to offer in an interactive tool's warehouse picker.

    Parameters
    ----------
    workspace_id : str
        The workspace whose warehouses are listed.

    Returns
    -------
    List[Dict[str, str]]
        A list of ``{"id": ..., "name": ...}`` dicts sorted by name.
    """

    if not workspace_id:
        return []
    try:
        rows = _picker_items_from_api(f"/v1/workspaces/{workspace_id}/warehouses")
    except Exception:
        rows = []
    return _picker_sorted(rows)


# ---------------------------------------------------------------------------
# Reusable header (title + dataset/workspace subtitle + theme toggle)
# ---------------------------------------------------------------------------
HEADER_CSS: str = """\
.sl-header {
    display: flex;
    align-items: center;
    gap: 12px;
    flex-wrap: wrap;
    width: 100%;
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Display",
        "SF Pro Text", "Helvetica Neue", Helvetica, Arial, sans-serif;
    color: var(--ui-text);
}
.sl-header * { box-sizing: border-box; }
.sl-head-spacer { flex: 1 1 auto; }
.sl-title-icon {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 34px;
    height: 34px;
    border-radius: 9px;
    background: var(--ui-accent-soft);
    color: var(--ui-accent);
    flex-shrink: 0;
}
.sl-title-icon svg { display: block; width: 19px; height: 19px; }
.sl-titlewrap {
    display: flex;
    flex-direction: column;
    min-width: 0;
}
.sl-title-row {
    display: flex;
    align-items: center;
    gap: 8px;
    min-width: 0;
}
.sl-title {
    font-size: 22px;
    font-weight: 600;
    letter-spacing: -0.01em;
    line-height: 1.15;
    color: var(--ui-text);
}
.sl-subtitle {
    font-size: 12.5px;
    color: var(--ui-text-secondary);
    margin-top: 3px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    max-width: 540px;
    font-weight: 400;
}
.sl-subtitle .sl-sep { color: var(--ui-text-tertiary); margin: 0 6px; }
.sl-subtitle b { color: var(--ui-text); font-weight: 500; }
.sl-theme-btn {
    appearance: none;
    -webkit-appearance: none;
    border: 1px solid var(--ui-border-strong);
    background: var(--ui-surface);
    color: var(--ui-text);
    width: 32px;
    height: 32px;
    padding: 0;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    border-radius: 50%;
    font-size: 18px;
    line-height: 1;
    cursor: pointer;
    transition: background 120ms ease, border-color 120ms ease,
        transform 80ms ease;
    font-family: inherit;
    flex-shrink: 0;
}
.sl-theme-btn:hover {
    background: var(--ui-surface-2);
    border-color: var(--ui-text-tertiary);
}
.sl-theme-btn:active { transform: scale(0.95); }
.sl-theme-btn:disabled { opacity: 0.5; cursor: not-allowed; }
.sl-theme-btn svg { display: block; width: 18px; height: 18px; }
.sl-change-btn {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 32px;
    height: 32px;
    padding: 0;
    flex: 0 0 auto;
    border-radius: 8px;
    border: 1px solid var(--ui-border-strong);
    background: var(--ui-surface);
    color: var(--ui-text);
    cursor: pointer;
    font-family: inherit;
    transition: border-color 120ms ease, color 120ms ease,
        background 120ms ease, transform 80ms ease;
}
.sl-change-btn svg { display: block; width: 18px; height: 18px; }
.sl-change-btn:hover { border-color: var(--ui-accent); color: var(--ui-accent); }
.sl-change-btn:active { transform: scale(0.95); }
.sl-change-btn:disabled { opacity: 0.5; cursor: not-allowed; }
.sl-reload-btn {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex: 0 0 auto;
    width: 32px;
    height: 32px;
    padding: 0;
    border: 1px solid var(--ui-border-strong);
    border-radius: 50%;
    background: var(--ui-surface);
    color: var(--ui-text);
    font: inherit;
    cursor: pointer;
    transition: border-color 120ms ease, background 120ms ease,
        transform 80ms ease;
}
.sl-reload-btn svg { display: block; width: 14px; height: 14px; }
.sl-reload-btn:hover:not(:disabled) {
    border-color: var(--ui-text-tertiary);
    background: var(--ui-surface-2);
}
.sl-reload-btn:active:not(:disabled) { transform: scale(0.95); }
.sl-reload-btn:disabled { opacity: 0.5; cursor: not-allowed; }
/* Add sl-spinning while a reload is in flight. */
.sl-reload-btn.sl-spinning svg { animation: sl-spin 0.8s linear infinite; }
@keyframes sl-spin { to { transform: rotate(360deg); } }
.sl-info-btn {
    appearance: none;
    -webkit-appearance: none;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex: 0 0 auto;
    width: 32px;
    height: 32px;
    padding: 0;
    border: 1px solid var(--ui-border-strong);
    border-radius: 50%;
    background: var(--ui-surface);
    color: var(--ui-text);
    font: inherit;
    cursor: pointer;
    transition: background 120ms ease, border-color 120ms ease,
        color 120ms ease, transform 80ms ease;
}
.sl-info-btn svg { display: block; width: 18px; height: 18px; }
.sl-info-btn:hover { border-color: var(--ui-accent); color: var(--ui-accent); }
.sl-info-btn:active { transform: scale(0.95); }
.sl-font-btn {
    appearance: none;
    -webkit-appearance: none;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex: 0 0 auto;
    width: 32px;
    height: 32px;
    padding: 0;
    border: 1px solid var(--ui-border-strong);
    border-radius: 50%;
    background: var(--ui-surface);
    color: var(--ui-text);
    font: inherit;
    cursor: pointer;
    transition: background 120ms ease, border-color 120ms ease,
        color 120ms ease, transform 80ms ease;
}
.sl-font-btn svg { display: block; width: 18px; height: 18px; }
.sl-font-btn:hover { border-color: var(--ui-accent); color: var(--ui-accent); }
.sl-font-btn:active { transform: scale(0.95); }
"""


# ---------------------------------------------------------------------------
# Reusable button press feedback
# ---------------------------------------------------------------------------
BUTTON_PRESS_CSS: str = """\
button:not(:disabled),
[role="button"]:not([aria-disabled="true"]) {
    transform-origin: center;
    -webkit-tap-highlight-color: transparent;
}
button:not(:disabled):active,
[role="button"]:not([aria-disabled="true"]):active {
    transform: scale(0.96);
    filter: brightness(0.9);
}
"""


def _scope_css(root_selector: str, css: str) -> str:
    """Prefix every top-level rule in ``css`` with ``root_selector``.

    Used to raise selector specificity so the widget's styles win against
    notebook host styles.
    """
    import re

    def _prefix(match: "re.Match[str]") -> str:
        selectors = match.group(1)
        scoped = ", ".join(f"{root_selector} {s.strip()}" for s in selectors.split(","))
        return f"{scoped} {{"

    return re.sub(r"([^{}]+)\{", _prefix, css)


def scoped_header_css(root_selector: str) -> str:
    """Return :data:`HEADER_CSS` with every rule prefixed by ``root_selector``.

    This raises the specificity of the header rules so they win against
    notebook host styles (e.g. Jupyter's ``.jp-RenderedHTMLCommon button``
    rules that would otherwise override layout, border-radius, and colors
    on the theme toggle button).

    Parameters
    ----------
    root_selector : str
        A CSS selector for the widget's root container, e.g.
        ``".vpx-abc123"``. Each top-level rule in :data:`HEADER_CSS` is
        rewritten as ``{root_selector} <original-selector> { ... }``.

    Returns
    -------
    str
        The scoped CSS as a single string.
    """
    return _scope_css(root_selector, HEADER_CSS)


def scoped_button_press_css(root_selector: str) -> str:
    """Return immediate press-feedback styles scoped to a widget root.

    Every interactive Semantic Link Labs tool should include this CSS so a
    pointer or keyboard press is acknowledged before any slower JavaScript or
    Python action completes. The rules cover enabled native buttons and custom
    controls with ``role="button"``; disabled controls are intentionally
    excluded. Scoping prevents the styles from leaking into the notebook host
    or neighboring widget instances.

    Parameters
    ----------
    root_selector : str
        A CSS selector for the widget's root container, e.g.
        ``".slls-rm"`` or ``".vpx-abc123"``.

    Returns
    -------
    str
        :data:`BUTTON_PRESS_CSS` with every rule prefixed by
        ``root_selector``.
    """
    return _scope_css(root_selector, BUTTON_PRESS_CSS)


def _escape_html(value: str) -> str:
    return (
        str(value)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
        .replace("'", "&#39;")
    )


def render_header_html(
    title: str,
    dataset_name: Optional[str] = None,
    workspace_name: Optional[str] = None,
    theme_btn_id: Optional[str] = None,
    dark_mode: bool = False,
    fullscreen_btn_id: Optional[str] = None,
    picker_btn_id: Optional[str] = None,
    title_icon: Optional[str] = None,
    extra_buttons: Optional[List[Dict[str, str]]] = None,
    info_btn_id: Optional[str] = None,
) -> str:
    """Render the standard widget header as HTML.

    Parameters
    ----------
    title : str
        The header title (e.g. ``"Vertipaq Analyzer"``).
    dataset_name : str, default=None
        Optional dataset/semantic model name shown in the subtitle.
    workspace_name : str, default=None
        Optional workspace name shown in the subtitle.
    theme_btn_id : str, default=None
        If provided, includes a light/dark theme toggle button with this
        DOM id. Pair with :func:`theme_toggle_script` to wire up behavior.
        The theme button is always rendered as the rightmost control.
    dark_mode : bool, default=False
        Controls the initial icon shown on the theme toggle button.
    fullscreen_btn_id : str, default=None
        If provided, includes a full-screen toggle button with this DOM id
        (placed immediately before the theme toggle). Pair with
        :func:`fullscreen_toggle_script` to wire up behavior.
    picker_btn_id : str, default=None
        If provided, includes a small "change" (swap) button with this DOM id
        in the title area. Used to reveal/toggle an interactive picker.
        If provided, includes a full-screen toggle button with this DOM id,
        placed immediately to the left of the theme toggle button. Pair with
        :func:`fullscreen_toggle_script` to wire up behavior.
    title_icon : str, default=None
        Optional SVG markup (e.g. an entry from :data:`ICONS`) rendered in an
        accent-colored badge to the left of the title.
    extra_buttons : list[dict[str, str]], default=None
        Optional extra icon buttons rendered immediately to the right of the
        title. Each dict accepts ``id``, ``icon`` (SVG markup), ``title``, an
        optional ``cls`` appended to the button's classes and an optional
        ``base`` class (defaults to ``"sl-theme-btn"``; use
        ``"sl-change-btn"`` for a change model/workspace control).
    info_btn_id : str, default=None
        If provided, includes the tool's info button (see :func:`tool_info`)
        with this DOM id, placed before the full-screen and theme buttons.
        Pair with :func:`tool_info_script` to wire up behavior. Every tool
        must have one. The text-size button (see :data:`FONT_SIZE_JS`) is
        rendered alongside it, immediately before it, and is wired by the same
        script.

    Returns
    -------
    str
        The header HTML fragment. The caller is responsible for including
        :data:`HEADER_CSS` (or otherwise providing the referenced CSS
        custom properties) on the page.
    """
    parts = ['<div class="sl-header">']
    if title_icon:
        parts.append(f'<span class="sl-title-icon">{title_icon}</span>')
    parts.append('<div class="sl-titlewrap">')
    parts.append('<div class="sl-title-row">')
    parts.append(f'<div class="sl-title">{_escape_html(title)}</div>')

    if picker_btn_id:
        parts.append(
            f'<button type="button" class="sl-change-btn" id="{picker_btn_id}" '
            f'title="Change table / workspace" aria-label="Change table / workspace">{ICONS["swap"]}</button>'
        )

    parts.append("</div>")  # title row

    if dataset_name or workspace_name:
        ds = _escape_html(dataset_name) if dataset_name else ""
        ws = _escape_html(workspace_name) if workspace_name else ""
        if ds and ws:
            sub = f"<b>{ds}</b><span class='sl-sep'>·</span>{ws}"
        else:
            sub = f"<b>{ds}</b>" if ds else ws
        parts.append(f'<div class="sl-subtitle">{sub}</div>')

    parts.append("</div>")  # titlewrap

    for btn in extra_buttons or []:
        base = btn.get("base", "sl-theme-btn")
        cls = f"{base} {btn.get('cls', '')}".strip()
        label = btn.get("title", "")
        parts.append(
            f'<button type="button" class="{cls}" id="{btn.get("id", "")}" '
            f'title="{label}" aria-label="{label}">{btn.get("icon", "")}</button>'
        )

    # Pushes the info / full-screen / theme buttons to the right edge.
    parts.append('<div class="sl-head-spacer"></div>')

    if info_btn_id:
        parts.append(font_size_button_html())
        parts.append(
            f'<button type="button" class="sl-info-btn" id="{info_btn_id}" '
            f'title="About this tool" aria-label="About this tool">'
            f'{ICONS["info"]}</button>'
        )

    if fullscreen_btn_id:
        fs_icon = ICONS["fullscreen"]
        parts.append(
            f'<button type="button" class="sl-theme-btn" id="{fullscreen_btn_id}" '
            f'title="Toggle full screen" aria-label="Toggle full screen">'
            f"{fs_icon}</button>"
        )

    # The theme button is appended last so it is always the rightmost control.
    if theme_btn_id:
        icon = ICONS["sun"] if dark_mode else ICONS["moon"]
        label = "Switch to light mode" if dark_mode else "Switch to dark mode"
        parts.append(
            f'<button type="button" class="sl-theme-btn" id="{theme_btn_id}" '
            f'title="{label}" aria-label="{label}">{icon}</button>'
        )

    parts.append("</div>")
    return "".join(parts)


def theme_toggle_script(
    btn_id: str,
    root_selector: str,
    dark_class: str = "sl-dark",
) -> str:
    """Return a small JS snippet that wires a theme toggle button.

    Clicking the button toggles ``dark_class`` on the element matched by
    ``root_selector`` and swaps the button icon between sun and moon.

    Parameters
    ----------
    btn_id : str
        The DOM id of the theme toggle button.
    root_selector : str
        A CSS selector for the root element whose ``dark_class`` should be
        toggled (e.g. ``".vpx-abc123"``).
    dark_class : str, default="sl-dark"
        The CSS class that activates the dark theme on the root element.

    Returns
    -------
    str
        A ``<script>`` block ready to be inserted into the rendered HTML.
    """
    sun = ICONS["sun"].replace("`", "\\`")
    moon = ICONS["moon"].replace("`", "\\`")
    return f"""
<script>
(function() {{
    var btn = document.getElementById({btn_id!r});
    if (!btn) return;
    var root = document.querySelector({root_selector!r});
    if (!root) return;
    var SUN = `{sun}`;
    var MOON = `{moon}`;
    function render() {{
        var isDark = root.classList.contains({dark_class!r});
        btn.innerHTML = isDark ? SUN : MOON;
        var label = isDark ? 'Switch to light mode' : 'Switch to dark mode';
        btn.title = label;
        btn.setAttribute('aria-label', label);
    }}
    btn.addEventListener('click', function() {{
        root.classList.toggle({dark_class!r});
        render();
    }});
    render();
}})();
</script>
"""


def fullscreen_toggle_script(
    btn_id: str,
    root_selector: str,
    fs_class: str = "sl-fs",
) -> str:
    """Return a small JS snippet that wires a full-screen toggle button.

    Clicking the button requests the native Fullscreen API on the widget root
    (so it truly fills the screen where the host permits it) and toggles
    ``fs_class`` on the root as a CSS-overlay fallback for hosts that reject the
    native request.

    The overlay class and a sized placeholder are applied first, and the native
    Fullscreen request is issued immediately afterwards within the same click
    handler. Requesting native fullscreen *before* mutating the DOM causes
    Chromium to abort the just-issued request (it then silently falls back to
    the iframe-bound CSS overlay), so the mutate-then-request ordering — which
    matches the working anywidget tools — is used instead. The widget is never
    re-parented (moving it across the DOM does disturb the user activation the
    Fullscreen API requires). A sized placeholder is inserted to reserve the
    widget's original footprint so an auto-height output iframe (VS Code /
    Fabric) does not collapse — which would otherwise clip the overlay fallback
    and make the UI appear to vanish.

    The button icon swaps between the enter/exit glyphs and pressing
    ``Escape`` exits.

    Parameters
    ----------
    btn_id : str
        The DOM id of the full-screen toggle button.
    root_selector : str
        A CSS selector for the root element to expand (e.g. ``".vpx-abc123"``).
    fs_class : str, default="sl-fs"
        The CSS class that activates the full-screen overlay on the root
        element. The caller must define what this class does in its own CSS
        (typically ``position: fixed; inset: 0``).

    Returns
    -------
    str
        A ``<script>`` block ready to be inserted into the rendered HTML.
    """
    fs = ICONS["fullscreen"].replace("`", "\\`")
    fsx = ICONS["fullscreen_exit"].replace("`", "\\`")
    return f"""
<script>
(function() {{
    var btn = document.getElementById({btn_id!r});
    if (!btn) return;
    var root = document.querySelector({root_selector!r});
    if (!root) return;
    var FS = `{fs}`;
    var FSX = `{fsx}`;
    var placeholder = null;
    function isOn() {{ return root.classList.contains({fs_class!r}); }}
    function render() {{
        btn.innerHTML = isOn() ? FSX : FS;
        var label = isOn() ? 'Exit full screen' : 'Toggle full screen';
        btn.title = label;
        btn.setAttribute('aria-label', label);
    }}
    function setFs(on) {{
        if (on === isOn()) return;
        if (on) {{
            // Reserve the widget's original footprint with a sized placeholder
            // so an auto-height output (VS Code / Fabric render static HTML in
            // an auto-sizing iframe) does not collapse to zero height when the
            // widget leaves normal flow — which would clip the overlay and make
            // the UI vanish. The widget is NOT re-parented: moving it in the
            // DOM disturbs the user activation that the native Fullscreen API
            // requires, which prevented true fullscreen.
            var rect = root.getBoundingClientRect();
            placeholder = document.createElement('div');
            placeholder.setAttribute('aria-hidden', 'true');
            placeholder.style.height = rect.height + 'px';
            placeholder.style.width = '100%';
            if (root.parentNode) root.parentNode.insertBefore(placeholder, root.nextSibling);
            root.classList.add({fs_class!r});
        }} else {{
            root.classList.remove({fs_class!r});
            if (placeholder && placeholder.parentNode) {{
                placeholder.parentNode.removeChild(placeholder);
            }}
            placeholder = null;
        }}
        render();
    }}
    function requestNative() {{
        // Request true (native) fullscreen within the click gesture so the
        // browser honors the user activation. This is called AFTER the overlay
        // class + placeholder have been applied (see the click handler): the
        // working anywidget tools (perspective_editor, lineage_view) also
        // mutate the DOM first and then request, whereas requesting *before*
        // the mutation causes Chromium to abort the just-issued request and
        // silently fall back to the (iframe-bound) CSS overlay. Notebook output
        // frames generally carry allow="fullscreen"; when the request is
        // rejected the CSS overlay applied by setFs() is the guaranteed
        // fallback.
        var req = root.requestFullscreen || root.webkitRequestFullscreen
            || root.mozRequestFullScreen || root.msRequestFullscreen;
        if (req) {{
            try {{ var pr = req.call(root); if (pr && pr.catch) pr.catch(function() {{}}); }}
            catch (e) {{ /* native fullscreen unavailable; overlay covers it */ }}
        }}
    }}
    function exitNative() {{
        var ex = document.exitFullscreen || document.webkitExitFullscreen
            || document.mozCancelFullScreen || document.msExitFullscreen;
        if (ex && (document.fullscreenElement || document.webkitFullscreenElement)) {{
            try {{ var pe = ex.call(document); if (pe && pe.catch) pe.catch(function() {{}}); }}
            catch (e) {{}}
        }}
    }}
    btn.addEventListener('click', function() {{
        if (isOn()) {{ setFs(false); exitNative(); }}
        else {{ setFs(true); requestNative(); }}
    }});
    // If the user leaves native fullscreen (Esc / F11), drop the overlay too.
    function onFsChange() {{
        var nativeOn = !!(document.fullscreenElement || document.webkitFullscreenElement);
        if (!nativeOn && isOn()) setFs(false);
    }}
    document.addEventListener('fullscreenchange', onFsChange);
    document.addEventListener('webkitfullscreenchange', onFsChange);
    document.addEventListener('keydown', function(e) {{ if (e.key === 'Escape' && isOn()) {{ exitNative(); setFs(false); }} }});
    render();
}})();
</script>
"""


# ---------------------------------------------------------------------------
# Full-screen toggle (expand a widget to fill the screen)
# ---------------------------------------------------------------------------
# Shared JavaScript body that wires a full-screen toggle button. It assumes
# the following identifiers are already in scope wherever it is embedded:
#   - ``root``            : the widget's root DOM element (the element that
#                           goes full screen).
#   - ``btn``             : the toggle <button> element.
#   - ``fullscreenClass`` : CSS class applied to ``root`` for the CSS-overlay
#                           fallback (see :func:`fullscreen_css`).
#   - ``enterSvg`` / ``exitSvg`` : button icon markup for the two states.
#
# This is a faithful port of the full-screen toggle in
# ``sempy_labs.semantic_model._test_dax.test`` — the reference implementation
# that behaves correctly across hosts. It uses the native Fullscreen API when
# available (and allowed by the host), otherwise falls back to a fixed-position
# CSS overlay (toggled via ``fullscreenClass``) that fills the viewport. For
# this to deliver real, edge-to-edge full screen, the widget must render in the
# notebook output *webview's* light DOM (i.e. as an ``anywidget`` or via
# :func:`display_html_widget`) rather than the nested, sandboxed ``srcdoc``
# iframe used for raw ``display(HTML)`` output — the webview permits the
# Fullscreen API, the sandbox iframe does not.
_FULLSCREEN_BODY: str = r"""
    // root may be a function, resolved on each use, for widgets whose
    // full-screen element is not in place yet when the button is wired.
    function getRoot() {
        return typeof root === "function" ? root() : root;
    }
    var cssFullscreen = false;
    function isFullscreen() {
        return cssFullscreen || document.fullscreenElement === getRoot();
    }
    function renderFullscreenBtn() {
        var on = isFullscreen();
        btn.innerHTML = on ? exitSvg : enterSvg;
        var label = on ? "Exit full screen" : "Full screen";
        btn.title = label;
        btn.setAttribute("aria-label", label);
        btn.setAttribute("aria-pressed", on ? "true" : "false");
        getRoot().classList.toggle(fullscreenClass, cssFullscreen);
    }
    function enterFullscreen() {
        cssFullscreen = true;
        renderFullscreenBtn();
        var target = getRoot();
        if (target.requestFullscreen) {
            try {
                var request = target.requestFullscreen();
                if (request && typeof request.then === "function") {
                    request.then(function () {
                        cssFullscreen = false;
                        renderFullscreenBtn();
                    }).catch(function () {});
                }
            } catch (error) {
                // The CSS fallback is already active.
            }
        }
    }
    function exitFullscreen() {
        if (document.fullscreenElement === getRoot() && document.exitFullscreen) {
            document.exitFullscreen().catch(function () {});
        }
        cssFullscreen = false;
        renderFullscreenBtn();
    }
    btn.addEventListener("click", function () {
        if (isFullscreen()) { exitFullscreen(); } else { enterFullscreen(); }
    });
    document.addEventListener("fullscreenchange", renderFullscreenBtn);
    renderFullscreenBtn();
"""


def fullscreen_css(
    root_selector: str,
    fullscreen_class: str,
    container_selector: Optional[str] = None,
    bg_var: str = "var(--ui-bg)",
) -> str:
    """Return the CSS that powers the full-screen state of a widget.

    The rules cover both full-screen mechanisms used by
    :data:`_FULLSCREEN_BODY` / :func:`fullscreen_toggle_script`: the native
    ``:fullscreen`` pseudo-class and the ``fullscreen_class`` CSS-overlay
    fallback (applied to ``root_selector``).

    Parameters
    ----------
    root_selector : str
        A CSS selector for the widget's root element (the element that goes
        full screen), e.g. ``".vpx-abc123"`` or ``".slls-pe"``.
    fullscreen_class : str
        The CSS class toggled on the root for the overlay fallback, e.g.
        ``"vpx-fullscreen"``.
    container_selector : str, default=None
        Optional selector (relative to the root) for an inner container that
        holds the visible "card" styling (border, radius, shadow). When the
        widget draws that styling on the root itself, leave this as ``None``.
    bg_var : str, default="var(--ui-bg)"
        The CSS background value to paint behind the widget while full screen.

    Returns
    -------
    str
        The CSS as a single string.
    """
    fs = f"{root_selector}.{fullscreen_class}"
    container_reset = (
        "border: none; border-radius: 0; box-shadow: none; min-height: 100vh;"
    )
    base = (
        "position: fixed; inset: 0; z-index: 99999; max-width: none; "
        f"margin: 0; background: {bg_var}; overflow: auto;"
    )
    parts: list = []
    if container_selector:
        parts.append(f"{fs} {{ {base} padding: 0; }}")
        parts.append(f"{fs} {container_selector} {{ {container_reset} }}")
        parts.append(
            f"{root_selector}:fullscreen {{ overflow: auto; background: {bg_var}; }}"
        )
        parts.append(
            f"{root_selector}:fullscreen {container_selector} {{ {container_reset} }}"
        )
    else:
        parts.append(f"{fs} {{ {base} {container_reset} }}")
        parts.append(f"{root_selector}:fullscreen {{ {base} {container_reset} }}")
    return "\n".join(parts)


def fullscreen_setup_js(func_name: str = "sllsSetupFullscreen") -> str:
    """Return a JS function definition that wires a full-screen toggle button.

    Intended for ``anywidget``-style widgets that build their DOM in
    JavaScript. Embed the returned source once at the top of the widget's
    ESM module, then call ``func_name(root, btn, fullscreenClass, enterSvg,
    exitSvg)`` after creating the toggle button. ``root`` may also be a
    function returning the element, resolved on every toggle, for widgets
    whose full-screen element is not attached yet when the button is wired.

    Parameters
    ----------
    func_name : str, default="sllsSetupFullscreen"
        The name of the generated JS function.

    Returns
    -------
    str
        The JS function definition (no ``<script>`` wrapper).
    """
    return (
        f"function {func_name}(root, btn, fullscreenClass, enterSvg, exitSvg) {{"
        + _FULLSCREEN_BODY
        + "}\n"
    )


def fullscreen_toggle_script(
    btn_id: str,
    root_selector: str,
    fullscreen_class: str,
) -> str:
    """Return a ``<script>`` block that wires a full-screen toggle button.

    Intended for static-HTML widgets (the *Vertipaq* style). The button — see
    :func:`render_header_html`'s ``fullscreen_btn_id`` parameter — toggles the
    widget between its normal size and a full-screen view.

    Parameters
    ----------
    btn_id : str
        The DOM id of the full-screen toggle button.
    root_selector : str
        A CSS selector for the root element that should go full screen
        (e.g. ``".vpx-abc123"``).
    fullscreen_class : str
        The CSS class toggled on the root for the overlay fallback (must match
        the class passed to :func:`fullscreen_css`).

    Returns
    -------
    str
        A ``<script>`` block ready to be inserted into the rendered HTML.
    """
    enter = ICONS["fullscreen"].replace("`", "\\`")
    exit_ = ICONS["fullscreen_exit"].replace("`", "\\`")
    return (
        "\n<script>\n(function() {\n"
        f"    var btn = document.getElementById({btn_id!r});\n"
        "    if (!btn) return;\n"
        f"    var root = document.querySelector({root_selector!r});\n"
        "    if (!root) return;\n"
        f"    var fullscreenClass = {fullscreen_class!r};\n"
        f"    var enterSvg = `{enter}`;\n"
        f"    var exitSvg = `{exit_}`;\n" + _FULLSCREEN_BODY + "\n})();\n</script>\n"
    )


# ---------------------------------------------------------------------------
# Rendering a self-contained HTML string as an anywidget
# ---------------------------------------------------------------------------
# ESM for a minimal anywidget that hosts a pre-built HTML string (styles +
# markup + <script> blocks). It injects the HTML into the widget's light DOM
# (which, in notebook hosts like VS Code, lives in the output *webview* rather
# than the nested, sandboxed ``srcdoc`` iframe used for raw ``display(HTML)``
# output). That matters for the full-screen toggle: the webview permits the
# native Fullscreen API, so ``root.requestFullscreen()`` succeeds and the tool
# expands edge-to-edge — exactly like the other anywidget-based tools — instead
# of being blocked and collapsing inside a content-sized sandbox iframe.
#
# Scripts injected via ``innerHTML`` do not execute, so each ``<script>`` is
# re-created as a fresh element (after the markup is attached to the document)
# so the browser runs it and its DOM lookups resolve.
_HTML_WIDGET_ESM: str = r"""
function render({ model, el }) {
    var html = model.get("html") || "";
    var holder = document.createElement("div");
    holder.innerHTML = html;
    el.appendChild(holder);
    var scripts = holder.querySelectorAll("script");
    for (var i = 0; i < scripts.length; i++) {
        var old = scripts[i];
        var s = document.createElement("script");
        for (var j = 0; j < old.attributes.length; j++) {
            s.setAttribute(old.attributes[j].name, old.attributes[j].value);
        }
        s.textContent = old.textContent;
        old.parentNode.replaceChild(s, old);
    }
}
export default { render };
"""


def display_html_widget(html: str, fallback: bool = True) -> None:
    """Display a self-contained HTML string via a lightweight anywidget.

    The HTML (styles + markup + inline ``<script>`` blocks) is rendered into the
    notebook output **webview's light DOM** instead of the nested, sandboxed
    ``srcdoc`` iframe that hosts raw ``IPython.display.HTML`` output. This gives
    script-driven widgets — e.g. the *Vertipaq* analyzer — the same full-screen
    behavior as the other anywidget-based tools (the native Fullscreen API is
    permitted in the webview but blocked in the sandbox iframe).

    Parameters
    ----------
    html : str
        A complete HTML fragment: any ``<style>``, the markup, and the inline
        ``<script>`` blocks that drive it. Scripts are re-executed after the
        markup is attached so their DOM lookups resolve.
    fallback : bool, default=True
        When ``True`` and the ``anywidget`` package is not installed, fall back
        to ``IPython.display.display(HTML(html))``. When ``False``, raise
        ``ImportError`` instead.
    """
    from IPython.display import display

    html = scale_font_sizes(html)
    try:
        import anywidget
        import traitlets
    except ImportError:
        if fallback:
            from IPython.display import HTML

            display(HTML(html))
            return
        raise

    class _HtmlWidget(anywidget.AnyWidget):
        _esm = _HTML_WIDGET_ESM
        html = traitlets.Unicode("").tag(sync=True)

    display_widget(_HtmlWidget(html=html))


# ---------------------------------------------------------------------------
# "Powered by Semantic Link Labs" attribution
# ---------------------------------------------------------------------------
ATTRIBUTION_CSS: str = """\
.sl-attribution {
    margin-top: 14px;
    margin-bottom: 8px;
    padding-right: 8px;
    text-align: right;
    font-size: 11.5px;
    line-height: 1.5;
    color: var(--ui-text-tertiary);
}
.sl-attribution a {
    color: var(--ui-text-tertiary);
    text-decoration: none;
    transition: color 120ms ease;
}
.sl-attribution a:hover {
    color: var(--ui-accent);
    text-decoration: none;
}
"""


def scoped_attribution_css(root_selector: str) -> str:
    """Return :data:`ATTRIBUTION_CSS` with every rule prefixed by ``root_selector``.

    Parameters
    ----------
    root_selector : str
        A CSS selector for the widget's root container.

    Returns
    -------
    str
        The scoped CSS as a single string.
    """
    return _scope_css(root_selector, ATTRIBUTION_CSS)


def render_attribution_html(
    extra_links: Optional[Sequence[Tuple[str, str]]] = None,
) -> str:
    """Render the standard "Powered by Semantic Link Labs" attribution.

    The rendered link uses the tertiary text color by default and animates
    to the accent color on hover (see :data:`ATTRIBUTION_CSS`).

    Parameters
    ----------
    extra_links : Sequence[tuple[str, str]], default=None
        Optional additional ``(label, url)`` pairs to append after the
        Semantic Link Labs link, separated by bullets (e.g.
        ``[("Vertipaq Analyzer", "https://www.sqlbi.com/tools/vertipaq-analyzer/")]``).

    Returns
    -------
    str
        The attribution HTML fragment. The caller is responsible for
        including :data:`ATTRIBUTION_CSS` (or a scoped variant) on the
        page.
    """
    parts = [
        'Powered by <a href="https://github.com/microsoft/semantic-link-labs" '
        'target="_blank" rel="noopener noreferrer">Semantic Link Labs</a>'
    ]
    if extra_links:
        for label, url in extra_links:
            parts.append(
                f'<a href="{_escape_html(url)}" target="_blank" '
                f'rel="noopener noreferrer">{_escape_html(label)}</a>'
            )
    body = " &bull; ".join(parts)
    return f'<div class="sl-attribution">{body}</div>'


# ---------------------------------------------------------------------------
# Text size (regular / larger)
# ---------------------------------------------------------------------------
# Every interactive tool has a text-size header button (ICONS["text_size"], the
# ``sl-font-btn`` header control) switching between the regular text size and
# a slightly larger one. The choice is shared by every tool on the page and
# kept across sessions (localStorage).
#
# The larger size sets ``--ui-font-scale`` on the tool's root, and every
# ``font-size: <n>px`` (and ``font: ... <n>px``) in a tool's CSS and JS is
# rewritten to ``calc(<n>px * var(--ui-font-scale, 1))`` by
# :func:`scale_font_sizes`. :func:`display_widget` and
# :func:`display_html_widget` apply it, so tools declare plain px sizes.
FONT_SCALE_LARGE: float = 1.125

_FONT_SIZE_RE = re.compile(r"(font-size\s*:\s*)(\d*\.?\d+)px")
_FONT_SHORTHAND_RE = re.compile(
    r"(\bfont\s*:\s*(?:(?:normal|italic|oblique|small-caps|bold|bolder|lighter|\d{3})\s+)*)"
    r"(\d*\.?\d+)px"
)


def scale_font_sizes(text: str) -> str:
    """Make the px font sizes in a tool's CSS (or JS) follow the text-size setting.

    Every ``font-size: <n>px`` and ``font: ... <n>px`` declaration becomes
    ``calc(<n>px * var(--ui-font-scale, 1))``, so the sizes stay as they are
    until the larger text size sets ``--ui-font-scale`` on the tool's root.
    Applying it again changes nothing.

    Parameters
    ----------
    text : str
        CSS, HTML with ``<style>`` blocks, or a JS module containing CSS.

    Returns
    -------
    str
        The text with its px font sizes scalable.
    """

    if not text or "font" not in text:
        return text

    def _scaled(match: "re.Match[str]") -> str:
        return f"{match.group(1)}calc({match.group(2)}px * var(--ui-font-scale, 1))"

    return _FONT_SHORTHAND_RE.sub(_scaled, _FONT_SIZE_RE.sub(_scaled, text))


FONT_SIZE_JS: str = r"""
const SLLS_FONT_ICON = `__SLLS_FONT_ICON__`;
const SLLS_FONT_SCALE = __SLLS_FONT_SCALE__;
// The larger-text preference: shared by every tool, kept across sessions.
function sllsFontLarge() {
    try {
        const stored = window.localStorage.getItem("slls-font-size");
        if (stored) return stored === "large";
    } catch (e) {}
    return window.__sllsFontLarge === true;
}
function sllsSetFontLarge(large) {
    window.__sllsFontLarge = !!large;
    try { window.localStorage.setItem("slls-font-size", large ? "large" : "regular"); } catch (e) {}
    window.dispatchEvent(new CustomEvent("slls-font-size"));
}
function sllsFontLabel(large) { return large ? "Use regular text size" : "Use larger text"; }
// The scale applied to `root`'s px font sizes (1 or SLLS_FONT_SCALE), e.g. for
// sizing a diagram from measured text.
function sllsFontScale(root) {
    return parseFloat(getComputedStyle(root).getPropertyValue("--ui-font-scale")) || 1;
}
// The pressed look of every text-size button (whatever the tool's own button
// classes), added to the document once.
function sllsFontButtonStyle() {
    if (document.querySelector("style[data-sl-font-style]")) return;
    const style = document.createElement("style");
    style.setAttribute("data-sl-font-style", "");
    style.textContent = `[data-sl-font-toggle][aria-pressed="true"] {
        border-color: var(--ui-accent, #0071e3) !important;
        background: var(--ui-accent-soft, rgba(0, 113, 227, 0.12)) !important;
        color: var(--ui-accent, #0071e3) !important;
    }`;
    (document.head || document.documentElement).appendChild(style);
}
function sllsSyncFontSize(root) {
    const large = sllsFontLarge(), label = sllsFontLabel(large);
    if (large) root.style.setProperty("--ui-font-scale", String(SLLS_FONT_SCALE));
    else root.style.removeProperty("--ui-font-scale");
    root.classList.toggle("sl-font-large", large);
    for (const button of root.querySelectorAll("[data-sl-font-toggle]")) {
        button.setAttribute("aria-pressed", String(large));
        button.title = label;
        button.setAttribute("aria-label", label);
    }
}
// Applies the text size to `root` and keeps it in sync. Every element with a
// data-sl-font-toggle attribute inside it toggles the size, including ones a
// tool re-renders from templates. Listen for the window's "slls-font-size"
// event to re-measure text after a change.
function sllsApplyFontSize(root) {
    if (!root) return;
    sllsFontButtonStyle();
    sllsSyncFontSize(root);
    if (root.__sllsFontSize) return;
    root.__sllsFontSize = true;
    root.addEventListener("click", (event) => {
        const button = event.target && event.target.closest ? event.target.closest("[data-sl-font-toggle]") : null;
        if (!button || event.__sllsFontHandled) return;
        event.__sllsFontHandled = true;
        sllsSetFontLarge(!sllsFontLarge());
    }, true);
    window.addEventListener("slls-font-size", () => sllsSyncFontSize(root));
    window.addEventListener("storage", (event) => { if (event.key === "slls-font-size") sllsSyncFontSize(root); });
}
// The standard text-size header button as markup (class sl-font-btn, styled by
// HEADER_CSS; pass a tool's own button classes as `className` instead). Call
// sllsApplyFontSize(root) once for the tool's root.
function sllsFontSizeButtonHtml(className) {
    const large = sllsFontLarge(), label = sllsFontLabel(large);
    return `<button type="button" class="${className || "sl-font-btn"}" data-sl-font-toggle aria-pressed="${large}" title="${label}" aria-label="${label}">${SLLS_FONT_ICON}</button>`;
}
// The standard text-size header button as an element; applies the text size
// to `root`.
function sllsFontSizeButton(root, className) {
    const holder = document.createElement("div");
    holder.innerHTML = sllsFontSizeButtonHtml(className);
    sllsApplyFontSize(root);
    return holder.firstElementChild;
}
""".replace("__SLLS_FONT_ICON__", ICONS["text_size"]).replace(
    "__SLLS_FONT_SCALE__", repr(FONT_SCALE_LARGE)
)


def font_size_button_html(class_name: str = "sl-font-btn") -> str:
    """The text-size header button's markup for a static-HTML tool.

    :func:`render_header_html` adds it next to the info button, and
    :func:`tool_info_script` wires it.

    Parameters
    ----------
    class_name : str, default="sl-font-btn"
        The button's classes.

    Returns
    -------
    str
        The button's HTML.
    """

    label = "Use larger text"
    return (
        f'<button type="button" class="{class_name}" data-sl-font-toggle '
        f'aria-pressed="false" title="{label}" aria-label="{label}">'
        f'{ICONS["text_size"]}</button>'
    )


# ---------------------------------------------------------------------------
# Tool info (the "About this tool" button and popup)
# ---------------------------------------------------------------------------
# Every interactive tool and subtool has an info button (ICONS["info"], the
# ``sl-info-btn`` header control) which opens a popup describing it: its
# purpose, what it does and when to use it. The content has one source:
#
# - Tools in the app launcher: their ``_app._TOOLS`` entry ("name",
#   "description", "does", "when"), which the launcher's cards also show.
# - Everything else (subtools, e.g. the Semantic Explorer's Tools menu, and
#   tools not in the launcher): ``sempy_labs._tool_info.TOOL_INFO``, in the
#   same shape.
#
# Adding or changing a tool's features means updating that content in the
# same change; tests/test_ui_tool_info.py checks every tool shows the button
# and every subtool has content.
TOOL_INFO_CSS: str = """\
.sl-info-overlay {
    position: absolute; inset: 0; z-index: 2147483000; display: flex;
    align-items: center; justify-content: center; padding: 24px; box-sizing: border-box;
    background: color-mix(in srgb, var(--sl-info-bg) 72%, transparent); backdrop-filter: blur(8px);
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Display", "SF Pro Text",
        "Helvetica Neue", Helvetica, Arial, sans-serif;
    -webkit-font-smoothing: antialiased;
}
.sl-info-overlay .sl-info-dialog {
    box-sizing: border-box; width: min(600px, 100%); max-height: 100%; overflow: auto;
    margin: 0; padding: 20px 22px 22px; border: 1px solid var(--sl-info-border);
    border-radius: 12px; background: var(--sl-info-bg); color: var(--sl-info-text);
    box-shadow: 0 12px 40px rgba(0, 0, 0, 0.18); text-align: left;
}
.sl-info-overlay .sl-info-dialog:focus { outline: none; }
.sl-info-overlay .sl-info-head { display: flex; align-items: flex-start; gap: 12px; }
.sl-info-overlay .sl-info-badge {
    display: inline-flex; flex: 0 0 auto; align-items: center; justify-content: center;
    width: 30px; height: 30px; border-radius: 8px;
    background: color-mix(in srgb, var(--sl-info-accent) 14%, transparent); color: var(--sl-info-accent);
}
.sl-info-overlay .sl-info-badge svg { display: block; width: 17px; height: 17px; }
.sl-info-overlay .sl-info-name {
    flex: 1 1 auto; min-width: 0; margin: 4px 0 0; padding: 0; border: none;
    color: var(--sl-info-text); font-size: 16px; font-weight: 600; line-height: 1.3;
}
.sl-info-overlay .sl-info-close {
    display: inline-flex; flex: 0 0 auto; align-items: center; justify-content: center;
    width: 30px; height: 30px; margin: 0; padding: 0; border: 1px solid var(--sl-info-border);
    border-radius: 50%; background: transparent; color: var(--sl-info-text); cursor: pointer;
}
.sl-info-overlay .sl-info-close svg { display: block; width: 15px; height: 15px; }
.sl-info-overlay .sl-info-close:hover { border-color: var(--sl-info-accent); color: var(--sl-info-accent); }
.sl-info-overlay .sl-info-summary {
    margin: 12px 0 0; padding: 0; color: var(--sl-info-text-secondary); font-size: 13.5px; line-height: 1.5;
}
.sl-info-overlay .sl-info-section {
    margin: 18px 0 6px; color: var(--sl-info-text-tertiary); font-size: 11px; font-weight: 600;
    letter-spacing: 0.05em; text-transform: uppercase;
}
.sl-info-overlay .sl-info-list {
    margin: 0; padding: 0 0 0 18px; color: var(--sl-info-text); font-size: 13px; line-height: 1.5;
    list-style: disc;
}
.sl-info-overlay .sl-info-list li { margin: 4px 0; padding: 0; }
.sl-info-overlay .sl-info-list li::marker { color: var(--sl-info-accent); }
"""

# Includes FONT_SIZE_JS: every tool shows its text-size button beside the info
# button.
TOOL_INFO_JS: str = FONT_SIZE_JS + (
    r"""
const SLLS_INFO_ICON = `__SLLS_INFO_ICON__`;
// The popup's colors: the tool's --ui-* theme tokens where it defines them,
// else a light or dark palette matching the tool's background.
function sllsInfoPalette(root) {
    const style = getComputedStyle(root);
    const token = (name) => style.getPropertyValue(name).trim();
    let background = "";
    for (let node = root; node && node.nodeType === 1; node = node.parentElement) {
        const color = getComputedStyle(node).backgroundColor;
        if (color && color !== "transparent" && !/^rgba\([^)]*,\s*0\)$/.test(color)) { background = color; break; }
    }
    const rgb = (background.match(/[\d.]+/g) || []).map(Number);
    const dark = rgb.length >= 3 && (0.2126 * rgb[0] + 0.7152 * rgb[1] + 0.0722 * rgb[2]) / 255 < 0.5;
    const fallback = dark
        ? { bg: "#1c1c1f", text: "#f5f5f7", secondary: "#b8b8bf", tertiary: "#8e8e94", border: "rgba(255, 255, 255, 0.16)", accent: "#0A84FF" }
        : { bg: "#ffffff", text: "#1d1d1f", secondary: "#6e6e73", tertiary: "#86868b", border: "rgba(0, 0, 0, 0.14)", accent: "#0071e3" };
    return {
        "--sl-info-bg": token("--ui-bg-solid") || token("--ui-bg") || background || fallback.bg,
        "--sl-info-text": token("--ui-text") || fallback.text,
        "--sl-info-text-secondary": token("--ui-text-secondary") || fallback.secondary,
        "--sl-info-text-tertiary": token("--ui-text-tertiary") || fallback.tertiary,
        "--sl-info-border": token("--ui-border-strong") || fallback.border,
        "--sl-info-accent": token("--ui-accent") || fallback.accent,
    };
}
// The tool's "About" popup inside `root`: { name, description, does, when }.
function sllsShowToolInfo(root, info) {
    if (!info) return null;
    for (const old of root.querySelectorAll(":scope > .sl-info-overlay")) old.remove();
    if (getComputedStyle(root).position === "static") root.style.position = "relative";
    const el = (tag, cls, text) => {
        const node = document.createElement(tag);
        if (cls) node.className = cls;
        if (text !== undefined) node.textContent = text;
        return node;
    };
    const overlay = el("div", "sl-info-overlay");
    for (const [name, value] of Object.entries(sllsInfoPalette(root))) overlay.style.setProperty(name, value);
    // Shown whatever a tool's own rules hide (e.g. "everything but the picker").
    overlay.style.setProperty("display", "flex", "important");
    const css = el("style");
    css.textContent = `__SLLS_TOOL_INFO_CSS__`;
    const dialog = el("div", "sl-info-dialog");
    dialog.setAttribute("role", "dialog");
    dialog.setAttribute("aria-modal", "true");
    dialog.setAttribute("aria-label", "About " + (info.name || "this tool"));
    dialog.tabIndex = -1;
    const head = el("div", "sl-info-head");
    const badge = el("span", "sl-info-badge");
    badge.innerHTML = SLLS_INFO_ICON;
    const close = el("button", "sl-info-close");
    close.type = "button";
    close.title = "Close";
    close.setAttribute("aria-label", "Close");
    close.innerHTML = `__SLLS_CLOSE_ICON__`;
    head.append(badge, el("h2", "sl-info-name", info.name || ""), close);
    dialog.appendChild(head);
    if (info.description) dialog.appendChild(el("p", "sl-info-summary", info.description));
    for (const [title, items] of [["What it does", info.does], ["When to use it", info.when]]) {
        if (!items || !items.length) continue;
        dialog.appendChild(el("div", "sl-info-section", title));
        const list = el("ul", "sl-info-list");
        for (const item of items) list.appendChild(el("li", "", item));
        dialog.appendChild(list);
    }
    overlay.append(css, dialog);
    const onKey = (event) => {
        if (event.key !== "Escape" || !overlay.isConnected) return;
        event.stopPropagation();
        event.stopImmediatePropagation();
        hide();
    };
    const hide = () => {
        overlay.remove();
        document.removeEventListener("keydown", onKey, true);
    };
    close.addEventListener("click", hide);
    overlay.addEventListener("click", (event) => { if (event.target === overlay) hide(); });
    // Clicks stay in the widget (notebooks otherwise scroll to the cell).
    for (const type of ["mousedown", "pointerdown", "focusin"]) overlay.addEventListener(type, (event) => event.stopPropagation());
    document.addEventListener("keydown", onKey, true);
    root.appendChild(overlay);
    dialog.focus({ preventScroll: true });
    return { close: hide };
}
// The standard info header button (class sl-info-btn, styled by HEADER_CSS;
// pass a tool's own button classes as `className` instead) opening that popup.
function sllsToolInfoButton(root, info, className) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = className || "sl-info-btn";
    button.title = "About this tool";
    button.setAttribute("aria-label", "About this tool");
    button.innerHTML = SLLS_INFO_ICON;
    button.addEventListener("click", () => sllsShowToolInfo(root, info));
    return button;
}
""".replace("__SLLS_INFO_ICON__", ICONS["info"])
    .replace("__SLLS_CLOSE_ICON__", ICONS["close"])
    .replace("__SLLS_TOOL_INFO_CSS__", TOOL_INFO_CSS)
)


def tool_info(key: str) -> Dict[str, object]:
    """The content of a tool's or subtool's info popup.

    Parameters
    ----------
    key : str
        The tool's key in the app launcher (``_app._TOOLS``, e.g. ``"bpa"``) or
        in ``sempy_labs._tool_info.TOOL_INFO`` (e.g. ``"direct_lake_manager"``
        or ``"semantic_explorer.model.Vertipaq analyzer"`` for a subtool).

    Returns
    -------
    dict
        ``name``, ``description`` (its purpose), ``does`` (its features) and
        ``when`` (its use cases); the lists as lists.
    """

    from sempy_labs._app import _TOOLS_BY_KEY
    from sempy_labs._tool_info import TOOL_INFO

    entry = _TOOLS_BY_KEY.get(key) or TOOL_INFO.get(key)
    if entry is None:
        raise KeyError(f"No tool info for {key!r}: add it to sempy_labs._tool_info.")
    return {
        "name": str(entry.get("name") or ""),
        "description": str(entry.get("description") or ""),
        "does": [str(item) for item in entry.get("does") or ()],
        "when": [str(item) for item in entry.get("when") or ()],
    }


def tool_info_json(key: str) -> str:
    """:func:`tool_info` as JSON, for substituting into a widget's JS module
    (e.g. ``const TOOL_INFO = __SLLS_TOOL_INFO__;``)."""

    import json

    return json.dumps(tool_info(key), ensure_ascii=False)


def subtool_info_json(prefix: str) -> str:
    """The info of a tool's subtools as a JSON object keyed by what follows
    ``prefix`` in their keys (e.g. ``"model.Vertipaq analyzer"`` for prefix
    ``"semantic_explorer."``)."""

    import json
    from sempy_labs._tool_info import TOOL_INFO

    return json.dumps(
        {
            key[len(prefix) :]: tool_info(key)
            for key in TOOL_INFO
            if key.startswith(prefix)
        },
        ensure_ascii=False,
    )


def tool_info_js(key: str) -> str:
    """The JS a tool's module is prefixed with to show its info button:
    :data:`TOOL_INFO_JS` and ``const SLLS_TOOL_INFO`` (its :func:`tool_info`).

    In the module, add ``sllsFontSizeButton(root)`` and
    ``sllsToolInfoButton(root, SLLS_TOOL_INFO)`` to the header, before the
    full-screen and theme buttons (or render ``sllsFontSizeButtonHtml()`` and
    call ``sllsApplyFontSize(root)``, and call
    ``sllsShowToolInfo(root, SLLS_TOOL_INFO)`` from a header button the tool
    renders itself with the ``sl-info-btn`` class). It also defines the
    text-size helpers of :data:`FONT_SIZE_JS`.
    """

    return TOOL_INFO_JS + f"\nconst SLLS_TOOL_INFO = {tool_info_json(key)};\n"


def tool_info_script(btn_id: str, root_selector: str, key: str) -> str:
    """Return a ``<script>`` block wiring a static-HTML tool's info button.

    Pair with ``render_header_html(..., info_btn_id=btn_id)``. The popup is
    shown inside the element matched by ``root_selector``. It also wires the
    text-size button ``render_header_html`` renders beside the info button.

    Parameters
    ----------
    btn_id : str
        The DOM id of the info button.
    root_selector : str
        A CSS selector for the widget's root element (e.g. ``".vpx-abc123"``).
    key : str
        The tool's key (see :func:`tool_info`).

    Returns
    -------
    str
        A ``<script>`` block ready to be inserted into the rendered HTML.
    """

    import json

    return (
        "\n<script>\n(function() {\n"
        + TOOL_INFO_JS
        + f"\nvar btn = document.getElementById({json.dumps(btn_id)});"
        + f"\nvar root = document.querySelector({json.dumps(root_selector)});"
        + "\nif (!btn || !root) return;"
        + "\nsllsApplyFontSize(root);"
        + f"\nvar info = {tool_info_json(key)};"
        + "\nbtn.addEventListener('click', function() { sllsShowToolInfo(root, info); });"
        + "\n})();\n</script>\n"
    )


# ---------------------------------------------------------------------------
# Reusable progress bar (in-place updating HTML progress indicator)
# ---------------------------------------------------------------------------
class ProgressBar:
    """A modern, theme-aware HTML/CSS progress bar for notebook output.

    Renders an in-place updating progress bar that matches the visual
    language of the interactive Semantic Link Labs widgets (shared theme
    tokens, typography, radii, and motion). Use it as a drop-in replacement
    for text-based progress indicators (e.g. ``tqdm``) inside long-running
    loops that run in a notebook cell.

    The bar is displayed as soon as the instance is created and updated in
    place via :meth:`update`. Call :meth:`close` when the work is done to
    stop the animation and show the final state.

    Parameters
    ----------
    total : int
        The total number of steps the loop will perform. If ``0`` (or less),
        the bar renders as complete.
    title : str, default="Processing…"
        The label shown above the bar.
    dark_mode : bool, default=False
        If True, renders the bar with the dark color palette. A CSS overlay
        keeps the bar consistent with the surrounding widgets.
    """

    def __init__(
        self,
        total: int,
        title: str = "Processing…",
        dark_mode: bool = False,
    ) -> None:
        self._total = max(int(total), 0)
        self._title = title
        self._dark_mode = dark_mode
        self._uid = uuid.uuid4().hex[:8]
        self._current = 0
        self._closed = False
        self._handle = self._display(self._render(0, ""))

    @staticmethod
    def _display(html: str):
        try:
            from IPython.display import display, HTML

            return display(HTML(html), display_id=True)
        except Exception:
            return None

    def _render(self, current: int, description: str) -> str:
        uid = self._uid
        if self._total > 0:
            pct = min(max(current / self._total * 100.0, 0.0), 100.0)
        else:
            pct = 100.0
        count_text = (
            f"{current:,} / {self._total:,} &middot; {pct:.0f}%"
            if self._total > 0
            else f"{pct:.0f}%"
        )
        desc = _escape_html(description) if description else "&nbsp;"
        root_cls = f"slpb-{uid}-root" + (" slpb-dark" if self._dark_mode else "")
        return f"""
<style>
    .slpb-{uid}-root {{
        {LIGHT_THEME_VARS}
        font-family: -apple-system, BlinkMacSystemFont, 'SF Pro Display', 'SF Pro Text',
                     'Helvetica Neue', Helvetica, Arial, sans-serif;
        box-sizing: border-box;
        max-width: 1200px;
        margin: 12px auto;
        padding: 16px 18px;
        background: var(--ui-bg);
        border: 1px solid var(--ui-border);
        border-radius: 12px;
        box-shadow: var(--ui-shadow-sm);
        color: var(--ui-text);
        -webkit-font-smoothing: antialiased;
        -moz-osx-font-smoothing: grayscale;
    }}
    .slpb-{uid}-root.slpb-dark {{
        {DARK_THEME_VARS}
    }}
    .slpb-{uid}-root *, .slpb-{uid}-root *::before, .slpb-{uid}-root *::after {{
        box-sizing: border-box;
    }}
    .slpb-{uid}-head {{
        display: flex;
        align-items: baseline;
        justify-content: space-between;
        gap: 12px;
        margin-bottom: 10px;
    }}
    .slpb-{uid}-title {{
        font-size: 14px;
        font-weight: 600;
        letter-spacing: -0.01em;
        color: var(--ui-text);
    }}
    .slpb-{uid}-count {{
        font-size: 12px;
        font-weight: 500;
        color: var(--ui-text-secondary);
        font-variant-numeric: tabular-nums;
        white-space: nowrap;
    }}
    .slpb-{uid}-track {{
        position: relative;
        height: 8px;
        border-radius: 999px;
        background: var(--ui-bg-secondary);
        border: 1px solid var(--ui-border);
        overflow: hidden;
    }}
    .slpb-{uid}-fill {{
        position: absolute;
        left: 0;
        top: 0;
        bottom: 0;
        border-radius: 999px;
        background: linear-gradient(90deg, var(--ui-accent), var(--ui-accent-hover));
        transition: width 0.3s cubic-bezier(0.4, 0, 0.2, 1);
    }}
    .slpb-{uid}-fill::after {{
        content: '';
        position: absolute;
        inset: 0;
        border-radius: 999px;
        background-image: linear-gradient(90deg,
            rgba(255, 255, 255, 0) 0%,
            rgba(255, 255, 255, 0.28) 50%,
            rgba(255, 255, 255, 0) 100%);
        background-size: 200% 100%;
        animation: slpb-{uid}-shimmer 1.2s linear infinite;
    }}
    @keyframes slpb-{uid}-shimmer {{
        0% {{ background-position: 200% 0; }}
        100% {{ background-position: -200% 0; }}
    }}
    .slpb-{uid}-desc {{
        margin-top: 9px;
        font-size: 12px;
        color: var(--ui-text-tertiary);
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }}
</style>
<div class="{root_cls}">
    <div class="slpb-{uid}-head">
        <span class="slpb-{uid}-title">{_escape_html(self._title)}</span>
        <span class="slpb-{uid}-count">{count_text}</span>
    </div>
    <div class="slpb-{uid}-track">
        <div class="slpb-{uid}-fill" style="width:{pct:.1f}%"></div>
    </div>
    <div class="slpb-{uid}-desc">{desc}</div>
</div>
"""

    def update(self, current: int, description: str = "") -> None:
        """Advance the bar to ``current`` and optionally update the caption.

        Parameters
        ----------
        current : int
            The number of completed steps.
        description : str, default=""
            Optional caption shown beneath the bar (e.g. the item currently
            being processed).
        """
        if self._closed:
            return
        self._current = current
        html = self._render(current, description)
        if self._handle is not None:
            self._handle.update(_HTML(html))

    def close(self, description: str = "") -> None:
        """Remove the progress bar from the output once the work is done.

        Parameters
        ----------
        description : str, default=""
            Unused; accepted for backward compatibility.
        """
        if self._closed:
            return
        self._closed = True
        if self._handle is not None:
            self._handle.update(_HTML(""))


# ---------------------------------------------------------------------------
# Design kit (opt-in): tokens, semantic colors, chips, charts, toasts, palette
# ---------------------------------------------------------------------------
# Nothing here is applied unless a widget calls design_tokens_css()/kit_css() with
# its own root selector and embeds KIT_JS, so other tools keep their current look.


def _hex_rgb(value: str) -> Tuple[int, int, int]:
    value = value.lstrip("#")
    return int(value[0:2], 16), int(value[2:4], 16), int(value[4:6], 16)


def _rgb_hex(rgb: Sequence[float]) -> str:
    return "#" + "".join(f"{max(0, min(255, round(c))):02x}" for c in rgb)


def _mix(a: str, b: str, amount: float) -> str:
    """Return ``a`` blended toward ``b`` by ``amount`` (0 keeps ``a``)."""

    ra, rb = _hex_rgb(a), _hex_rgb(b)
    return _rgb_hex([x + (y - x) * amount for x, y in zip(ra, rb)])


def contrast_ratio(foreground: str, background: str) -> float:
    """WCAG 2.x contrast ratio between two ``#rrggbb`` colors."""

    def lum(color: str) -> float:
        channels = []
        for c in _hex_rgb(color):
            c = c / 255
            channels.append(c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4)
        return 0.2126 * channels[0] + 0.7152 * channels[1] + 0.0722 * channels[2]

    hi, lo = sorted((lum(foreground), lum(background)), reverse=True)
    return (hi + 0.05) / (lo + 0.05)


# One color per disposition and per status, used by chips, bars and charts alike.
# name: (label, foreground, background, bar), light theme; dark values are derived.
_TONES_LIGHT: Dict[str, Tuple[str, str, str, str]] = {
    "execute": ("Execute", "#0b5cad", "#e1eefb", "#1f6fd1"),
    "guided": ("Guided", "#5b34b5", "#ece6fb", "#7a4fd8"),
    "preserve": ("Preserve / defer", "#445165", "#e9edf2", "#6f7d92"),
    "gap": ("Gap", "#a8204d", "#fce6ed", "#cf2f66"),
    "stretch": ("Stretch", "#0a645f", "#dcf2ef", "#0f857f"),
    "needs": ("Needs decision", "#7d4a00", "#fcefd2", "#b86f00"),
    "ready": ("Ready", "#0a5f78", "#dcf2f8", "#1488ad"),
    "approved": ("Approved", "#3739ad", "#e6e8fb", "#4f56d8"),
    "done": ("Done", "#17653a", "#dcf3e4", "#2a9156"),
    "blocked": ("Blocked", "#a01d17", "#fde4e2", "#d0352d"),
    "deferred": ("Deferred", "#445165", "#e9edf2", "#6f7d92"),
    "excluded": ("Excluded", "#555555", "#ececec", "#8a8a8a"),
    "acknowledged": ("Acknowledged", "#585f12", "#eef0d4", "#838c1d"),
}
_DARK_SURFACE = "#12171e"


def _dark_tone(bar: str) -> Tuple[str, str, str]:
    bar_dark = _mix(bar, "#ffffff", 0.18)
    return (
        _mix(bar_dark, "#ffffff", 0.55),
        _mix(bar_dark, _DARK_SURFACE, 0.78),
        bar_dark,
    )


SEMANTIC_COLORS: Dict[str, Dict[str, Tuple[str, str, str]]] = {
    name: {"light": values[1:], "dark": _dark_tone(values[3])}
    for name, values in _TONES_LIGHT.items()
}
SEMANTIC_LABELS: Dict[str, str] = {n: v[0] for n, v in _TONES_LIGHT.items()}
DISPOSITION_TONES = ("execute", "guided", "preserve", "gap", "stretch")
STATUS_TONES = (
    "needs",
    "ready",
    "approved",
    "done",
    "blocked",
    "deferred",
    "excluded",
    "acknowledged",
)

_TOKENS_COMMON = """\
--ui-fs-xs: 11px; --ui-fs-sm: 12px; --ui-fs-md: 13px; --ui-fs-lg: 15px; --ui-fs-xl: 20px; --ui-fs-2xl: 28px;
--ui-sp-h: 4px; --ui-sp-1: 8px; --ui-sp-2: 16px; --ui-sp-3: 24px; --ui-sp-4: 32px;
--ui-r-sm: 6px; --ui-r-md: 10px; --ui-r-lg: 14px; --ui-r-pill: 999px;
--ui-ease: cubic-bezier(.2,.8,.2,1); --ui-dur: .18s;
"""
_TOKENS_LIGHT = """\
--ui-accent: #0a63c9; --ui-accent-hover: #0856ad; --ui-accent-soft: rgba(10,99,201,.11); --ui-on-accent: #ffffff;
--ui-text-tertiary: #666670; --ui-bg-tertiary: #fbfbfd;
--ui-elev-1: 0 1px 2px rgba(16,24,40,.06), 0 1px 1px rgba(16,24,40,.04);
--ui-elev-2: 0 4px 12px rgba(16,24,40,.09), 0 2px 4px rgba(16,24,40,.05);
--ui-elev-3: 0 16px 40px rgba(16,24,40,.18), 0 4px 12px rgba(16,24,40,.08);
--ui-glass: rgba(255,255,255,.78); --ui-focus: #0a63c9;
"""
_TOKENS_DARK = """\
--ui-bg: #0d1117; --ui-bg-solid: #0d1117; --ui-bg-secondary: #1a2029; --ui-bg-tertiary: #12171e; --ui-bg-hover: #212935;
--ui-border: rgba(255,255,255,.10); --ui-border-strong: rgba(255,255,255,.20);
--ui-text: #e8edf4; --ui-text-secondary: #aab5c4; --ui-text-tertiary: #8f9bad;
--ui-accent: #58a6ff; --ui-accent-hover: #79b8ff; --ui-accent-soft: rgba(88,166,255,.16); --ui-on-accent: #06142b;
--ui-elev-1: 0 1px 2px rgba(0,0,0,.5), 0 0 0 1px rgba(255,255,255,.03);
--ui-elev-2: 0 6px 16px rgba(0,0,0,.5), 0 0 0 1px rgba(255,255,255,.05);
--ui-elev-3: 0 20px 48px rgba(0,0,0,.65), 0 0 0 1px rgba(255,255,255,.08);
--ui-glass: rgba(13,17,23,.78); --ui-focus: #79b8ff;
"""


def _tone_vars(theme: str) -> str:
    return "".join(
        f"--ui-c-{n}-fg: {v[theme][0]}; --ui-c-{n}-bg: {v[theme][1]}; --ui-c-{n}-bar: {v[theme][2]};\n"
        for n, v in SEMANTIC_COLORS.items()
    )


def design_tokens_css(
    root: str,
    dark_class: Optional[str] = None,
    auto_class: Optional[str] = None,
) -> str:
    """Opt-in design tokens scoped to ``root``: type scale, 8px spacing grid, radii,
    three elevation levels, motion, tuned light/dark surfaces and the semantic colors
    (``--ui-c-<tone>-fg|bg|bar``). ``dark_class``/``auto_class`` are the root classes that
    select dark mode (explicit, or following the system setting)."""

    css = f"{root} {{ {_TOKENS_COMMON}{_TOKENS_LIGHT}{_tone_vars('light')} }}\n"
    dark = f"{_TOKENS_DARK}{_tone_vars('dark')} color-scheme: dark;"
    if dark_class:
        css += f"{root}.{dark_class} {{ {dark} }}\n"
    if auto_class:
        css += f"@media (prefers-color-scheme: dark) {{ {root}.{auto_class} {{ {dark} }} }}\n"
    return css


_KIT_CSS = """
__R__ :focus-visible { outline: 2px solid var(--ui-focus); outline-offset: 2px; border-radius: var(--ui-r-sm); }
__R__ { position: relative; }
__R__:focus { outline: none; }
__R__ { font-size: var(--ui-fs-md); }
__R__ [data-tone] { --tone-fg: var(--ui-text-secondary); --tone-bg: var(--ui-bg-secondary); --tone-bar: var(--ui-text-tertiary); }
__TONES__
__R__ .ui-chip { display: inline-flex; align-items: center; gap: 5px; padding: 2px 9px; border-radius: var(--ui-r-pill); font-size: var(--ui-fs-sm); font-weight: 600; line-height: 1.5;
  white-space: nowrap; color: var(--ui-text-secondary); background: var(--ui-bg-secondary); border: 1px solid transparent; }
__R__ .ui-chip[data-tone] { color: var(--tone-fg); background: var(--tone-bg); }
__R__ .ui-chip[data-tone]::before { content: ""; width: 7px; height: 7px; border-radius: 50%; background: var(--tone-bar); flex: none; }
__R__ .ui-chip[data-tone="excluded"] { background-image: repeating-linear-gradient(135deg, transparent 0 4px, rgba(128,128,128,.16) 4px 6px); }
__R__ .ui-chip[data-tone="deferred"], __R__ .ui-chip[data-tone="preserve"] { border-style: dashed; border-color: var(--tone-bar); }
__R__ .ui-fill { fill: var(--tone-bar); }
__R__ .ui-stroke { stroke: var(--tone-bar); }
__R__ .ui-track { stroke: var(--ui-bg-secondary); fill: none; }
__R__ [data-tone="excluded"].ui-fill { fill: url(#ui-hatch); }
__R__ .ui-stack { display: block; width: 100%; border-radius: var(--ui-r-pill); overflow: hidden; background: var(--ui-bg-secondary); }
__R__ .ui-stack rect { transition: width .5s var(--ui-ease); }
__R__ .ui-donut-n { font-size: 22px; font-weight: 650; fill: var(--ui-text); font-variant-numeric: tabular-nums; }
__R__ .ui-donut-s { font-size: 10.5px; fill: var(--ui-text-secondary); }
__R__ .ui-ring text { font-size: 11px; font-weight: 650; fill: var(--ui-text); font-variant-numeric: tabular-nums; }
__R__ .ui-ring .ui-stroke, __R__ .ui-donut .ui-stroke { transition: stroke-dasharray .6s var(--ui-ease); }
__R__ .ui-spark { width: 84px; height: 24px; overflow: visible; vertical-align: middle; }
__R__ .ui-spark-line { fill: none; stroke-width: 1.8; stroke-linejoin: round; stroke-linecap: round; }
__R__ .ui-spark-area { opacity: .16; stroke: none; }
__R__ .ui-heat { width: 100%; height: auto; display: block; }
__R__ .ui-heat text { font-size: 10.5px; fill: var(--ui-text-secondary); }
__R__ .ui-heat .ui-heat-n { fill: var(--ui-text); font-weight: 600; text-anchor: middle; font-variant-numeric: tabular-nums; }
__R__ .ui-heat rect[data-go] { cursor: pointer; }
__R__ .ui-heat rect[data-go]:hover { stroke: var(--ui-text); stroke-width: 1.5; }
__R__ .ui-legend { display: flex; gap: 12px; flex-wrap: wrap; font-size: var(--ui-fs-sm); color: var(--ui-text-secondary); margin: 0 0 var(--ui-sp-1); }
__R__ .ui-legend span { display: inline-flex; align-items: center; gap: 5px; }
__R__ .ui-legend i { width: 10px; height: 10px; border-radius: 3px; background: var(--tone-bar); display: inline-block; }
__R__ .ui-lift { transition: transform var(--ui-dur) var(--ui-ease), box-shadow var(--ui-dur) var(--ui-ease), border-color var(--ui-dur); box-shadow: var(--ui-elev-1); }
__R__ .ui-lift:hover:not(:disabled) { transform: translateY(-2px); box-shadow: var(--ui-elev-2); }
__R__ .ui-lift:active:not(:disabled) { transform: translateY(0); box-shadow: inset 0 1px 3px rgba(0,0,0,.18); }
__R__ .ui-tabs { position: relative; }
__R__ .ui-tabline { position: absolute; bottom: 0; height: 3px; border-radius: 3px 3px 0 0; background: var(--ui-accent); transition: left .28s var(--ui-ease), width .28s var(--ui-ease);
  pointer-events: none; }
__R__ .ui-sticky { position: sticky; top: 0; z-index: 5; background: var(--ui-glass); -webkit-backdrop-filter: saturate(1.4) blur(12px); backdrop-filter: saturate(1.4) blur(12px);
  border-bottom: 1px solid var(--ui-border); }
__R__ .ui-crumbbar { display: flex; flex-wrap: wrap; gap: var(--ui-sp-1); align-items: center; padding: 6px var(--ui-sp-2); font-size: var(--ui-fs-sm); color: var(--ui-text-secondary); }
__R__ .ui-crumbbar b { color: var(--ui-text); font-weight: 600; }
__R__ .ui-ico { width: 30px; height: 30px; border-radius: 8px; display: inline-grid; place-items: center; flex: none; background: var(--ui-bg-secondary); color: var(--ui-text-secondary); }
__R__ .ui-ico svg { width: 16px; height: 16px; }
__R__ .ui-ico.sm { width: 22px; height: 22px; border-radius: 6px; } __R__ .ui-ico.sm svg { width: 13px; height: 13px; }
__R__ .ui-ico.fab { background: var(--ui-accent-soft); color: var(--ui-accent); }
__R__ .ui-ico.later { background: var(--ui-c-preserve-bg); color: var(--ui-c-preserve-fg); }
__R__ .ui-ico.guided { background: var(--ui-c-guided-bg); color: var(--ui-c-guided-fg); }
__R__ .ui-map { display: grid; grid-template-columns: minmax(0, 1fr) 48px minmax(0, 1.25fr); align-items: stretch; }
__R__ .ui-map-obj { border: 1px solid var(--ui-border); border-radius: var(--ui-r-md); padding: 12px 14px; background: var(--ui-bg-secondary); min-width: 0; }
__R__ .ui-map-obj.fab { background: var(--ui-accent-soft); border-color: var(--ui-accent); }
__R__ .ui-map-obj.later { background: var(--ui-c-preserve-bg); border-color: var(--ui-c-preserve-bar); }
__R__ .ui-map-obj.guided { background: var(--ui-c-guided-bg); border-color: var(--ui-c-guided-bar); }
__R__ .ui-map-side { font-size: var(--ui-fs-xs); text-transform: uppercase; letter-spacing: .05em; color: var(--ui-text-secondary); font-weight: 650; }
__R__ .ui-map-type { font-size: var(--ui-fs-sm); color: var(--ui-text-secondary); margin-top: 2px; }
__R__ .ui-map-name { display: flex; align-items: center; gap: 8px; font-size: 17px; font-weight: 650; margin-top: 6px; min-width: 0; }
__R__ .ui-map-name span { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
__R__ .ui-map-sub { font-size: var(--ui-fs-sm); color: var(--ui-text-secondary); margin-top: 4px; }
__R__ .ui-map-obj:is(.fab, .later, .guided) :is(.ui-map-side, .ui-map-type, .ui-map-sub) { color: var(--ui-text); }
__R__ .ui-map-arrow { display: grid; place-items: center; color: var(--ui-text-tertiary); }
__R__ .ui-map-arrow svg { width: 24px; height: 24px; }
__R__ .ui-crumb { display: flex; flex-wrap: wrap; align-items: center; gap: 4px; font-size: var(--ui-fs-sm); }
__R__ .ui-map-obj .ui-crumb { margin-top: 10px; }
__R__ .ui-crumb .c { display: inline-flex; align-items: center; gap: 5px; padding: 2px 8px; border-radius: 6px; background: var(--ui-bg); border: 1px solid var(--ui-border); color: var(--ui-text);
  white-space: nowrap; max-width: 260px; overflow: hidden; text-overflow: ellipsis; }
__R__ .ui-crumb .c svg { width: 13px; height: 13px; color: var(--ui-text-secondary); flex: none; }
__R__ .ui-crumb .c.new { border-style: dashed; }
__R__ .ui-crumb .c.none { color: var(--ui-text-secondary); border-style: dashed; }
__R__ .ui-crumb .sep { color: var(--ui-text-tertiary); }
__R__ .ui-crumb .planned { font-size: var(--ui-fs-xs); font-weight: 600; padding: 0 6px; border-radius: var(--ui-r-pill); background: var(--ui-bg-secondary); color: var(--ui-text-secondary); }
__R__ .ui-mini { display: flex; align-items: center; gap: 5px; min-width: 0; font-size: var(--ui-fs-sm); color: var(--ui-text-secondary); }
__R__ .ui-mini svg { width: 13px; height: 13px; flex: none; }
__R__ .ui-mini span { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
@media (max-width: 900px) { __R__ .ui-map { grid-template-columns: 1fr; } __R__ .ui-map-arrow { transform: rotate(90deg); height: 32px; } }
@keyframes ui-reveal { from { opacity: 0; transform: translateY(-6px); clip-path: inset(0 0 100% 0); } to { opacity: 1; transform: none; clip-path: inset(0 0 -20% 0); } }
@keyframes ui-hide { to { opacity: 0; transform: translateY(-6px); clip-path: inset(0 0 100% 0); } }
@keyframes ui-shimmer { 100% { transform: translateX(100%); } }
@keyframes ui-pop { from { opacity: 0; transform: translateY(8px) scale(.98); } to { opacity: 1; transform: none; } }
__R__ .ui-enter { animation: ui-reveal .24s var(--ui-ease); }
__R__ .ui-leave { animation: ui-hide .16s ease-in forwards; }
__R__ .ui-skel { position: relative; overflow: hidden; border-radius: var(--ui-r-sm); background: var(--ui-bg-secondary); height: 14px; margin: 10px 0; }
__R__ .ui-skel::after { content: ""; position: absolute; inset: 0; transform: translateX(-100%); background: linear-gradient(90deg, transparent, rgba(255,255,255,.35), transparent);
  animation: ui-shimmer 1.3s infinite; }
__R__ .ui-skel.w60 { width: 60%; } __R__ .ui-skel.w80 { width: 80%; } __R__ .ui-skel.tall { height: 56px; }
__R__ .ui-empty { display: flex; flex-direction: column; align-items: center; text-align: center; gap: 6px; padding: var(--ui-sp-3) var(--ui-sp-2); color: var(--ui-text-secondary); }
__R__ .ui-empty svg { width: 72px; height: 72px; }
__R__ .ui-empty-t { font-weight: 650; font-size: var(--ui-fs-lg); color: var(--ui-text); }
__R__ .ui-empty-h { max-width: 44ch; line-height: 1.5; }
__R__ .ui-ill-a { fill: var(--ui-accent-soft); } __R__ .ui-ill-b { fill: none; stroke: var(--ui-accent); stroke-width: 2.4; stroke-linecap: round; stroke-linejoin: round; }
  __R__ .ui-ill-c { fill: var(--ui-bg); stroke: var(--ui-text-tertiary); stroke-width: 2; stroke-linejoin: round; }
__R__ .ui-nba { display: flex; align-items: center; gap: var(--ui-sp-2); padding: var(--ui-sp-2); margin-bottom: var(--ui-sp-2); border-radius: var(--ui-r-md);
  border: 1px solid var(--ui-accent); background: linear-gradient(135deg, var(--ui-accent-soft), transparent 70%), var(--ui-bg); box-shadow: var(--ui-elev-1); }
__R__ .ui-nba-ic { width: 36px; height: 36px; border-radius: 50%; background: var(--ui-accent); color: var(--ui-on-accent); display: flex; align-items: center; justify-content: center;
  flex: none; font-weight: 700; }
__R__ .ui-nba-b { min-width: 0; margin-right: auto; }
__R__ .ui-nba-k { font-size: var(--ui-fs-xs); text-transform: uppercase; letter-spacing: .06em; color: var(--ui-text-secondary); font-weight: 600; }
__R__ .ui-nba-t { font-size: var(--ui-fs-lg); font-weight: 600; }
__R__ .ui-nba-go { border: 0; border-radius: var(--ui-r-sm); padding: 8px 16px; background: var(--ui-accent); color: var(--ui-on-accent); font-weight: 600; cursor: pointer;
  white-space: nowrap; transition: transform var(--ui-dur) var(--ui-ease), background var(--ui-dur); }
__R__ .ui-nba-go:hover { background: var(--ui-accent-hover); transform: translateY(-1px); } __R__ .ui-nba-go:active { transform: none; }
__R__ .ui-kbd { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: var(--ui-fs-xs); padding: 1px 6px; border: 1px solid var(--ui-border-strong);
  border-bottom-width: 2px; border-radius: 5px; background: var(--ui-bg-secondary); color: var(--ui-text); }
__R__ [data-tip] { position: relative; }
__R__ [data-tip]::after { content: attr(data-tip); position: absolute; left: 50%; bottom: calc(100% + 6px); transform: translateX(-50%) translateY(2px); width: max-content;
  max-width: 260px; padding: 6px 10px; border-radius: var(--ui-r-sm); background: var(--ui-text); color: var(--ui-bg); font-size: var(--ui-fs-sm); font-weight: 400; line-height: 1.4;
  text-align: left; white-space: normal; opacity: 0; pointer-events: none; transition: opacity var(--ui-dur), transform var(--ui-dur); z-index: 30; box-shadow: var(--ui-elev-2); }
__R__ [data-tip]:hover::after, __R__ [data-tip]:focus-visible::after { opacity: 1; transform: translateX(-50%); }
__R__ .ui-invalid { border-color: var(--ui-danger-text) !important; }
__R__ .ui-field-msg { font-size: var(--ui-fs-sm); color: var(--ui-danger-text); margin-top: 4px; }
__R__ .ui-toasts { position: fixed; left: 50%; bottom: var(--ui-sp-3); transform: translateX(-50%); display: flex; flex-direction: column; gap: var(--ui-sp-1); z-index: 100000;
  align-items: center; pointer-events: none; max-width: calc(100% - 32px); }
__R__ .ui-toast { pointer-events: auto; display: flex; align-items: center; gap: 10px; padding: 10px 12px 10px 14px; border-radius: var(--ui-r-md); background: var(--ui-text);
  color: var(--ui-bg); box-shadow: var(--ui-elev-3); animation: ui-pop .22s var(--ui-ease); font-size: var(--ui-fs-md); }
__R__ .ui-toast.out { opacity: 0; transform: translateY(8px); transition: opacity .18s, transform .18s; }
__R__ .ui-toast-ic { width: 18px; height: 18px; border-radius: 50%; background: var(--ui-c-done-bar); color: #04210f; display: inline-flex; align-items: center; justify-content: center;
  font-size: 11px; font-weight: 800; flex: none; }
__R__ .ui-toast button { border: 0; background: transparent; color: inherit; cursor: pointer; font: inherit; padding: 2px 8px; border-radius: var(--ui-r-sm); }
__R__ .ui-toast-undo, __R__ .ui-toast-action { font-weight: 700 !important; text-decoration: underline; color: var(--ui-accent-hover) !important; filter: invert(1) hue-rotate(180deg); }
__R__ .ui-toast button:hover { background: rgba(128,128,128,.25); }
__R__ .ui-modal { position: fixed; inset: 0; z-index: 100001; display: flex; align-items: flex-start; justify-content: center; padding: 12vh var(--ui-sp-2) var(--ui-sp-2);
  background: rgba(8,12,20,.45); -webkit-backdrop-filter: blur(3px); backdrop-filter: blur(3px); animation: ui-pop .16s var(--ui-ease); }
__R__ .ui-pal, __R__ .ui-sheet { width: min(580px, 100%); max-height: 70vh; display: flex; flex-direction: column; border-radius: var(--ui-r-lg); background: var(--ui-bg);
  color: var(--ui-text); border: 1px solid var(--ui-border-strong); box-shadow: var(--ui-elev-3); overflow: hidden; }
__R__ .ui-pal-in { border: 0; border-bottom: 1px solid var(--ui-border); padding: 14px 16px; font-size: var(--ui-fs-lg); background: transparent; color: inherit; outline: none; }
__R__ .ui-pal-list { list-style: none; margin: 0; padding: 6px; overflow: auto; }
__R__ .ui-pal-list li { display: flex; align-items: center; gap: 10px; padding: 8px 10px; border-radius: var(--ui-r-sm); cursor: pointer; }
__R__ .ui-pal-list li[aria-selected="true"] { background: var(--ui-accent-soft); color: var(--ui-accent); }
__R__ .ui-pal-list .h { margin-left: auto; color: var(--ui-text-secondary); font-size: var(--ui-fs-sm); }
__R__ .ui-pal-foot { padding: 8px 14px; border-top: 1px solid var(--ui-border); font-size: var(--ui-fs-sm); color: var(--ui-text-secondary); display: flex; gap: 12px; }
__R__ .ui-sheet { padding: var(--ui-sp-2) var(--ui-sp-3); }
__R__ .ui-sheet h3 { margin: 0 0 var(--ui-sp-1); font-size: var(--ui-fs-lg); }
__R__ .ui-sheet dl { display: grid; grid-template-columns: auto 1fr; gap: 8px 16px; margin: 0; align-items: center; }
__R__ .ui-sheet dd { margin: 0; }
__R__ .ui-tour { position: absolute; top: var(--ui-sp-2); right: var(--ui-sp-2); width: min(340px, calc(100% - 32px)); z-index: 40; padding: var(--ui-sp-2);
  border-radius: var(--ui-r-lg); background: var(--ui-bg); color: var(--ui-text); border: 1px solid var(--ui-accent); box-shadow: var(--ui-elev-3); animation: ui-pop .22s var(--ui-ease); }
__R__ .ui-tour.ui-tour-inline { position: static; width: auto; max-width: 560px; margin: 0 0 var(--ui-sp-2); box-shadow: var(--ui-elev-1); }
__R__ .ui-tour h4 { margin: 0 0 4px; font-size: var(--ui-fs-lg); }
__R__ .ui-tour p { margin: 0 0 var(--ui-sp-2); color: var(--ui-text-secondary); line-height: 1.5; }
__R__ .ui-tour-foot { display: flex; gap: var(--ui-sp-1); align-items: center; }
__R__ .ui-tour-foot .n { margin-right: auto; color: var(--ui-text-tertiary); font-size: var(--ui-fs-sm); }
__R__ .ui-tour-foot button { border: 1px solid var(--ui-border-strong); background: var(--ui-bg); color: var(--ui-text); padding: 6px 12px; border-radius: var(--ui-r-sm); cursor: pointer; }
__R__ .ui-tour-foot button.go { background: var(--ui-accent); border-color: var(--ui-accent); color: var(--ui-on-accent); font-weight: 600; }
__R__ .ui-tour-hit { background-color: var(--ui-accent-soft) !important; box-shadow: inset 0 0 0 1px var(--ui-accent-soft); border-radius: var(--ui-r-sm); }
__R__[data-density="compact"] .slls-pv2fab-table td, __R__[data-density="compact"] .slls-pv2fab-table th { padding-top: 3px; padding-bottom: 3px; }
__R__[data-density="compact"] .ui-dense-pad { padding-top: 4px; padding-bottom: 4px; }
__R__[data-density="compact"] .slls-pv2fab-card { padding: 12px; margin-bottom: 12px; }
@media (prefers-reduced-motion: reduce) {
  __R__ *, __R__ *::before, __R__ *::after, .ui-toasts * { animation-duration: .001ms !important; animation-iteration-count: 1 !important; transition-duration: .001ms !important;
    scroll-behavior: auto !important; }
  __R__ .ui-skel::after { display: none; }
}
"""


def kit_css(root: str) -> str:
    """Opt-in component CSS (chips, charts, toasts, skeletons, palette, tour, tooltips,
    density, reduced-motion) scoped to ``root``. Pair with :func:`design_tokens_css`."""

    tones = "\n".join(
        f'{root} [data-tone="{n}"] {{ --tone-fg: var(--ui-c-{n}-fg); --tone-bg: var(--ui-c-{n}-bg); --tone-bar: var(--ui-c-{n}-bar); }}'
        for n in SEMANTIC_COLORS
    )
    return _KIT_CSS.replace("__TONES__", tones).replace("__R__", root)


KIT_JS: str = r"""
function sllsKit(root, opt) {
  opt = opt || {};
  const K = { seen: {}, mem: {}, n: 0 };
  const esc = (v) => String(v == null ? "" : v).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
  const num = (n) => Number(n || 0).toLocaleString();
  K.esc = esc;
  K.num = num;
  const reduce = () => { try { return !!(window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches); } catch (e) { return false; } };
  K.reduce = reduce;
  const ns = opt.storageKey || "sllsKit";
  K.get = (k, d) => {
    if (k in K.mem) return K.mem[k];
    try { const v = window.localStorage.getItem(ns + ":" + k); if (v != null) return JSON.parse(v); } catch (e) {}
    return d;
  };
  K.set = (k, v) => { K.mem[k] = v; try { window.localStorage.setItem(ns + ":" + k, JSON.stringify(v)); } catch (e) {} };

  const TONES = { execute: "execute", guided: "guided", "preserve/defer": "preserve", preserve: "preserve", gap: "gap", stretch: "stretch",
    needs_decision: "needs", needs: "needs", ready: "ready", approved: "approved", applied: "done", done: "done", blocked: "blocked", failed: "blocked",
    deferred: "deferred", excluded: "excluded", acknowledged: "acknowledged", noop: "deferred", hidden: "deferred", drifted: "needs", guided_landing: "guided" };
  K.tone = (name) => TONES[String(name == null ? "" : name).toLowerCase()] || "";
  K.chip = (text, name, title) => { const t = K.tone(name); return `<span class="ui-chip"${t ? ` data-tone="${t}"` : ""}${title ? ` title="${esc(title)}"` : ""}>${esc(text)}</span>`; };
  K.legend = (items) => `<div class="ui-legend">${items.map(([tone, label]) => `<span data-tone="${esc(K.tone(tone))}"><i></i>${esc(label)}</span>`).join("")}</div>`;
  // "What becomes what, and where": an icon tile, a Domain > Workspace > Item breadcrumb and
  // a source -> destination mapping row. Icons are trusted SVG; every text is escaped.
  K.ico = (svg, cls, size) => `<span class="ui-ico${size ? ` ${size}` : ""}${cls ? ` ${cls}` : ""}" aria-hidden="true">${svg || ""}</span>`;
  K.crumb = (parts, empty) => {
    const list = (parts || []).filter((p) => p && p.name);
    if (!list.length) return empty ? `<div class="ui-crumb"><span class="c none">${esc(empty)}</span></div>` : "";
    return `<div class="ui-crumb" aria-label="Lands in ${esc(list.map((p) => p.name).join(" \u203a "))}">${list.map((p, i) =>
      `${i ? '<span class="sep" aria-hidden="true">\u203a</span>' : ""}<span class="c${p.planned ? " new" : ""}" title="${esc(p.title || p.name)}">` +
      `${p.svg || ""}${esc(p.name)}${p.planned ? ' <span class="planned">new \u00b7 planned</span>' : ""}</span>`).join("")}</div>`;
  };
  K.mapObj = (o, side) => `<div class="ui-map-obj ${o.tone || ""}"><div class="ui-map-side">${esc(side)}</div><div class="ui-map-type">${esc(o.type || "")}</div>
    <div class="ui-map-name">${K.ico(o.svg, o.tone === "fab" ? "fab" : o.tone || "")}<span title="${esc(o.name)}">${esc(o.name)}</span></div>` +
    `${o.sub ? `<div class="ui-map-sub">${esc(o.sub)}</div>` : ""}${o.after || ""}</div>`;
  K.mapping = (from, to, arrow, sides) => `<div class="ui-map" data-testid="mapping-row">${K.mapObj(from, (sides || [])[0] || "In Purview")}` +
    `<div class="ui-map-arrow" role="img" aria-label="becomes">${arrow || "\u2192"}</div>${K.mapObj(to, (sides || [])[1] || "In Fabric")}</div>`;
  K.mini = (fromSvg, fromName, toSvg, toName, arrow) => `<span class="ui-mini">${fromSvg || ""}<span>${esc(fromName)}</span>${arrow || "\u2192"}${toSvg || ""}<span>${esc(toName)}</span></span>`;

  K.countUp = (scope) => {
    (scope || root).querySelectorAll("[data-count-up]").forEach((el) => {
      const to = Number(el.dataset.countUp), key = (el.dataset.countKey || "") + ":" + to;
      if (!isFinite(to)) return;
      el.textContent = num(to);
      if (K.seen[key] || reduce() || to < 2 || typeof requestAnimationFrame !== "function") { K.seen[key] = 1; return; }
      K.seen[key] = 1;
      const t0 = Date.now(), dur = 650;
      const step = () => {
        const p = Math.min(1, (Date.now() - t0) / dur), e = 1 - Math.pow(1 - p, 3);
        el.textContent = num(p < 1 ? Math.round(to * e) : to);
        if (p < 1 && el.isConnected) requestAnimationFrame(step);
      };
      requestAnimationFrame(step);
    });
  };

  // ---- inline SVG charts (no libraries) ----
  const sv = {};
  const aria = (o, parts) => esc((o.label || "Chart") + ": " + parts.filter((p) => p.n > 0).map((p) => `${p.label || p.tone} ${num(p.n)}`).join(", "));
  sv.defs = '<svg width="0" height="0" style="position:absolute" aria-hidden="true" focusable="false"><defs><pattern id="ui-hatch" width="6" height="6" patternUnits="userSpaceOnUse" ' +
      'patternTransform="rotate(45)"><rect width="6" height="6" fill="#8a8a8a"/><rect width="2.4" height="6" fill="#b8b8b8"/></pattern></defs></svg>';
  sv.stack = (parts, o) => {
    o = o || {};
    const h = o.h || 10, tot = parts.reduce((a, p) => a + (p.n || 0), 0) || 1;
    let x = 0;
    const rects = parts.filter((p) => p.n > 0).map((p) => {
      const w = Math.max(100 * p.n / tot, 0.7);
      const r = `<rect class="ui-fill" data-tone="${esc(K.tone(p.tone))}" x="${x.toFixed(2)}" y="0" width="${w.toFixed(2)}" height="${h}"><title>${esc(p.label || p.tone)}: ${num(p.n)}</title></rect>`;
      x += w;
      return r;
    }).join("");
    return `<svg class="ui-stack" viewBox="0 0 100 ${h}" preserveAspectRatio="none" role="img" aria-label="${aria(o, parts)}" style="height:${h}px">${rects}</svg>`;
  };
  sv.donut = (parts, o) => {
    o = o || {};
    const size = o.size || 132, th = o.thickness || 16, r = (size - th) / 2, c = 2 * Math.PI * r, tot = parts.reduce((a, p) => a + (p.n || 0), 0) || 1, mid = size / 2;
    let off = 0;
    const arcs = parts.filter((p) => p.n > 0).map((p) => {
      const len = c * p.n / tot;
      const a = `<circle class="ui-stroke" data-tone="${esc(K.tone(p.tone))}" cx="${mid}" cy="${mid}" r="${r}" fill="none" stroke-width="${th}" stroke-dasharray="${Math.max(len - 1.5,
          0.5).toFixed(2)} ${c.toFixed(2)}" stroke-dashoffset="${(-off).toFixed(2)}" transform="rotate(-90 ${mid} ${mid})"><title>${esc(p.label || p.tone)}: ${num(p.n)}</title></circle>`;
      off += len;
      return a;
    }).join("");
    return `<svg class="ui-donut" width="${size}" height="${size}" viewBox="0 0 ${size} ${size}" role="img" aria-label="${aria(o,
        parts)}"><circle class="ui-track" cx="${mid}" cy="${mid}" r="${r}" stroke-width="${th}"/>${arcs}<text class="ui-donut-n" x="${mid}" y="${mid}" text-anchor="middle" ` +
        `dy=".1em">${esc(o.center == null ? "" : o.center)}</text><text class="ui-donut-s" x="${mid}" y="${mid}" text-anchor="middle" dy="1.8em">${esc(o.sub || "")}</text></svg>`;
  };
  sv.ring = (frac, o) => {
    o = o || {};
    const size = o.size || 46, th = o.thickness || 5, r = (size - th) / 2, c = 2 * Math.PI * r, mid = size / 2, f = Math.max(0, Math.min(1, frac || 0));
    return `<svg class="ui-ring" width="${size}" height="${size}" viewBox="0 0 ${size} ${size}" role="img" aria-label="${esc(o.label || "Progress")}: ${Math.round(f * 100)}%"><circle ` +
        `class="ui-track" cx="${mid}" cy="${mid}" r="${r}" stroke-width="${th}"/><circle class="ui-stroke" data-tone="${esc(K.tone(o.tone || "done"))}" cx="${mid}" cy="${mid}" r="${r}" ` +
        `fill="none" stroke-width="${th}" stroke-linecap="round" stroke-dasharray="${(c * f).toFixed(2)} ${c.toFixed(2)}" transform="rotate(-90 ${mid} ${mid})"/><text x="${mid}" y="${mid}" ` +
        `text-anchor="middle" dy=".35em">${Math.round(f * 100)}%</text></svg>`;
  };
  sv.spark = (values, o) => {
    o = o || {};
    if (!values || values.length < 2) return "";
    const w = 84, h = 24, mn = Math.min.apply(null, values), mx = Math.max.apply(null, values), span = mx - mn || 1;
    const pts = values.map((v, i) => [2 + (w - 4) * i / (values.length - 1), h - 3 - (h - 6) * (v - mn) / span]);
    const line = pts.map((p) => p[0].toFixed(1) + "," + p[1].toFixed(1)).join(" "), last = pts[pts.length - 1];
    return `<svg class="ui-spark" data-tone="${esc(K.tone(o.tone || "done"))}" viewBox="0 0 ${w} ${h}" role="img" aria-label="${esc(o.label || "Trend")}: ${num(values[0])} ` +
        `to ${num(values[values.length - 1])}"><path class="ui-spark-area ui-fill" d="M2,${h} L${line.replace(/ /g,
        " L")} L${w - 2},${h} Z"/><polyline class="ui-spark-line ui-stroke" points="${line}"/><circle class="ui-fill" cx="${last[0].toFixed(1)}" cy="${last[1].toFixed(1)}" r="2.6"/></svg>`;
  };
  // rows: [{key,label}], cols: [{key,label,tone}], get(row,col) -> count, o.attrs(row,col) -> extra attributes
  sv.heat = (rows, cols, get, o) => {
    o = o || {};
    const lw = o.labelW || 150, cw = o.cellW || 66, ch = o.cellH || 26, hh = 22;
    let mx = 0;
    rows.forEach((r) => cols.forEach((c) => { mx = Math.max(mx, get(r, c) || 0); }));
    const width = lw + cw * cols.length, height = hh + ch * rows.length;
    let out = cols.map((c, j) => `<text x="${lw + cw * j + cw / 2}" y="14" text-anchor="middle">${esc(c.label)}</text>`).join("");
    rows.forEach((r, i) => {
      const y = hh + ch * i, label = String(r.label);
      out += `<text x="${lw - 8}" y="${y + ch / 2 + 4}" text-anchor="end">${esc(label.length > 24 ? label.slice(0, 23) + "\u2026" : label)}<title>${esc(label)}</title></text>`;
      cols.forEach((c, j) => {
        const v = get(r, c) || 0, x = lw + cw * j;
        const op = v ? 0.12 + 0.5 * Math.sqrt(v / (mx || 1)) : 0;
        out += `<rect class="ui-fill" data-tone="${esc(K.tone(c.tone))}" x="${x + 1}" y="${y + 1}" width="${cw - 2}" height="${ch - 2}" rx="5" ` +
            `fill-opacity="${v ? op.toFixed(2) : 0}" ${v ? "" : 'style="fill:var(--ui-bg-secondary);fill-opacity:.6"'} ${v && o.attrs ? o.attrs(r,
            c) : ""}><title>${esc(label)} \u00b7 ${esc(c.label)}: ${num(v)}</title></rect>${v ? `<text class="ui-heat-n" x="${x + cw / 2}" ` +
            `y="${y + ch / 2 + 4}">${v >= 10000 ? Math.round(v / 1000) + "k" : num(v)}</text>` : ""}`;
      });
    });
    return `<svg class="ui-heat" viewBox="0 0 ${width} ${height}" role="img" aria-label="${esc(o.label || "Heat map")}">${out}</svg>`;
  };
  K.svg = sv;

  // ---- skeletons and empty states ----
  K.skeleton = (n) => '<div role="status" aria-busy="true" aria-label="Loading">' + Array.from({ length: n || 3 }, (_,
      i) => `<div class="ui-skel ${i % 3 === 1 ? "w80" : i % 3 === 2 ? "w60" : ""}"></div>`).join("") + "</div>";
  const ART = {
    inbox: '<svg viewBox="0 0 72 72" aria-hidden="true"><circle class="ui-ill-a" cx="36" cy="38" r="28"/><path class="ui-ill-c" d="M14 40l8-16h28l8 16v14a4 4 0 0 1-4 4H18a4 4 0 0 1-4-4z"/>' +
        '<path class="ui-ill-b" d="M14 40h14l3 6h10l3-6h14"/></svg>',
    done: '<svg viewBox="0 0 72 72" aria-hidden="true"><circle class="ui-ill-a" cx="36" cy="36" r="28"/><circle class="ui-ill-c" cx="36" cy="36" r="19"/><path class="ui-ill-b" d="M27 37l7 ' +
        '7 12-14"/></svg>',
    search: '<svg viewBox="0 0 72 72" aria-hidden="true"><circle class="ui-ill-a" cx="36" cy="36" r="28"/><circle class="ui-ill-c" cx="32" cy="32" r="14"/><path class="ui-ill-b" d="M42 ' +
        '42l12 12M26 30a7 7 0 0 1 6-6"/></svg>',
    clock: '<svg viewBox="0 0 72 72" aria-hidden="true"><circle class="ui-ill-a" cx="36" cy="36" r="28"/><circle class="ui-ill-c" cx="36" cy="36" r="19"/><path class="ui-ill-b" d="M36 ' +
        '25v12l8 5"/></svg>',
    agent: '<svg viewBox="0 0 72 72" aria-hidden="true"><circle class="ui-ill-a" cx="36" cy="36" r="28"/><rect class="ui-ill-c" x="20" y="26" width="32" height="24" rx="8"/><path ' +
        'class="ui-ill-b" d="M36 26v-7M30 38v2M42 38v2M31 45h10"/><circle class="ui-ill-b" cx="36" cy="17" r="2"/></svg>',
    play: '<svg viewBox="0 0 72 72" aria-hidden="true"><circle class="ui-ill-a" cx="36" cy="36" r="28"/><circle class="ui-ill-c" cx="36" cy="36" r="19"/><path class="ui-ill-b" d="M31 27l15 ' +
        '9-15 9z"/></svg>',
  };
  K.empty = (kind, title, hint) => `<div class="ui-empty">${ART[kind] || ART.inbox}<div class="ui-empty-t">${esc(title)}</div>${hint ? `<div class="ui-empty-h">${esc(hint)}</div>` : ""}</div>`;
  K.nba = (title, label, attrs) => `<div class="ui-nba" role="region" aria-label="Next best action"><div class="ui-nba-ic" aria-hidden="true">\u2192</div><div class="ui-nba-b"><div ` +
      `class="ui-nba-k">Next best action</div><div class="ui-nba-t">${title}</div></div><button type="button" class="ui-nba-go" ${attrs || ""}>${esc(label)}</button></div>`;

  // ---- toast with Undo ----
  K.toast = (msg, o) => {
    o = o || {};
    let h = root.querySelector(".ui-toasts");
    if (!h) { h = document.createElement("div"); h.className = "ui-toasts"; h.setAttribute("role", "status"); h.setAttribute("aria-live", "polite"); root.appendChild(h); }
    // The same message again within moments is one toast, not a stack of copies.
    const twin = [...h.children].find((x) => !x.classList.contains("out") && x.dataset.msg === String(msg) && Date.now() - (x.bornAt || 0) < 2000);
    if (twin) return twin;
    const el = document.createElement("div");
    el.className = "ui-toast";
    el.dataset.msg = String(msg);
    el.bornAt = Date.now();
    el.innerHTML = `<span class="ui-toast-ic" aria-hidden="true">\u2713</span><span>${esc(msg)}</span>` +
        `${o.action ? `<button type="button" class="ui-toast-action">${esc(o.action.label || "View")}</button>` : ""}` +
        `${o.undo ? '<button type="button" class="ui-toast-undo">Undo</button>' : ""}<button ` +
        `type="button" class="ui-toast-x" aria-label="Dismiss">\u00d7</button>`;
    const kill = () => { if (!el.isConnected) return; el.classList.add("out"); setTimeout(() => el.remove(), reduce() ? 0 : 180); };
    el.querySelector(".ui-toast-x").onclick = kill;
    if (o.undo) el.querySelector(".ui-toast-undo").onclick = () => { kill(); try { o.undo(); } catch (e) {} };
    if (o.action) el.querySelector(".ui-toast-action").onclick = () => { kill(); o.action.run(); };
    if (o.undo) el.dataset.undo = "1";
    h.appendChild(el);
    // Over the limit, plain messages go first so an Undo stays reachable.
    while (h.children.length > 3) (h.querySelector(".ui-toast:not([data-undo])") || h.firstChild).remove();
    // The countdown pauses while the person hovers or focuses the toast, and while
    // o.hold() says the work it reports has not finished.
    const duration = o.ms || (o.undo ? 30000 : 4000);
    let left = duration;
    const message = el.children[1];
    el.updateMessage = (next) => {
      if (!el.isConnected || el.classList.contains("out")) return false;
      el.dataset.msg = message.textContent = String(next);
      left = duration;
      return true;
    };
    const tick = () => {
      if (!el.isConnected) return;
      const paused = el.matches(":hover") || el.contains(document.activeElement) || (o.hold && o.hold());
      if (!paused) left -= 250;
      if (left <= 0) kill(); else setTimeout(tick, 250);
    };
    setTimeout(tick, 250);
    el.kill = kill;
    return el;
  };

  // ---- dialogs: palette, cheat sheet, tour ----
  const modal = (inner, label, cls) => {
    const prev = document.activeElement;
    const w = document.createElement("div");
    w.className = "ui-modal";
    w.innerHTML = `<div class="${cls}" role="dialog" aria-modal="true" aria-label="${esc(label)}">${inner}</div>`;
    root.appendChild(w);
    const close = () => { w.remove(); if (prev && prev.focus && prev.isConnected) prev.focus(); };
    w.addEventListener("mousedown", (e) => { if (e.target === w) close(); });
    w.addEventListener("keydown", (e) => {
      if (e.key === "Escape") { e.stopPropagation(); close(); return; }
      if (e.key === "Tab") {
        const f = [...w.querySelectorAll("button,input,[href],select,textarea")].filter((x) => !x.disabled);
        if (!f.length) return;
        const i = f.indexOf(document.activeElement), n = e.shiftKey ? (i <= 0 ? f.length - 1 : i - 1) : (i === f.length - 1 ? 0 : i + 1);
        e.preventDefault(); f[n].focus();
      }
    });
    return { w, close };
  };
  K.open = (cls) => !!root.querySelector(cls);
  K.palette = (commands) => {
    if (root.querySelector(".ui-pal")) return;
    const id = "ui-pal-" + (++K.n);
    const m = modal(`<input class="ui-pal-in" role="combobox" aria-expanded="true" aria-controls="${id}" aria-autocomplete="list" aria-label="Command" placeholder="Type a command or ` +
        `search\u2026"><ul class="ui-pal-list" id="${id}" role="listbox"></ul><div class="ui-pal-foot"><span><span class="ui-kbd">\u2191</span> <span class="ui-kbd">\u2193</span> ` +
        `move</span><span><span class="ui-kbd">Enter</span> run</span><span><span class="ui-kbd">Esc</span> close</span></div>`, "Command palette", "ui-pal");
    const input = m.w.querySelector("input"), list = m.w.querySelector("ul");
    let shown = [], at = 0;
    const paint = () => {
      const words = input.value.toLowerCase().split(/\s+/).filter(Boolean);
      shown = commands.filter((c) => { const t = (c.label + " " + (c.hint || "")).toLowerCase(); return words.every((x) => t.includes(x)); }).slice(0, 40);
      at = Math.min(at, Math.max(shown.length - 1, 0));
      list.innerHTML = shown.length ? shown.map((c, i) => `<li role="option" id="${id}-${i}" data-i="${i}" aria-selected="${i === at}">${esc(c.label)}<span ` +
          `class="h">${esc(c.hint || "")}</span></li>`).join("") : '<li role="option" aria-selected="false">No matching command</li>';
      input.setAttribute("aria-activedescendant", shown.length ? `${id}-${at}` : "");
      const sel = list.querySelector('[aria-selected="true"]'); if (sel && sel.scrollIntoView) sel.scrollIntoView({ block: "nearest" });
    };
    const run = (i) => { const c = shown[i]; if (!c) return; m.close(); try { c.run(); } catch (e) {} };
    input.addEventListener("input", () => { at = 0; paint(); });
    input.addEventListener("keydown", (e) => {
      if (e.key === "ArrowDown") { e.preventDefault(); at = Math.min(at + 1, shown.length - 1); paint(); }
      else if (e.key === "ArrowUp") { e.preventDefault(); at = Math.max(at - 1, 0); paint(); }
      else if (e.key === "Enter") { e.preventDefault(); run(at); }
    });
    list.addEventListener("click", (e) => { const li = e.target.closest("li[data-i]"); if (li) run(Number(li.dataset.i)); });
    paint(); input.focus();
  };
  K.sheet = (rows, title) => {
    if (root.querySelector(".ui-sheet")) return;
    const m = modal(`<h3>${esc(title || "Keyboard shortcuts")}</h3><dl>${rows.map(([k,
        d]) => `<dt>${k.split(" ").map((x) => `<span class="ui-kbd">${esc(x)}</span>`).join(" ")}</dt><dd>${esc(d)}</dd>`).join("")}</dl><div class="ui-tour-foot" style="margin-top:16px">` +
        `<span class="n">Esc to close</span><button type="button" class="go" data-ui-close>Close</button></div>`, title || "Keyboard shortcuts", "ui-sheet");
    m.w.querySelector("[data-ui-close]").onclick = m.close;
    m.w.querySelector("[data-ui-close]").focus();
  };
  K.tour = (steps, o) => {
    o = o || {};
    const key = o.key || "tour-done";
    if (!o.force && K.get(key, false)) return false;
    if (root.querySelector(".ui-tour")) return true;
    let i = 0, hit = null;
    const card = document.createElement("div");
    card.className = "ui-tour"; card.setAttribute("role", "dialog"); card.setAttribute("aria-label", "Quick tour");
    // In a container, the card takes its place in the flow and never covers the tool.
    const inline = !!(o.container && root.contains(o.container));
    if (inline) { card.classList.add("ui-tour-inline"); o.container.prepend(card); } else root.appendChild(card);
    const onKey = (e) => { if (e.key === "Escape") { e.stopPropagation(); end(true); } };
    const onDown = (e) => { if (!card.contains(e.target)) end(true); };
    const end = (remember) => {
      if (hit) hit.classList.remove("ui-tour-hit");
      card.remove();
      root.removeEventListener("keydown", onKey, true);
      root.removeEventListener("mousedown", onDown, true);
      K.tourClose = null;
      if (remember) K.set(key, true);
    };
    root.addEventListener("keydown", onKey, true);
    root.addEventListener("mousedown", onDown, true);
    K.tourClose = () => end(true);
    // Inside the tool, next to what it describes; a notebook page has no fixed corner of its own.
    const place = () => {
      if (inline) return;
      const rr = root.getBoundingClientRect(), w = card.offsetWidth || 340;
      const hr = hit ? hit.getBoundingClientRect() : null;
      if (!hr || !rr.width) { card.style.top = ""; card.style.left = ""; card.style.right = ""; return; }
      const left = Math.max(16, Math.min(hr.left - rr.left, rr.width - w - 16));
      card.style.top = Math.max(8, hr.bottom - rr.top + 10) + "px";
      card.style.left = left + "px";
      card.style.right = "auto";
    };
    const show = () => {
      if (hit) hit.classList.remove("ui-tour-hit");
      const s = steps[i];
      hit = s.sel ? root.querySelector(s.sel) : null;
      if (hit) { hit.classList.add("ui-tour-hit"); if (!inline && hit.scrollIntoView) hit.scrollIntoView({ block: "nearest" }); }
      card.innerHTML = `<h4>${esc(s.title)}</h4><p>${esc(s.text)}</p><div class="ui-tour-foot"><span class="n">${i + 1} of ${steps.length}</span><button type="button" data-t="skip">Skip ` +
          `tour</button>${i ? '<button type="button" data-t="back">Back</button>' : ""}<button type="button" class="go" data-t="next">${i === steps.length - 1 ? "Done" : "Next"}</button></div>`;
      place();
      card.querySelector(".go").focus();
    };
    card.addEventListener("click", (e) => {
      const t = e.target.closest("[data-t]"); if (!t) return;
      if (t.dataset.t === "skip") end(true);
      else if (t.dataset.t === "back") { i = Math.max(0, i - 1); show(); }
      else if (i === steps.length - 1) end(true); else { i += 1; show(); }
    });
    show();
    return true;
  };

  // ---- keyboard: handler(name, event); Ctrl+K -> "palette"; ignores typing in fields ----
  K.keys = (handler) => {
    if (!root.hasAttribute("tabindex")) root.setAttribute("tabindex", "-1");
    root.addEventListener("mousedown", () => {
      setTimeout(() => {
        const a = document.activeElement;
        if (!a || a === document.body || !root.contains(a)) { try { root.focus({ preventScroll: true }); } catch (e) {} }
      }, 0);
    });
    const handled = (e, r) => { if (r) { e.preventDefault(); e.stopPropagation(); } };
    root.addEventListener("keydown", (e) => {
      if (e.target && e.target.closest && e.target.closest(".ui-modal,.ui-tour")) return;
      const typing = e.target && e.target.closest && e.target.closest("input,textarea,select,[contenteditable]");
      if ((e.ctrlKey || e.metaKey) && String(e.key).toLowerCase() === "k") { e.preventDefault(); handler("palette", e); return; }
      if (typing) { if (e.key === "Escape") handler("escape", e); return; }
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      handled(e, handler(e.key, e));
    });
  };

  // ---- density, sliding tab underline, collapse ----
  K.density = (v) => { if (v) { root.setAttribute("data-density", v); K.set("density", v); } return root.getAttribute("data-density") || "comfortable"; };
  root.setAttribute("data-density", K.get("density", "comfortable"));
  K.tabline = (tabs) => {
    if (!tabs) return;
    tabs.classList.add("ui-tabs");
    const a = tabs.querySelector(".active");
    let ln = tabs.querySelector(".ui-tabline");
    if (!ln) { ln = document.createElement("span"); ln.className = "ui-tabline"; ln.setAttribute("aria-hidden", "true"); tabs.appendChild(ln); }
    if (!a) { ln.style.opacity = "0"; return; }
    const l = a.offsetLeft, w = a.offsetWidth;
    if (K.tl && !reduce()) { ln.style.transition = "none"; ln.style.left = K.tl.l + "px"; ln.style.width = K.tl.w + "px"; void ln.offsetWidth; ln.style.transition = ""; }
    ln.style.left = l + "px"; ln.style.width = w + "px";
    K.tl = { l, w };
  };
  K.leave = (el, done) => { if (!el || reduce()) { done(); return; } el.classList.add("ui-leave"); setTimeout(done, 170); };
  return K;
}
"""


def _HTML(html: str):
    from IPython.display import HTML

    return HTML(html)
