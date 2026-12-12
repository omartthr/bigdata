"""Jupyter Notebook çıktıları için şık HTML KPI kartları ve stilize tablolar."""

from __future__ import annotations

import html
from typing import Any

import numpy as np
import pandas as pd
from IPython.display import HTML, display


def show_kpis(items: list[tuple[str, str, str] | tuple[str, str]], title: str | None = None) -> None:
    """Özet metrikleri yan yana okunaklı KPI kartları olarak gösterir.

    items: [(etiket, deger), ...] veya [(etiket, deger, alt_aciklama), ...]
    """
    cards_html = []
    for item in items:
        label = html.escape(str(item[0]))
        value = html.escape(str(item[1]))
        sub = html.escape(str(item[2])) if len(item) > 2 and item[2] else ""
        sub_html = f'<div style="font-size:11px;color:#64748b;margin-top:3px;">{sub}</div>' if sub else ""
        cards_html.append(
            f"""
            <div style="flex:1 1 160px;background:#ffffff;border:1px solid #cbd5e1;
                        border-top:4px solid #2563eb;border-radius:8px;padding:12px 14px;
                        box-shadow:0 1px 3px rgba(15,23,42,0.06);">
                <div style="font-size:11.5px;font-weight:600;color:#475569;text-transform:uppercase;letter-spacing:0.3px;">{label}</div>
                <div style="font-size:20px;font-weight:700;color:#0f172a;margin-top:4px;">{value}</div>
                {sub_html}
            </div>
            """
        )

    title_html = (
        f'<div style="font-size:14px;font-weight:700;color:#1e293b;margin:4px 0 8px 0;">{html.escape(title)}</div>'
        if title
        else ""
    )
    wrapper = f"""
    <div style="margin:8px 0 14px 0;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;">
        {title_html}
        <div style="display:flex;flex-wrap:wrap;gap:10px;">
            {''.join(cards_html)}
        </div>
    </div>
    """
    display(HTML(wrapper))


def show_table(
    df: pd.DataFrame,
    title: str | None = None,
    subtitle: str | None = None,
    max_rows: int = 25,
    highlight_first: bool = False,
) -> None:
    """Pandas DataFrame'i ASCII metin yerine temiz, renkli HTML tablosu olarak gösterir."""
    pdf = df.head(max_rows).copy()

    def _fmt(v: Any) -> str:
        if v is None or (isinstance(v, float) and np.isnan(v)):
            return "—"
        if isinstance(v, (bool, np.bool_)):
            return "Evet" if v else "Hayır"
        if isinstance(v, (int, np.integer)):
            return f"{int(v):,}"
        if isinstance(v, (float, np.floating)):
            v = float(v)
            if abs(v) >= 10:
                return f"{v:,.2f}"
            s = f"{v:.4f}".rstrip("0")
            whole, _, frac = s.partition(".")
            return f"{whole}.{frac.ljust(2, '0')}"
        return html.escape(str(v))

    headers = "".join(
        f'<th style="background:#1e293b;color:#ffffff;padding:8px 10px;text-align:left;'
        f'font-size:12px;font-weight:600;white-space:nowrap;border-bottom:2px solid #0f172a;">'
        f'{html.escape(str(col))}</th>'
        for col in pdf.columns
    )

    body_rows = []
    for r_idx, row in enumerate(pdf.itertuples(index=False, name=None)):
        if highlight_first and r_idx == 0:
            bg = "#dcfce7"
            fw = "600"
        else:
            bg = "#ffffff" if r_idx % 2 == 0 else "#f8fafc"
            fw = "400"
        cells = "".join(
            f'<td style="padding:7px 10px;font-size:12.5px;color:#0f172a;font-weight:{fw};'
            f'border-bottom:1px solid #e2e8f0;white-space:nowrap;">{_fmt(val)}</td>'
            for val in row
        )
        body_rows.append(f'<tr style="background:{bg};">{cells}</tr>')

    title_html = (
        f'<div style="font-size:14px;font-weight:700;color:#1e293b;margin-bottom:2px;">{html.escape(title)}</div>'
        if title
        else ""
    )
    sub_html = (
        f'<div style="font-size:12px;color:#64748b;margin-bottom:8px;">{html.escape(subtitle)}</div>'
        if subtitle
        else ""
    )

    table_html = f"""
    <div style="margin:10px 0 16px 0;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;">
        {title_html}
        {sub_html}
        <div style="overflow-x:auto;border:1px solid #cbd5e1;border-radius:8px;box-shadow:0 1px 3px rgba(15,23,42,0.06);">
            <table style="border-collapse:collapse;width:100%;background:#ffffff;">
                <thead><tr>{headers}</tr></thead>
                <tbody>{''.join(body_rows)}</tbody>
            </table>
        </div>
    </div>
    """
    display(HTML(table_html))


def show_schema_table(spark_df, title: str = "Veri Şeması", descriptions: dict[str, str] | None = None) -> None:
    """Spark DataFrame şemasını ASCII tree yerine temiz HTML tablosu olarak gösterir."""
    desc_map = descriptions or {}
    rows = []
    for i, field in enumerate(spark_df.schema.fields, start=1):
        rows.append(
            {
                "#": i,
                "Sütun Adı": field.name,
                "Veri Tipi": field.dataType.simpleString(),
                "Boş Olabilir (Nullable)": "Evet" if field.nullable else "Hayır",
                "Açıklama": desc_map.get(field.name, "—"),
            }
        )
    show_table(pd.DataFrame(rows), title=title, max_rows=50)
