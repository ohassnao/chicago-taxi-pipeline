"""Couche d'exposition : lit les tables Delta Gold dans MinIO (sans Spark) et les sert à la BI."""

from __future__ import annotations

import os
from datetime import datetime, timezone

import altair as alt
import duckdb
import pandas as pd
import streamlit as st
from deltalake import DeltaTable

GOLD_TABLES = ["daily_revenue", "trip_duration_by_hour", "top_pickup_areas", "payment_type_breakdown"]
STORAGE_OPTIONS = {
    "AWS_ENDPOINT_URL": os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
    "AWS_ACCESS_KEY_ID": os.getenv("MINIO_ROOT_USER", "minioadmin"),
    "AWS_SECRET_ACCESS_KEY": os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
}
PRIMARY = "#2F5FD0"
ACCENT = "#B7891A"
WEEKDAYS_FR = {
    "Monday": "Lundi", "Tuesday": "Mardi", "Wednesday": "Mercredi", "Thursday": "Jeudi",
    "Friday": "Vendredi", "Saturday": "Samedi", "Sunday": "Dimanche",
}
MONTHS_FR = ["janv.", "févr.", "mars", "avr.", "mai", "juin", "juil.", "août", "sept.", "oct.", "nov.", "déc."]

st.set_page_config(page_title="Chicago Taxi · KPIs Gold", page_icon=":material/local_taxi:", layout="wide")
st.markdown(
    """
    <style>
      .block-container { padding-top: 2.2rem; padding-bottom: 2rem; max-width: 1400px; }
      [data-testid="stMetricValue"] { font-size: 1.85rem; font-weight: 600; }
      [data-testid="stMetricLabel"] p { font-size: 0.82rem; text-transform: uppercase; letter-spacing: .04em;
                                        color: #475569; }
      h3 { margin-top: .4rem; }
    </style>
    """,
    unsafe_allow_html=True,
)


# --------------------------------------------------------------------------- données


@st.cache_data(ttl=60)
def load_table(name: str) -> pd.DataFrame | None:
    try:
        df = DeltaTable(f"s3://gold/{name}", storage_options=STORAGE_OPTIONS).to_pandas()
    except Exception:  # table pas encore produite par le DAG
        return None
    # Les colonnes decimal arrivent en objets Decimal : conversion pour les calculs et graphiques
    for col in df.columns:
        if df[col].dtype == object and len(df) and type(df[col].iloc[0]).__name__ == "Decimal":
            df[col] = df[col].astype(float)
    return df


@st.cache_data(ttl=60)
def last_update() -> datetime | None:
    try:
        ts = DeltaTable("s3://gold/daily_revenue", storage_options=STORAGE_OPTIONS).history(1)[0]["timestamp"]
        return datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
    except Exception:
        return None


def fr_number(value: float, decimals: int = 0) -> str:
    """1415235.4 -> '1 415 235' (séparateurs français, espace fine insécable)."""
    text = f"{value:,.{decimals}f}"
    return text.replace(",", " ").replace(".", ",")


def fr_money(value: float) -> str:
    if abs(value) >= 1_000_000:
        return f"{fr_number(value / 1_000_000, 1)} M$"
    if abs(value) >= 10_000:
        return f"{fr_number(value / 1_000, 0)} k$"
    return f"{fr_number(value, 2)} $"


def fr_date(d) -> str:
    return f"{d.day} {MONTHS_FR[d.month - 1]} {d.year}"


def period_tile(start, end) -> tuple[str, str]:
    """Libellé et valeur courts pour la tuile Période (la valeur doit tenir dans une colonne étroite)."""
    if start.year == end.year:
        return f"Période {start.year}", f"{start:%d/%m} → {end:%d/%m}"
    return "Période", f"{start:%m/%y} → {end:%m/%y}"


tables = {name: load_table(name) for name in GOLD_TABLES}

# --------------------------------------------------------------------------- en-tête

st.title("Chicago Taxi Trips · KPIs")
if any(df is None for df in tables.values()):
    st.info(
        "Les tables Gold ne sont pas encore disponibles. Déclenchez le DAG `chicago_taxi_pipeline` "
        "dans Airflow (http://localhost:8080), puis rafraîchissez cette page.",
        icon=":material/hourglass_top:",
    )
    st.stop()

daily = tables["daily_revenue"].copy()
daily["trip_date"] = pd.to_datetime(daily["trip_date"])
daily = daily.sort_values("trip_date")
start, end = daily["trip_date"].min().date(), daily["trip_date"].max().date()
updated = last_update()

st.caption(
    f"Source : Chicago Open Data, *Taxi Trips 2013-2023* · couche Gold (Delta Lake sur MinIO) · "
    f"du {fr_date(start)} au {fr_date(end)} ({len(daily)} jours)"
    + (f" · Gold mis à jour le {updated:%d/%m/%Y à %H:%M} UTC" if updated else "")
)

# --------------------------------------------------------------------------- KPIs

trips = daily["nb_trips"].sum()
revenue = daily["total_revenue"].sum()
tip_rate = daily["total_tips"].sum() / daily["total_fare"].sum()
avg_minutes = (daily["avg_trip_minutes"] * daily["nb_trips"]).sum() / trips
period_label, period_value = period_tile(start, end)

k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Trajets", fr_number(trips), help=f"{fr_number(trips / len(daily))} trajets par jour en moyenne", border=True)
k2.metric("Revenu total", fr_money(revenue), help=f"{fr_number(revenue, 2)} $ (trip_total)", border=True)
k3.metric("Ticket moyen", fr_money(revenue / trips), help=f"Durée moyenne : {fr_number(avg_minutes, 1)} min",
          border=True)
k4.metric("Taux de pourboire", f"{fr_number(tip_rate * 100, 1)} %", help="Pourboires / tarifs", border=True)
k5.metric(period_label, period_value, help=f"Du {fr_date(start)} au {fr_date(end)}", border=True)

# --------------------------------------------------------------------------- activité quotidienne

st.subheader("Activité quotidienne")
metrics = {"Revenu": ("total_revenue", "Revenu ($)", ",.0f"), "Trajets": ("nb_trips", "Trajets", ",.0f"),
           "Ticket moyen": ("avg_trip_total", "Ticket moyen ($)", ",.2f")}
choice = st.segmented_control("Indicateur", list(metrics), default="Revenu", label_visibility="collapsed") or "Revenu"
col, title, fmt = metrics[choice]
daily["rolling"] = daily[col].rolling(7, min_periods=1).mean()

date_axis = alt.Axis(format="%d/%m", labelAngle=0, tickCount=13, labelOverlap="greedy")
base = alt.Chart(daily).encode(x=alt.X("trip_date:T", title=None, axis=date_axis))
area = base.mark_area(color=PRIMARY, opacity=0.12, line={"color": PRIMARY, "strokeWidth": 1.2}).encode(
    y=alt.Y(f"{col}:Q", title=title, axis=alt.Axis(format="~s")),
    tooltip=[alt.Tooltip("trip_date:T", title="Jour", format="%a %d/%m/%Y"),
             alt.Tooltip(f"{col}:Q", title=title, format=fmt)],
)
trend = base.mark_line(color=ACCENT, strokeWidth=2.5).encode(y="rolling:Q")
st.altair_chart((area + trend).properties(height=280), width="stretch")
st.caption("Bleu : valeur journalière · Or : moyenne mobile 7 jours. Les creux réguliers correspondent aux week-ends.")

# --------------------------------------------------------------------------- zones et paiements

left, right = st.columns([3, 2], gap="large")
with left:
    st.subheader("Top 10 des zones de prise en charge")
    zones = tables["top_pickup_areas"].sort_values("rank").head(10)
    bars = alt.Chart(zones).mark_bar(color=PRIMARY, cornerRadiusEnd=3).encode(
        x=alt.X("nb_trips:Q", title="Trajets", axis=alt.Axis(format="~s")),
        y=alt.Y("pickup_area_name:N", sort="-x", title=None),
        tooltip=[alt.Tooltip("pickup_area_name:N", title="Zone"),
                 alt.Tooltip("nb_trips:Q", title="Trajets", format=","),
                 alt.Tooltip("share_of_trips:Q", title="Part du trafic", format=".1%"),
                 alt.Tooltip("total_revenue:Q", title="Revenu ($)", format=",.0f"),
                 alt.Tooltip("avg_trip_total:Q", title="Ticket moyen ($)", format=",.2f")],
    )
    labels = bars.mark_text(align="left", dx=4, color="#334155").encode(
        text=alt.Text("share_of_trips:Q", format=".1%")
    )
    st.altair_chart((bars + labels).properties(height=320), width="stretch")

with right:
    st.subheader("Moyens de paiement")
    pay = tables["payment_type_breakdown"].copy()
    pay["share"] = pay["nb_trips"] / pay["nb_trips"].sum()
    pay_bars = alt.Chart(pay).mark_bar(color=PRIMARY, cornerRadiusEnd=3).encode(
        x=alt.X("share:Q", title="Part des trajets", axis=alt.Axis(format="%")),
        y=alt.Y("payment_type:N", sort="-x", title=None),
        tooltip=[alt.Tooltip("payment_type:N", title="Paiement"),
                 alt.Tooltip("nb_trips:Q", title="Trajets", format=","),
                 alt.Tooltip("share:Q", title="Part", format=".1%"),
                 alt.Tooltip("total_revenue:Q", title="Revenu ($)", format=",.0f"),
                 alt.Tooltip("avg_tip:Q", title="Pourboire moyen ($)", format=".2f")],
    )
    pay_labels = pay_bars.mark_text(align="left", dx=4, color="#334155").encode(text=alt.Text("share:Q", format=".1%"))
    st.altair_chart((pay_bars + pay_labels).properties(height=320), width="stretch")

# --------------------------------------------------------------------------- heatmap jour x heure

st.subheader("Profil horaire de la semaine")
by_hour = tables["trip_duration_by_hour"].copy()
by_hour["jour"] = by_hour["day_of_week"].map(WEEKDAYS_FR)
heat_metrics = {"Volume de trajets": ("nb_trips", "Trajets", ",", "blues"),
                "Durée moyenne (min)": ("avg_trip_minutes", "Durée moy. (min)", ".1f", "goldorange"),
                "Vitesse moyenne (mph)": ("avg_speed_mph", "Vitesse (mph)", ".1f", "greens")}
heat_choice = st.segmented_control("Mesure", list(heat_metrics), default="Volume de trajets",
                                   label_visibility="collapsed") or "Volume de trajets"
hcol, htitle, hfmt, scheme = heat_metrics[heat_choice]
heatmap = alt.Chart(by_hour).mark_rect(cornerRadius=2, stroke="white", strokeWidth=1).encode(
    x=alt.X("trip_hour:O", title="Heure de prise en charge", axis=alt.Axis(labelAngle=0)),
    y=alt.Y("jour:N", sort=list(WEEKDAYS_FR.values()), title=None),
    color=alt.Color(f"{hcol}:Q", title=htitle, scale=alt.Scale(scheme=scheme)),
    tooltip=[alt.Tooltip("jour:N", title="Jour"), alt.Tooltip("trip_hour:O", title="Heure"),
             alt.Tooltip("nb_trips:Q", title="Trajets", format=","),
             alt.Tooltip("avg_trip_minutes:Q", title="Durée moy. (min)", format=".1f"),
             alt.Tooltip("median_trip_minutes:Q", title="Durée médiane (min)", format=".1f"),
             alt.Tooltip("avg_speed_mph:Q", title="Vitesse (mph)", format=".1f")],
)
st.altair_chart(heatmap.properties(height=260), width="stretch")

# --------------------------------------------------------------------------- tables détaillées

st.subheader("Données détaillées")
t_zones, t_pay, t_daily = st.tabs(["Top zones", "Moyens de paiement", "Activité quotidienne"])
with t_zones:
    st.dataframe(
        tables["top_pickup_areas"],
        hide_index=True,
        width="stretch",
        column_config={
            "rank": st.column_config.NumberColumn("Rang", width="small"),
            "pickup_community_area": st.column_config.NumberColumn("Code zone", width="small"),
            "pickup_area_name": st.column_config.TextColumn("Zone"),
            "nb_trips": st.column_config.NumberColumn("Trajets", format="localized"),
            "share_of_trips": st.column_config.ProgressColumn(
                "Part du trafic", format="percent", min_value=0.0,
                max_value=float(tables["top_pickup_areas"]["share_of_trips"].max()),
            ),
            "total_revenue": st.column_config.NumberColumn("Revenu", format="dollar"),
            "avg_trip_total": st.column_config.NumberColumn("Ticket moyen", format="dollar"),
            "avg_trip_minutes": st.column_config.NumberColumn("Durée moy. (min)", format="%.1f"),
        },
    )
with t_pay:
    st.dataframe(
        pay.drop(columns="share"),
        hide_index=True,
        width="stretch",
        column_config={
            "payment_type": st.column_config.TextColumn("Moyen de paiement"),
            "nb_trips": st.column_config.NumberColumn("Trajets", format="localized"),
            "total_revenue": st.column_config.NumberColumn("Revenu", format="dollar"),
            "avg_tip": st.column_config.NumberColumn("Pourboire moyen", format="dollar"),
        },
    )
with t_daily:
    st.dataframe(
        daily.drop(columns="rolling").sort_values("trip_date", ascending=False),
        hide_index=True,
        width="stretch",
        column_config={
            "trip_date": st.column_config.DateColumn("Jour", format="ddd DD/MM/YYYY"),
            "nb_trips": st.column_config.NumberColumn("Trajets", format="localized"),
            "total_revenue": st.column_config.NumberColumn("Revenu", format="dollar"),
            "total_fare": st.column_config.NumberColumn("Tarifs", format="dollar"),
            "total_tips": st.column_config.NumberColumn("Pourboires", format="dollar"),
            "avg_trip_total": st.column_config.NumberColumn("Ticket moyen", format="dollar"),
            "avg_trip_minutes": st.column_config.NumberColumn("Durée moy. (min)", format="%.1f"),
            "avg_trip_miles": st.column_config.NumberColumn("Distance moy. (mi)", format="%.2f"),
            "tip_rate": st.column_config.NumberColumn("Taux de pourboire", format="percent"),
        },
    )

# --------------------------------------------------------------------------- SQL

st.subheader("Explorateur SQL")
st.caption("DuckDB, directement sur les tables Gold : " + " · ".join(f"`{name}`" for name in GOLD_TABLES))
con = duckdb.connect()
for name, df in tables.items():
    con.register(name, df)
query = st.text_area(
    "Requête SQL",
    "SELECT trip_date, nb_trips, total_revenue, tip_rate\nFROM daily_revenue\nORDER BY total_revenue DESC\nLIMIT 10",
    height=120,
    label_visibility="collapsed",
)
try:
    result = con.execute(query).df()
    st.dataframe(result, hide_index=True, width="stretch")
    st.caption(f"{fr_number(len(result))} ligne(s)")
except Exception as exc:
    st.error(str(exc), icon=":material/error:")

st.divider()
st.caption("Lecture des tables Delta via delta-rs (sans Spark) · requêtes DuckDB · données en cache 60 s")
