"""Deterministic synthetic B2C subscription & telemetry generator with realistic failure modes.

Intentionally injects six real-world data engineering edge cases:
1. Duplicate billing/subscription webhooks (~4%) with distinct ingestion timestamps.
2. Pre-authentication anonymous telemetry events (`user_id IS NULL`, keyed by `device_id`).
3. Subscription lifecycle transitions (trial -> Basic/Pro/Annual -> upgrade/downgrade/cancel).
4. Late-arriving mobile telemetry events delayed 1-72 hours past `event_timestamp`.
5. Partial refunds and chargebacks linked to prior paid invoices.
6. Dirty/null tracking fields (~2% null/malformed platform and country strings).
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

import numpy as np
import pandas as pd

from ingestion.config import IngestionConfig

logger = logging.getLogger(__name__)

PLANS = [
    {
        "plan_id": "plan_basic_mo",
        "plan_name": "Basic Monthly",
        "billing_interval": "monthly",
        "price_cents": 999,
        "is_active": True,
    },
    {
        "plan_id": "plan_pro_mo",
        "plan_name": "Pro Monthly",
        "billing_interval": "monthly",
        "price_cents": 1999,
        "is_active": True,
    },
    {
        "plan_id": "plan_pro_yr",
        "plan_name": "Pro Annual",
        "billing_interval": "annual",
        "price_cents": 17988,
        "is_active": True,
    },
    {
        "plan_id": "plan_addon_pack",
        "plan_name": "Content Add-On Pack",
        "billing_interval": "one_time",
        "price_cents": 499,
        "is_active": True,
    },
]

CHANNELS = ["organic", "paid_search", "paid_social", "referral", "partner"]
CHANNEL_WEIGHTS = [0.30, 0.25, 0.25, 0.12, 0.08]
CHANNEL_TRIAL_CONVERSION = {
    "organic": 0.56,
    "paid_search": 0.48,
    "paid_social": 0.36,
    "referral": 0.64,
    "partner": 0.50,
}
CHANNEL_MONTHLY_CHURN = {
    "organic": 0.075,
    "paid_search": 0.095,
    "paid_social": 0.135,
    "referral": 0.055,
    "partner": 0.085,
}

CLEAN_COUNTRIES = ["US", "CA", "GB", "DE", "AU", "FR"]
COUNTRY_WEIGHTS = [0.54, 0.12, 0.12, 0.09, 0.07, 0.06]
DIRTY_COUNTRIES = ["usa ", "U.K.", "", None, "uk"]

CLEAN_PLATFORMS = ["ios", "android", "web"]
PLATFORM_WEIGHTS = [0.46, 0.34, 0.20]
DIRTY_PLATFORMS = ["iOS ", "ANDROID", "", None]


def _plan_price_map() -> dict[str, int]:
    return {p["plan_id"]: int(p["price_cents"]) for p in PLANS}


def _inject_duplicate_webhooks(
    df: pd.DataFrame,
    rate: float,
    rng: np.random.Generator,
) -> pd.DataFrame:
    """Duplicate a deterministic fraction of webhook rows with later `ingested_at` timestamps."""
    if df.empty or rate <= 0:
        return df
    n_dupes = max(1, int(len(df) * rate))
    dupe_idx = rng.choice(df.index.to_numpy(), size=min(n_dupes, len(df)), replace=False)
    dupes = df.loc[dupe_idx].copy()
    delay_mins = rng.integers(5, 46, size=len(dupes))
    dupes["ingested_at"] = [
        ts + timedelta(minutes=int(m))
        for ts, m in zip(dupes["ingested_at"], delay_mins, strict=True)
    ]
    return pd.concat([df, dupes], ignore_index=True)


def generate_raw_tables(config: IngestionConfig) -> dict[str, pd.DataFrame]:
    """Generate all five raw warehouse tables deterministically."""
    rng = np.random.default_rng(config.seed)
    start_dt = datetime(
        config.start_date.year, config.start_date.month, config.start_date.day, tzinfo=UTC
    )
    end_dt = datetime(
        config.end_date.year, config.end_date.month, config.end_date.day, 23, 59, 59, tzinfo=UTC
    )
    total_days = max(1, (config.end_date - config.start_date).days - 14)

    plan_catalog_df = pd.DataFrame(PLANS)
    price_map = _plan_price_map()

    # 1. Users (slightly back-loaded signup growth across the year)
    user_ids = [f"usr_{i:06d}" for i in range(1, config.num_users + 1)]
    device_ids = [f"dev_{i:06d}" for i in range(1, config.num_users + 1)]

    day_offsets = (rng.beta(1.25, 1.0, size=config.num_users) * total_days).astype(int)
    sec_offsets = rng.integers(0, 86400, size=config.num_users)
    created_ats = [
        start_dt + timedelta(days=int(d), seconds=int(s))
        for d, s in zip(day_offsets, sec_offsets, strict=True)
    ]
    channels = rng.choice(CHANNELS, size=config.num_users, p=CHANNEL_WEIGHTS)
    countries = rng.choice(CLEAN_COUNTRIES, size=config.num_users, p=COUNTRY_WEIGHTS).astype(object)
    primary_platforms = rng.choice(CLEAN_PLATFORMS, size=config.num_users, p=PLATFORM_WEIGHTS)

    # Inject ~2% dirty country values
    dirty_country_mask = rng.random(config.num_users) < config.dirty_field_rate
    if not dirty_country_mask.any() and config.num_users > 0:
        dirty_country_mask[0] = True
    n_dirty_c = int(dirty_country_mask.sum())
    dirty_indices = rng.integers(0, len(DIRTY_COUNTRIES), size=n_dirty_c)
    countries[dirty_country_mask] = [DIRTY_COUNTRIES[int(i)] for i in dirty_indices]

    user_ingested_ats = [
        ts + timedelta(seconds=int(s))
        for ts, s in zip(created_ats, rng.integers(2, 180, size=config.num_users), strict=True)
    ]

    users_df = pd.DataFrame(
        {
            "user_id": user_ids,
            "device_id": device_ids,
            "created_at": pd.to_datetime(created_ats, utc=True),
            "acquisition_channel": channels,
            "country": countries,
            "ingested_at": pd.to_datetime(user_ingested_ats, utc=True),
        }
    )

    # 2. Subscriptions, Invoices & Telemetry Events
    sub_rows: list[dict[str, object]] = []
    inv_rows: list[dict[str, object]] = []
    evt_rows: list[dict[str, object]] = []

    sub_counter = 1
    inv_counter = 1
    evt_counter = 1

    def _add_event(
        device_id: str,
        user_id: str | None,
        event_name: str,
        platform: str | None,
        event_ts: datetime,
    ) -> None:
        nonlocal evt_counter
        if event_ts > end_dt:
            return
        out_platform: str | None = platform
        if rng.random() < config.dirty_field_rate:
            out_platform = DIRTY_PLATFORMS[int(rng.integers(0, len(DIRTY_PLATFORMS)))]

        is_mobile = platform in ("ios", "android")
        if is_mobile and rng.random() < config.late_event_rate:
            lag_minutes = int(rng.integers(60, 72 * 60))
        else:
            lag_minutes = int(rng.integers(0, 5))

        evt_rows.append(
            {
                "event_id": f"evt_{evt_counter:08d}",
                "device_id": device_id,
                "user_id": user_id,
                "event_name": event_name,
                "platform": out_platform,
                "event_timestamp": event_ts,
                "ingested_at": event_ts + timedelta(minutes=lag_minutes),
            }
        )
        evt_counter += 1

    for idx in range(config.num_users):
        uid = user_ids[idx]
        did = device_ids[idx]
        created_ts = created_ats[idx]
        channel = str(channels[idx])
        platform = str(primary_platforms[idx])

        # Pre-authentication anonymous telemetry events (user_id=None)
        n_pre_auth = int(rng.integers(1, 4))
        pre_event_names = ["app_open", "browse_catalog", "view_pricing"]
        for k in range(n_pre_auth):
            offset_mins = int(rng.integers(5, 180)) + (n_pre_auth - k) * 10
            pre_ts = created_ts - timedelta(minutes=offset_mins)
            if pre_ts >= start_dt:
                ev_name = pre_event_names[min(k, len(pre_event_names) - 1)]
                _add_event(did, None, ev_name, platform, pre_ts)

        # Post-authentication signup event
        _add_event(did, uid, "signup_completed", platform, created_ts)

        # Free trial start (~68% of registered users)
        if rng.random() >= 0.68:
            for _ in range(int(rng.integers(1, 4))):
                ev_ts = created_ts + timedelta(hours=int(rng.integers(1, 24 * 14)))
                _add_event(did, uid, "browse_catalog", platform, ev_ts)
            continue

        trial_start = created_ts + timedelta(minutes=int(rng.integers(10, 720)))
        if trial_start > end_dt:
            continue
        _add_event(did, uid, "trial_started", platform, trial_start)

        for _ in range(int(rng.integers(2, 7))):
            ev_ts = trial_start + timedelta(hours=int(rng.integers(1, 14 * 24)))
            _add_event(did, uid, str(rng.choice(["content_play", "feature_used"])), platform, ev_ts)

        converts = rng.random() < CHANNEL_TRIAL_CONVERSION[channel]
        trial_end = trial_start + timedelta(days=14)
        sub_id = f"sub_{sub_counter:06d}"
        sub_counter += 1

        if not converts or trial_end > end_dt:
            status = "trialing" if trial_end > end_dt else "canceled"
            ended: datetime | None = None if status == "trialing" else trial_end
            updated = trial_start if status == "trialing" else trial_end
            sub_rows.append(
                {
                    "subscription_id": sub_id,
                    "user_id": uid,
                    "plan_id": "plan_basic_mo",
                    "status": status,
                    "started_at": trial_start,
                    "ended_at": ended,
                    "updated_at": updated,
                    "ingested_at": updated + timedelta(minutes=2),
                }
            )
            continue

        # Converted to paid subscription
        paid_plans = ["plan_basic_mo", "plan_pro_mo", "plan_pro_yr"]
        current_plan = str(rng.choice(paid_plans, p=[0.52, 0.33, 0.15]))
        current_status = "active"
        sub_start = trial_end
        cur_billing_ts = sub_start
        last_updated = sub_start
        churn_prob = CHANNEL_MONTHLY_CHURN[channel]
        if current_plan == "plan_pro_yr":
            churn_prob *= 0.35

        _add_event(did, uid, "subscription_converted", platform, sub_start)

        cycle = 0
        paid_invoice_records: list[tuple[str, int, datetime]] = []
        while cur_billing_ts <= end_dt and current_status == "active":
            should_bill = (current_plan != "plan_pro_yr") or (cycle % 12 == 0)
            if should_bill:
                inv_id = f"inv_{inv_counter:07d}"
                inv_counter += 1
                amt = price_map[current_plan]
                ingest_delay = timedelta(minutes=int(rng.integers(1, 15)))
                inv_rows.append(
                    {
                        "invoice_id": inv_id,
                        "subscription_id": sub_id,
                        "user_id": uid,
                        "invoice_type": "subscription",
                        "amount_cents": amt,
                        "currency": "USD",
                        "invoice_date": cur_billing_ts,
                        "ingested_at": cur_billing_ts + ingest_delay,
                    }
                )
                paid_invoice_records.append((inv_id, amt, cur_billing_ts))

            if rng.random() < 0.07:
                addon_ts = cur_billing_ts + timedelta(days=int(rng.integers(1, 25)))
                if addon_ts <= end_dt:
                    addon_id = f"inv_{inv_counter:07d}"
                    inv_counter += 1
                    inv_rows.append(
                        {
                            "invoice_id": addon_id,
                            "subscription_id": sub_id,
                            "user_id": uid,
                            "invoice_type": "addon",
                            "amount_cents": price_map["plan_addon_pack"],
                            "currency": "USD",
                            "invoice_date": addon_ts,
                            "ingested_at": addon_ts + timedelta(minutes=3),
                        }
                    )

            for _ in range(int(rng.integers(3, 10))):
                ev_ts = cur_billing_ts + timedelta(hours=int(rng.integers(1, 29 * 24)))
                ev_name = str(
                    rng.choice(["app_open", "content_play", "feature_used", "session_end"])
                )
                _add_event(did, uid, ev_name, platform, ev_ts)

            next_billing_ts = cur_billing_ts + timedelta(days=30)
            cycle += 1
            if next_billing_ts > end_dt:
                break

            roll = rng.random()
            if roll < churn_prob:
                current_status = "canceled"
                cancel_ts = cur_billing_ts + timedelta(days=int(rng.integers(15, 30)))
                last_updated = min(cancel_ts, end_dt)
                sub_rows.append(
                    {
                        "subscription_id": sub_id,
                        "user_id": uid,
                        "plan_id": current_plan,
                        "status": "canceled",
                        "started_at": sub_start,
                        "ended_at": last_updated,
                        "updated_at": last_updated,
                        "ingested_at": last_updated + timedelta(minutes=2),
                    }
                )
                if rng.random() < 0.09:
                    react_ts = last_updated + timedelta(days=int(rng.integers(30, 90)))
                    if react_ts + timedelta(days=10) <= end_dt:
                        react_sub_id = f"sub_{sub_counter:06d}"
                        sub_counter += 1
                        react_plans = ["plan_basic_mo", "plan_pro_mo"]
                        react_plan = str(rng.choice(react_plans, p=[0.45, 0.55]))
                        sub_rows.append(
                            {
                                "subscription_id": react_sub_id,
                                "user_id": uid,
                                "plan_id": react_plan,
                                "status": "active",
                                "started_at": react_ts,
                                "ended_at": None,
                                "updated_at": react_ts,
                                "ingested_at": react_ts + timedelta(minutes=3),
                            }
                        )
                        _add_event(did, uid, "subscription_reactivated", platform, react_ts)
                        r_ts = react_ts
                        while r_ts <= end_dt:
                            r_inv_id = f"inv_{inv_counter:07d}"
                            inv_counter += 1
                            inv_rows.append(
                                {
                                    "invoice_id": r_inv_id,
                                    "subscription_id": react_sub_id,
                                    "user_id": uid,
                                    "invoice_type": "subscription",
                                    "amount_cents": price_map[react_plan],
                                    "currency": "USD",
                                    "invoice_date": r_ts,
                                    "ingested_at": r_ts + timedelta(minutes=2),
                                }
                            )
                            r_ts = r_ts + timedelta(days=30)
                break
            elif current_plan == "plan_basic_mo" and roll < churn_prob + 0.055:
                sub_rows.append(
                    {
                        "subscription_id": sub_id,
                        "user_id": uid,
                        "plan_id": current_plan,
                        "status": "active",
                        "started_at": sub_start,
                        "ended_at": next_billing_ts,
                        "updated_at": sub_start,
                        "ingested_at": sub_start + timedelta(minutes=2),
                    }
                )
                current_plan = "plan_pro_mo"
                last_updated = next_billing_ts
                _add_event(did, uid, "plan_upgraded", platform, next_billing_ts)
            elif current_plan == "plan_pro_mo" and roll < churn_prob + 0.03:
                sub_rows.append(
                    {
                        "subscription_id": sub_id,
                        "user_id": uid,
                        "plan_id": current_plan,
                        "status": "active",
                        "started_at": sub_start,
                        "ended_at": next_billing_ts,
                        "updated_at": sub_start,
                        "ingested_at": sub_start + timedelta(minutes=2),
                    }
                )
                current_plan = "plan_basic_mo"
                last_updated = next_billing_ts
                _add_event(did, uid, "plan_downgraded", platform, next_billing_ts)

            cur_billing_ts = next_billing_ts

        if current_status == "active":
            sub_rows.append(
                {
                    "subscription_id": sub_id,
                    "user_id": uid,
                    "plan_id": current_plan,
                    "status": "active",
                    "started_at": sub_start,
                    "ended_at": None,
                    "updated_at": last_updated,
                    "ingested_at": last_updated + timedelta(minutes=2),
                }
            )

        # Inject partial refunds (~3%) & chargebacks (~1%) on paid invoices
        for _orig_inv_id, orig_amt, orig_ts in paid_invoice_records:
            r_roll = rng.random()
            if r_roll < 0.04:
                ref_ts = orig_ts + timedelta(days=int(rng.integers(2, 18)))
                if ref_ts <= end_dt:
                    is_chargeback = r_roll < 0.01
                    ref_type = "chargeback" if is_chargeback else "refund"
                    ref_amt = -orig_amt if is_chargeback else -int(round(orig_amt * 0.5))
                    ref_id = f"inv_{inv_counter:07d}"
                    inv_counter += 1
                    inv_rows.append(
                        {
                            "invoice_id": ref_id,
                            "subscription_id": sub_id,
                            "user_id": uid,
                            "invoice_type": ref_type,
                            "amount_cents": ref_amt,
                            "currency": "USD",
                            "invoice_date": ref_ts,
                            "ingested_at": ref_ts + timedelta(minutes=5),
                        }
                    )

    subscriptions_df = pd.DataFrame(sub_rows)
    invoices_df = pd.DataFrame(inv_rows)
    events_df = pd.DataFrame(evt_rows)

    for col in ("started_at", "ended_at", "updated_at", "ingested_at"):
        if col in subscriptions_df.columns:
            subscriptions_df[col] = pd.to_datetime(subscriptions_df[col], utc=True)
    for col in ("invoice_date", "ingested_at"):
        if col in invoices_df.columns:
            invoices_df[col] = pd.to_datetime(invoices_df[col], utc=True)
    for col in ("event_timestamp", "ingested_at"):
        if col in events_df.columns:
            events_df[col] = pd.to_datetime(events_df[col], utc=True)

    subscriptions_df = _inject_duplicate_webhooks(
        subscriptions_df, config.duplicate_webhook_rate, rng
    )
    invoices_df = _inject_duplicate_webhooks(invoices_df, config.duplicate_webhook_rate, rng)

    tables = {
        "plan_catalog": plan_catalog_df,
        "users": users_df,
        "subscriptions": subscriptions_df,
        "invoices": invoices_df,
        "events": events_df,
    }
    logger.info(
        "Generated raw tables: %s",
        {name: len(df) for name, df in tables.items()},
    )
    return tables
