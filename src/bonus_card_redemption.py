"""Summarize local loyalty exports: python -m src.bonus_card_redemption."""

import argparse
from decimal import Decimal, InvalidOperation
from pathlib import Path

import pandas as pd


DEFAULT_INPUT = Path("downloads/bonus_cards")
DEFAULT_OUTPUT = Path("output/bonus_card_redemption.xlsx")
IDENTIFIERS = ["Store Number", "Store Name", "Date", "Card Number", "Transaction Type"]
METRICS = [
    "Accrued Units", "Accrued Value", "Redeemed Units", "Redeemed Value",
    "Units Redeemed %", "Value Redeemed %", "Expired Value", "Adjustment Value",
    "Unknown Accrual Date Units", "Unknown Accrual Date Value",
]


def cents(value):
    if not value:
        return 0
    try:
        amount = Decimal(value) * 100
        if not amount.is_finite() or amount != amount.to_integral_value():
            raise ValueError("Amount must have at most two decimal places")
        return int(amount)
    except InvalidOperation as exc:
        raise ValueError("Invalid monetary amount") from exc


def load_exports(directory, kind):
    """Keep the largest occurrence count of identical rows across exports."""
    suffix = "Accrued" if kind == "Accrual" else "Redeemed"
    paths = sorted(directory.rglob(f"LoyaltyReward{kind}DetailReport*.csv"))
    if not paths:
        raise ValueError(f"No {kind.lower()} reports found in {directory}")
    frames, audit = [], []
    expected = None
    for path in paths:
        frame = pd.read_csv(path, skiprows=1, dtype=str, keep_default_na=False)
        columns = list(frame.columns)
        if not set(IDENTIFIERS).issubset(columns):
            raise ValueError(f"{path}: missing required detail columns")
        amount_columns = [c for c in columns if c.endswith(f" {suffix}")]
        if not amount_columns:
            raise ValueError(f"{path}: no {suffix} columns")
        if expected is not None and set(columns) != set(expected):
            raise ValueError(f"{path}: columns differ from other {kind.lower()} exports")
        expected = columns
        # Occurrence preserves legitimate identical transactions within one file.
        frame["_occurrence"] = frame.groupby(columns, dropna=False).cumcount()
        frame["_source"] = str(path)
        frames.append(frame)
        audit.append({"File": str(path), "Type": kind, "Rows Read": len(frame)})
    combined = pd.concat(frames, ignore_index=True)
    combined = combined.drop_duplicates(subset=expected + ["_occurrence"])
    for entry in audit:
        entry["Rows Used"] = int((combined["_source"] == entry["File"]).sum())
        entry["Overlapping Rows Skipped"] = entry["Rows Read"] - entry["Rows Used"]

    combined["Year"] = pd.to_datetime(
        combined["Date"], format="%Y-%m-%d %H:%M", errors="raise"
    ).dt.year
    records = []
    for column in amount_columns:
        try:
            amounts = combined[column].map(cents)
        except ValueError as exc:
            raise ValueError(f"Invalid amount in {kind.lower()} column {column}") from exc
        active = combined.loc[amounts != 0, IDENTIFIERS + ["Year"]].copy()
        active["Cents"] = amounts.loc[active.index]
        active["Campaign"] = column.removesuffix(f" {suffix}")
        records.append(active)
    data = pd.concat(records, ignore_index=True)
    for column in ["Store Number", "Store Name", "Card Number"]:
        if data[column].str.strip().eq("").any():
            raise ValueError(f"Nonzero {kind.lower()} row has a blank {column}")
    data["Kind"] = kind
    if kind == "Accrual":
        data["Category"] = "Accrued"
    else:
        categories = {
            "Accrual / Redemption": "Redeemed", "Reverse": "Redeemed",
            "Campaign Expiration": "Expired", "Rule Adjustment": "Adjustment",
            "Admin Adjustment": "Adjustment",
        }
        data["Category"] = data["Transaction Type"].map(categories)
        if data["Category"].isna().any():
            raise ValueError("Unknown nonzero redemption transaction type; review export")
        data["Year"] -= 1
    return data, audit


def match_redemptions(accrual, redemption):
    """Match by card AND campaign; require a prior-year accrual before use."""
    history = {}
    for (card, campaign, year), group in accrual.groupby(
        ["Card Number", "Campaign", "Year"]
    ):
        if group["Cents"].sum() <= 0:
            continue
        positive = group.loc[group["Cents"] > 0]
        history.setdefault((card, campaign), []).append({
            "year": year, "date": positive["Date"].min(),
            "online": positive["Store Number"].str.casefold().eq("egift").any(),
        })
    result = redemption.copy()
    matches = []
    for _, row in result.iterrows():
        known = history.get((row["Card Number"], row["Campaign"]), [])
        prior = [item for item in known if item["date"] <= row["Date"]]
        eligible = [item for item in prior if item["year"] == row["Year"]]
        matched = eligible[0] if eligible else prior[0] if len(prior) == 1 else None
        if eligible:
            status = "Eligible"
        elif not known:
            status = "No accrual history"
        elif not prior:
            status = "Accrual after redemption"
        elif matched:
            status = "Outside allowed year"
        else:
            status = "Ambiguous accrual history"
        matches.append({
            "Accrual Status": status,
            "Known Accrual Year": str(matched["year"]) if matched else "Unknown",
            "Online Purchase": bool(matched and matched["online"]),
            "Redemption Year": row["Year"] + 1,
        })
    match_data = pd.DataFrame(matches, index=result.index, columns=[
        "Accrual Status", "Known Accrual Year", "Online Purchase", "Redemption Year",
    ])
    result = pd.concat([result, match_data], axis=1)
    unknown = result["Category"].eq("Redeemed") & result["Accrual Status"].ne("Eligible")
    result.loc[unknown, "Category"] = "Unknown Accrual Date"
    # eGift is an online sales channel, not a redemption location.
    return result.loc[~result["Store Number"].str.casefold().eq("egift")].copy()


def metrics(data):
    result = {}
    for category in ["Accrued", "Redeemed", "Expired", "Adjustment", "Unknown Accrual Date"]:
        selected = data.loc[data["Category"] == category]
        result[f"{category} Value"] = int(selected["Cents"].sum()) / 100
        if category in {"Accrued", "Redeemed", "Unknown Accrual Date"}:
            balances = selected.groupby("Card Number")["Cents"].sum()
            result[f"{category} Units"] = int((balances > 0).sum())
    for label in ["Units", "Value"]:
        accrued = result[f"Accrued {label}"]
        result[f"{label} Redeemed %"] = (
            result[f"Redeemed {label}"] / accrued if accrued else None
        )
    return result


def summarize(data, groups):
    rows = []
    periods = data.groupby(groups, sort=True) if groups else [((), data)]
    for key, period in periods:
        if not isinstance(key, tuple):
            key = (key,)
        labels = dict(zip(groups, key))
        for store, detail in period.groupby("Store Number", sort=True):
            rows.append({
                **labels, "Store Number": store,
                "Store Name": detail["Store Name"].iloc[-1], **metrics(detail),
            })
        rows.append({
            **labels, "Store Number": "", "Store Name": "Total", **metrics(period),
        })
    return pd.DataFrame(rows, columns=groups + ["Store Number", "Store Name"] + METRICS)


def redemption_summary(data, groups):
    """Summarize actual redemption events, including those outside the allowed year."""
    rows = []
    periods = data.groupby(groups, sort=True) if groups else [((), data)]
    for key, period in periods:
        if not isinstance(key, tuple):
            key = (key,)
        labels = dict(zip(groups, key))
        stores = list(period.groupby("Store Number", sort=True))
        if not period.empty:
            stores.append(("", period))
        for store, detail in stores:
            balances = detail.groupby("Card Number")["Cents"].sum()
            rows.append({
                **labels, "Store Number": store,
                "Store Name": detail["Store Name"].iloc[-1] if store else "Total",
                "Redeemed Units": int((balances > 0).sum()),
                "Redeemed Value": int(detail["Cents"].sum()) / 100,
            })
    return pd.DataFrame(rows, columns=groups + [
        "Store Number", "Store Name", "Redeemed Units", "Redeemed Value",
    ])


def write_report(directory, output):
    accrual, accrual_audit = load_exports(directory, "Accrual")
    redemption, redemption_audit = load_exports(directory, "Redemption")
    coverage_data = pd.concat([accrual, redemption], ignore_index=True)
    redemption = match_redemptions(accrual, redemption)
    data = pd.concat([accrual, redemption], ignore_index=True)
    if data.empty:
        raise ValueError("Exports contain no nonzero reward amounts")
    yearly = summarize(data, ["Year"]).rename(columns={"Year": "Accrual Year"})
    yearly.insert(1, "Redemption Year", yearly["Accrual Year"] + 1)
    campaigns = summarize(data, ["Year", "Campaign"]).rename(
        columns={"Year": "Accrual Year"}
    )
    audit = pd.DataFrame(accrual_audit + redemption_audit)
    notes = pd.DataFrame({"Report Notes": [
        "Units = unique cards with a positive net amount in the selected period/store/campaign.",
        "Total units count distinct cards across stores; store unit counts may not add to Total.",
        "Accrued value includes signed accrual amounts, including administrative adjustments.",
        "Redeemed value includes Accrual / Redemption and signed Reverse entries matched to prior-year accruals.",
        "Expirations and redemption adjustments are shown separately, excluded from redeemed value.",
        "Yearly comparisons pair calendar-year accruals with following-calendar-year redemptions.",
        "Cards match by card number and reward campaign using positive net accrual history before redemption.",
        "Unknown Accrual Date units/value include missing, ambiguous, and outside-allowed-year accruals.",
        "Unknown amounts are excluded from Redeemed units/value and redemption percentages.",
        "Accrual Exceptions shows known accrual years and reasons for unknown classification.",
        "eGift is an online purchase channel; all eGift-location redemption-source rows, including expirations, are excluded.",
        "eGift Redemptions shows physical redemption stores for cards matched to eGift accruals, including outside-year use.",
        "Online origin cannot be established for cards without matching supplied accrual history.",
        "Stores reflect the location of each event; cards may be redeemed at a different store.",
        "All campaigns in the exports are included; Campaign Detail separates reward programs.",
        "Percentages are blank when accrued is zero; Total percentages use total amounts/counts.",
        "Repeated rows across files are counted up to their largest count in any single file.",
        "Exports have no transaction ID; overlapping exports with changed rows require manual review.",
        "Coverage shows event dates; partial periods and missing downloads affect comparisons.",
    ]})
    coverage = coverage_data.groupby(["Kind", "Year"], as_index=False).agg(
        **{"First Event": ("Date", "min"), "Last Event": ("Date", "max")}
    ).rename(columns={"Year": "Accrual Comparison Year"})
    output.parent.mkdir(parents=True, exist_ok=True)
    events = redemption.loc[redemption["Category"].isin(["Redeemed", "Unknown Accrual Date"])]
    online = events.loc[events["Online Purchase"].eq(True)]
    exceptions = events.loc[events["Category"].eq("Unknown Accrual Date")]
    sheets = {
        "By Year": yearly, "All Years": summarize(data, []),
        "Campaign Detail": campaigns, "Coverage": coverage,
        "Accrual Exceptions": redemption_summary(
            exceptions, ["Redemption Year", "Known Accrual Year", "Accrual Status"]
        ),
        "eGift Redemptions": redemption_summary(online, ["Redemption Year"]),
        "eGift All Years": redemption_summary(online, []),
        "Source Files": audit, "Notes": notes,
    }
    with pd.ExcelWriter(output, engine="xlsxwriter") as writer:
        money = writer.book.add_format({"num_format": "$#,##0.00;($#,##0.00)"})
        percent = writer.book.add_format({"num_format": "0.00%"})
        for name, frame in sheets.items():
            frame.to_excel(writer, sheet_name=name, index=False)
            sheet = writer.sheets[name]
            sheet.freeze_panes(1, 0)
            sheet.autofilter(0, 0, len(frame), len(frame.columns) - 1)
            for index, column in enumerate(frame.columns):
                content_width = frame[column].astype(str).str.len().max() if len(frame) else 0
                width = min(65, max(len(column), content_width) + 2)
                formatting = money if column.endswith(" Value") else None
                if column.endswith(" %"):
                    formatting = percent
                sheet.set_column(index, index, width, formatting)
    print(f"Read {audit['Rows Read'].sum():,} rows from {len(audit)} exports; "
          f"skipped {audit['Overlapping Rows Skipped'].sum():,} overlapping rows.")
    print(f"Report written to {output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    try:
        write_report(args.input_dir, args.output)
    except (ValueError, OSError) as exc:
        parser.exit(1, f"Error: {exc}\n")


if __name__ == "__main__":
    main()
