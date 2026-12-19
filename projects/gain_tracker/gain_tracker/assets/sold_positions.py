"""
replace open_positions_window to something with a weekly partition
diff one pertition with the prev partition
"""

import logging
from typing import Optional
from datetime import date, datetime, timezone, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow as pa

from google.api_core.exceptions import NotFound
from dagster import (
    asset, AssetExecutionContext, AssetIn, TimeWindowPartitionMapping,
    # multi_asset, AssetOut, AssetKey,
    Output, Config, AssetMaterialization
    )

logger = logging.getLogger(__name__)

from ..partitions import daily_partdef, weekly_partdef

from .. import position_gain as pg
from ..position import ClosedPosition, OpenPosition

PT_INFO = ZoneInfo("America/Los_Angeles")

@asset
def transactions_to_patch():
    """Load from google sheet
    """
    pass

last_7days_partition = TimeWindowPartitionMapping(
    start_offset=-7, end_offset=0, 
    allow_nonexistent_upstream_partitions=True
)

# Hardcoded patches keyed by partition date (YYYY-MM-DD).
# Each entry is a list of {transaction_id, position_lot_ids} dicts that bypass
# all automated case matching and are applied directly.
HARDCODED_PATCHES: dict[str, list[dict]] = {
    "2026-03-12": [
        {"transaction_id": 26071500649922, "position_lot_ids": [2666915164103, 105571762363]},
        {"transaction_id": 26071500649924, "position_lot_ids": [557766121363]},
    ],
}

@asset(
        partitions_def=daily_partdef,
        metadata={"partition_expr": "DATETIME(date)"},
        ins={
            "etrade_positions": AssetIn(
                partition_mapping=last_7days_partition
            )
        },
        output_required=False
)
def missing_positions(
    context: AssetExecutionContext, etrade_positions: pd.DataFrame):
    """
    What's missing from today's open positions compared to
    the last day of the previous week

    Compute with daily position diffs
    - for each position_lot_id, new quantity - old quantity
    """
    partition_date_str = context.partition_key
    today_loc = date.fromisoformat(partition_date_str)

    positions = etrade_positions.copy()
    positions["date"] = pd.to_datetime(positions["date"]).dt.date
    existing_parts = sorted(positions["date"].unique(), reverse=True)

    if today_loc not in existing_parts:
        context.log.warning(
            f"No {partition_date_str} position snapshot was loaded; "
            "cannot calculate missing positions."
        )
        return

    previous_parts = [
        position_date
        for position_date in existing_parts
        if position_date < today_loc
    ]
    if not previous_parts:
        context.log.warning(
            f"No position snapshot before {partition_date_str} was loaded; "
            "cannot calculate missing positions."
        )
        return

    previous_date = previous_parts[0]
    positions_datei = positions.set_index(["date", "position_lot_id"])

    cols = ["quantity"]
    current_positions = positions_datei.loc[today_loc][cols]
    prev_positions = positions_datei.loc[previous_date][cols]
    
    changes = pd.merge(
        prev_positions, current_positions, 
        left_index=True, right_index=True,
        how="outer", suffixes=("_prev", None)).fillna(0)
    changes.loc[:, "quantity_sold"] = changes['quantity_prev'] - changes['quantity']
    
    missing_lot_ids = changes.loc[changes['quantity_sold'] > 0]
    
    if len(missing_lot_ids) > 0:
        missing_prev_pos = positions_datei.loc[previous_date].loc[
            missing_lot_ids.index]
    
        # replace prev amount with the quantity changed
        missing_prev_pos.loc[:, "quantity"] = missing_lot_ids["quantity_sold"]
        missing_prev_pos.loc[:, "date"] = today_loc

        yield Output(
            missing_prev_pos, 
            metadata={"prev_date": previous_date.isoformat()})

class ClosedPositionConfig(Config):
    sold_days_ago: int = 1


@asset(
        partitions_def=daily_partdef,
        metadata={
            "partition_expr": "DATETIME(date_closed)",
            "job_config": {
                "schema": [
                    {"name": "gain", "type": "BIGNUMERIC", "mode": "NULLABLE"},
                # Add other columns as needed
            ]}
        },
        ins={
                "sold_transactions": AssetIn(
                    partition_mapping=last_7days_partition
                )
            },
        output_required=False
)
def closed_positions(
    context: AssetExecutionContext,
    config: ClosedPositionConfig,
    sold_transactions: pd.DataFrame, missing_positions: pd.DataFrame
):
    """
    replaces the old closed_positions

    missing_positions is a dataframe where the quantity is positive
    for much is missing (sold) from the current positions

    sold_transactions is a dataframe where quantity is also positive

    edge cases handled:
    1. position_lot_id sold completely
    2. position_lot_id sold partially (indistinguishable from above)
    3. more than 1 position_lot_id sold for the same symbol
      handle by seeing if there's a match after summing the quantities
      by symbol.
    4. 2 or more sale transactions cover the total quantity of positions sold
      per symbol but they both sold some of the same position_lot_id.
      Splits positions to match each transaction using FIFO allocation.
    5. (case flag M) multiple sale transactions where each transaction has the same quantity.
      The merge results in duplicates, which are removed and then handled by case 4.

    edge case not handled but will be flagged:
    We need to flag these situations and handle them with transactions_to_patch
    - Unmatched transactions where total quantities don't match (case flag U)
    """
    dates_sold = sorted(
        sold_transactions["transaction_date"].unique(),
        reverse=True)[0:config.sold_days_ago]
    print(f"dates sold: {dates_sold}")
    if config.sold_days_ago > 1:
        sold_transactions = sold_transactions.loc[
            sold_transactions["transaction_date"].isin(dates_sold)]
    else:
        sold_transactions = sold_transactions.loc[
            sold_transactions["transaction_date"] == dates_sold[0]]

    case_flag = ""
    case_message = ""
    unmatched_count = 0

    closing_cols = [
        "timestamp", "date_closed", "transaction_fee", "transaction_id"]
    positions_cols = [
        "account_id_key", "position_id", "price_paid",
        "date_acquired", "original_qty", "position_lot_id"]
    
    missing1 = missing_positions.set_index(["symbol_description", "quantity"])
    closed_transactions = (
        sold_transactions
        .rename(columns={
            "symbol": "symbol_description",
            "fee": "transaction_fee", "amount": "market_value",
            "transaction_date": "date_closed"})
        .set_index([
            "symbol_description", "quantity"])
    )
    closed_transactions.loc[:, "timestamp"] = closed_transactions[
        "date_closed"].apply(
            lambda d: datetime.combine(d, datetime.min.timetz(), tzinfo=timezone.utc))

    # Stash originals before filtering so the hardcoded patch can reference them.
    missing1_original = missing1
    closed_transactions_original = closed_transactions

    # Exclude hardcoded-patch items from all automated case matching.
    patch_key = context.partition_key
    patched_lot_ids: set = set()
    patched_txn_ids: set = set()
    if patch_key in HARDCODED_PATCHES:
        for _p in HARDCODED_PATCHES[patch_key]:
            patched_txn_ids.add(_p["transaction_id"])
            patched_lot_ids.update(_p["position_lot_ids"])
        missing1 = missing1.loc[~missing1["position_lot_id"].isin(patched_lot_ids)]
        closed_transactions = closed_transactions.loc[
            ~closed_transactions["transaction_id"].isin(patched_txn_ids)]
        print(f"patch: excluding {len(patched_lot_ids)} position_lot_ids and "
              f"{len(patched_txn_ids)} transaction_ids from case matching")

    # inner join, deal with edge cases later
    new_closed_positions = (
        pd.merge(
            missing1[positions_cols],
            closed_transactions[closing_cols+["market_value"]],
            left_index=True, right_index=True, how="inner",
            suffixes=("_pos", None)) # add suffix to missing_positions cols
        .reset_index()
    )
    # get duplicates to detect case 5
    dup_matches = new_closed_positions.loc[
        new_closed_positions.duplicated(subset=["position_lot_id"], keep="first")]
    
    # print(f"dup matches:\n{dup_matches}")
    if len(dup_matches) > 0:
        # remove from new_closed_positions for manual matching
        case_flag = 'M'
        unmatched_count = len(dup_matches)
        case_message = "multiple sales and positions with the same quantity"
        new_closed_positions = new_closed_positions.loc[
            ~new_closed_positions['position_lot_id'].isin(dup_matches['position_lot_id'])]

    # case 3: multiple position_lot_ids sold for the same symbol
    # and for 1 transaction
    # Is it possible for the sum of quantities to match 2 transactions?
    # 4 positions get sold over 2 transactions, no it won't match either transaction
    # bc the sum of positions will be greater than either transaction
    missing2 = missing1.loc[
        ~missing1["position_lot_id"].isin(
            new_closed_positions["position_lot_id"])]
    if len(missing2) > 0:
        missing2_g = missing2.reset_index().groupby("symbol_description")
        missing2_agg = missing2_g.apply(
            lambda g: pd.Series(
                {"quantity": g["quantity"].sum(), 
                 "position_lot_ids": g["position_lot_id"].tolist()}))
        missing2_agg = missing2_agg.reset_index().set_index(
            ["symbol_description", "quantity"])
        # print(f"missing2:\n{missing2_agg}")

        closed2 = closed_transactions.loc[
            ~closed_transactions["transaction_id"].isin(
                new_closed_positions["transaction_id"])]
        new_closed2 = (
            pd.merge(
                missing2_agg,
                closed2[closing_cols+["market_value"]],
                left_index=True, right_index=True, how="inner",
                suffixes=("_pos", None)) # add suffix to missing_positions cols
            .reset_index()  
        )
        if len(new_closed2) > 0:
            # need to expand out the position_lot_ids in missing2_agg["position_lot_ids"]
            new_closed2_expanded = (
                new_closed2.explode("position_lot_ids")
                .rename(columns={"position_lot_ids": "position_lot_id"})
            )
            expanded_rows = missing1.loc[missing1["position_lot_id"].isin(
                new_closed2_expanded["position_lot_id"])]
            new_closed2_final = pd.merge(
                new_closed2_expanded,
                expanded_rows[positions_cols].reset_index(),
                on="position_lot_id", suffixes=("", "_pos"))
            # need to adjust transaction_fee and market_value by quantity_pos/quantity
            new_closed2_final.loc[:, "transaction_fee"] = new_closed2_final.apply(
                lambda r: r["transaction_fee"] * r["quantity_pos"]/r["quantity"], axis=1)
            new_closed2_final.loc[:, "market_value"] = new_closed2_final.apply(
                lambda r: r["market_value"] * r["quantity_pos"]/r["quantity"], axis=1)
            new_closed2_final = (
                new_closed2_final.rename(columns={"quantity": "quantity_transaction"})
                .rename(columns={"quantity_pos": "quantity"})
            )
            print(f"new_closed2_final:\n{new_closed2_final}")
            dup_matches2 = new_closed2_final.loc[
                new_closed2_final.duplicated(subset=["position_lot_id"], keep="first")]
            if len(dup_matches2) > 0:
                # something impossible happened
                raise Exception("duplicates found after matching on quantity grouped by symbol")
            new_closed_positions = pd.concat([new_closed_positions, new_closed2_final])
            # print(new_closed_positions[[
            #     "quantity", "quantity_transaction", "original_qty", "price_paid"]])

    # Case 4: 2 or more sale transactions cover the total quantity of positions sold
    # per symbol but they both sold some of the same position_lot_id
    # Example: Position A (10 shares) + Position B (15 shares) sold via
    # Transaction 1 (12 shares) + Transaction 2 (13 shares)
    # Result: Split missing positions to match transactions:
    #   - Transaction 1: 10 from A, 2 from B
    #   - Transaction 2: 13 from B
    missing3 = missing1.loc[
        ~missing1["position_lot_id"].isin(
            new_closed_positions["position_lot_id"])]
    closed3 = closed_transactions.loc[
        ~closed_transactions["transaction_id"].isin(
            new_closed_positions["transaction_id"])]
    
    if len(missing3) > 0 and len(closed3) > 0:
        # Group by symbol and check if total quantities match
        missing3_reset = missing3.reset_index()
        closed3_reset = closed3.reset_index()
        
        missing3_totals = missing3_reset.groupby("symbol_description")["quantity"].sum()
        closed3_totals = closed3_reset.groupby("symbol_description")["quantity"].sum()
        
        # Find symbols where total quantities match
        matched_symbols = missing3_totals.index.intersection(closed3_totals.index)
        matched_symbols = [s for s in matched_symbols 
                          if missing3_totals[s] == closed3_totals[s]]
        
        if len(matched_symbols) > 0:
            new_closed3_rows = []
            for symbol in matched_symbols:
                # Get positions and transactions for this symbol, sorted by date_acquired/quantity
                sym_positions = missing3_reset.loc[
                    missing3_reset["symbol_description"] == symbol
                ].sort_values("date_acquired").to_dict("records")
                sym_transactions = closed3_reset.loc[
                    closed3_reset["symbol_description"] == symbol
                ].sort_values("quantity").to_dict("records")
                
                # Track remaining quantity for each position
                pos_remaining = {p["position_lot_id"]: p["quantity"] for p in sym_positions}
                pos_data = {p["position_lot_id"]: p for p in sym_positions}
                
                # For each transaction, consume from positions until fulfilled
                for txn in sym_transactions:
                    txn_qty_remaining = txn["quantity"]
                    txn_mv = txn["market_value"]
                    txn_fee = txn["transaction_fee"]
                    price_per_share = txn_mv / txn["quantity"]
                    fee_per_share = txn_fee / txn["quantity"]
                    
                    for pos_lot_id in list(pos_remaining.keys()):
                        if txn_qty_remaining <= 0:
                            break
                        if pos_remaining[pos_lot_id] <= 0:
                            continue
                        
                        # Take as much as we can from this position
                        qty_to_take = min(pos_remaining[pos_lot_id], txn_qty_remaining)
                        pos = pos_data[pos_lot_id]
                        
                        new_closed3_rows.append({
                            "symbol_description": symbol,
                            "quantity": qty_to_take,
                            "position_lot_id": pos_lot_id,
                            "account_id_key": pos["account_id_key"],
                            "position_id": pos["position_id"],
                            "price_paid": pos["price_paid"],
                            "date_acquired": pos["date_acquired"],
                            "original_qty": pos["original_qty"],
                            "market_value": price_per_share * qty_to_take,
                            "transaction_fee": fee_per_share * qty_to_take,
                            "transaction_id": txn["transaction_id"],
                            "date_closed": txn["date_closed"],
                            "timestamp": txn["timestamp"]
                        })
                        
                        pos_remaining[pos_lot_id] -= qty_to_take
                        txn_qty_remaining -= qty_to_take
            
            if new_closed3_rows:
                new_closed3 = pd.DataFrame(new_closed3_rows)
                print(f"case 4 matched (position split to match transactions):\n{new_closed3}")
                new_closed_positions = pd.concat([new_closed_positions, new_closed3])
                # Clear the 'M' flag if case 4 resolved the duplicate matches
                if case_flag == 'M':
                    case_flag = ''
                    case_message = ''
                    unmatched_count = 0
    
    # Apply hardcoded patches (bypass all case logic)
    if patch_key in HARDCODED_PATCHES:
        patch_rows = []
        missing_orig_reset = missing1_original.reset_index()
        closed_orig_reset = closed_transactions_original.reset_index()
        for _patch in HARDCODED_PATCHES[patch_key]:
            _txn_id = _patch["transaction_id"]
            _lot_ids = _patch["position_lot_ids"]
            _txn_rows = closed_orig_reset.loc[
                closed_orig_reset["transaction_id"] == _txn_id]
            if len(_txn_rows) == 0:
                print(f"patch warning: transaction_id {_txn_id} not found")
                continue
            _txn = _txn_rows.iloc[0].to_dict()
            _pos_rows = missing_orig_reset.loc[
                missing_orig_reset["position_lot_id"].isin(_lot_ids)]
            if len(_pos_rows) == 0:
                print(f"patch warning: no positions found for lot_ids {_lot_ids}")
                continue
            _total_qty = _pos_rows["quantity"].sum()
            for _, _pos in _pos_rows.iterrows():
                _qty_frac = _pos["quantity"] / _total_qty
                patch_rows.append({
                    "symbol_description": _pos["symbol_description"],
                    "quantity": _pos["quantity"],
                    "position_lot_id": _pos["position_lot_id"],
                    "account_id_key": _pos["account_id_key"],
                    "position_id": _pos["position_id"],
                    "price_paid": _pos["price_paid"],
                    "date_acquired": _pos["date_acquired"],
                    "original_qty": _pos["original_qty"],
                    "market_value": _txn["market_value"] * _qty_frac,
                    "transaction_fee": _txn["transaction_fee"] * _qty_frac,
                    "transaction_id": _txn_id,
                    "date_closed": _txn["date_closed"],
                    "timestamp": _txn["timestamp"],
                })
        if patch_rows:
            _patch_df = pd.DataFrame(patch_rows)
            print(f"hardcoded patches applied:\n"
                  f"{_patch_df[['symbol_description','quantity','transaction_id','position_lot_id']]}")
            new_closed_positions = pd.concat(
                [new_closed_positions, _patch_df], ignore_index=True)
            if case_flag == 'M':
                _still_dup = dup_matches.loc[
                    ~dup_matches["position_lot_id"].isin(patched_lot_ids)]
                if len(_still_dup) == 0:
                    case_flag = ''
                    case_message = ''
                    unmatched_count = 0

    # Check if there are still unmatched transactions
    closed4 = closed_transactions_original.loc[
        ~closed_transactions_original["transaction_id"].isin(
            new_closed_positions["transaction_id"])]
    if len(closed4) > unmatched_count:
        print(f"unmatched: \n {closed4}")
        case_flag += 'U'
        case_message = "unmatched transactions left over"
        unmatched_count = len(closed4)

    if len(new_closed_positions) > 0:
        positions = new_closed_positions.apply(
            lambda r: ClosedPosition(
                r["position_lot_id"],
                r["account_id_key"],
                r["symbol_description"],
                r["price_paid"],
                r["date_acquired"],
                r["quantity"],
                r["original_qty"],
                r["market_value"],
                transaction_id = r["transaction_id"],
                transaction_fee = r["transaction_fee"],
                date_closed=r["date_closed"]), axis=1)
        
        gmetrics = positions.apply(lambda p: p.compute_gains())

        gm_df = pd.DataFrame(gmetrics.values.tolist())

        closed_gains_df = pd.concat([
            new_closed_positions.reset_index(drop=True),gm_df],axis=1)

        print_cols = ["symbol_description", "quantity", "transaction_id", 
                      "date_closed", "market_value"]
        print(f"closed_gains_df:\n{closed_gains_df[print_cols]}")        
        cols = [
        "symbol_description", "date_closed", "date_acquired", "price_paid", "quantity",
        "market_value", "original_qty", "account_id_key", "position_id", "position_lot_id",
        "timestamp", "transaction_id", "transaction_fee",
        "percent_price_gain", "gain", "percent_gain",
        "annualized_pct_gain", "days_held"]
        yield Output(
            closed_gains_df[cols],
            metadata={
                'case_flag': case_flag, 'case_message': case_message, 
                'unmatched_count': unmatched_count}
        )
    yield AssetMaterialization(
        asset_key="closed_positions", 
        metadata={
            'case_flag': case_flag, 'case_message': case_message, 
            'unmatched_count': unmatched_count})