"""Retrieve transaction families and explain lifecycle classification results.

Aim:
    This module finds every transaction event related to one root purchase. It
    keeps the lookup inside a single banner and card, follows linked returns or
    replacement purchases, handles cycles, and preserves every detail row for
    each discovered transaction number.

Source data:
    Use :func:`load_transactions_excel` with a local ``.xlsx`` workbook, or pass
    an existing :class:`pandas.DataFrame` directly to
    :func:`get_transaction_family`. The source must contain these columns:

    * ``banner`` - business/banner identifier.
    * ``cardnumber`` - customer loyalty card identifier.
    * ``transnumber`` - identifier of the current transaction.
    * ``originating_transnumber`` - originating or parent transaction identifier.
    * ``original_transaction_num`` - preferred predecessor transaction identifier.
    * ``transactiontype`` - event type; the root row must be ``PURCHASE``.

    Additional columns, such as point type or loyalty currency, are retained in
    the result. Identifier values are normalized to trimmed pandas strings so
    leading zeros are preserved.

Results:
    ``load_transactions_excel`` returns the validated, normalized worksheet as a
    DataFrame. ``get_transaction_family`` returns a new, zero-indexed DataFrame
    containing the root purchase and all transitively linked transaction rows.
    ``explain_scenario_classification`` compares a family summary with the YAML
    scenario rules and returns the exact failed conditions behind an
    ``unclassified`` result.
"""

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pandas as pd
import yaml


DEFAULT_SCENARIO_CONFIG_PATH = (
    Path(__file__).resolve().parents[1] / "metadata" / "scenario_classification.yaml"
)


REQUIRED_COLUMNS = ("banner",
                    "cardnumber",
                    "transnumber",
                    "originating_transnumber",
                    "original_transaction_num",
                    "transactiontype"
                )

IDENTIFIER_COLUMNS = ("banner",
                      "cardnumber",
                      "transnumber",
                      "originating_transnumber",
                      "original_transaction_num",
                    )


def evaluate_condition(value: Any, operator: str, target: Any) -> bool:
    """Evaluate one scenario condition using the classifier's operators."""
    if operator == "any":
        return True
    if value is None or pd.isna(value):
        return False

    try:
        if operator == "equal":
            return bool(value == target)
        if operator == "greater_than_or_equal":
            return bool(value >= target)
        if operator == "less_than_or_equal":
            return bool(value <= target)
        if operator == "greater_than":
            return bool(value > target)
        if operator == "less_than":
            return bool(value < target)
    except TypeError:
        return False

    return False


def get_applicable_scenarios(
    scenarios_config: Mapping[str, Any],
    banner: str,
) -> dict[str, Mapping[str, Any]]:
    """Return scenario rules considered by the classifier for a banner."""
    scenarios = scenarios_config.get("scenarios", scenarios_config)
    banner_exclusive = {"SEF", "SRF", "HOC", "BM", "FGLF", "CTP"}
    applicable_scenarios = {}

    for scenario_name, scenario_config in scenarios.items():
        normalized_name = scenario_name.lower()
        if banner != "CTP" and normalized_name.startswith("ctp_"):
            continue
        if banner in banner_exclusive and "void" in normalized_name:
            continue
        applicable_scenarios[scenario_name] = scenario_config

    return applicable_scenarios


def _serializable_value(value: Any) -> Any:
    """Convert pandas and NumPy scalar values into JSON-friendly values."""
    if value is None or pd.isna(value):
        return None
    return value.item() if hasattr(value, "item") else value


def explain_scenario_classification(
    summary_row: Mapping[str, Any] | pd.Series,
    *,
    banner: str | None = None,
    scenarios_config: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Explain why a transaction family did or did not match each scenario.

    This function is intended for investigation tools. Pass one family summary
    row produced by ``build_family_summary_df``. Rules are loaded from the
    repository's ``scenario_classification.yaml`` by default and applied in the
    same order and with the same banner filtering as ``ScenarioClassifier``.

    Args:
        summary_row: Mapping or pandas Series containing classification metrics,
            such as ``return_count``, ``redeem_count``, and ``final_balance``.
        banner: Banner used to select applicable rules. Defaults to the summary
            row's ``banner`` value.
        scenarios_config: Optional parsed scenario configuration used for tests
            or alternate rule sets. Production callers should omit this.

    Returns:
        A JSON-friendly report with the resulting classification, whether it is
        unclassified, the closest scenario names, and one result per applicable
        scenario. Each scenario result contains its failed conditions with the
        metric, actual value, operator, expected value, and a readable reason.

    Raises:
        ValueError: If no banner is supplied or present in ``summary_row``.
    """
    row = summary_row.to_dict() if isinstance(summary_row, pd.Series) else dict(summary_row)
    selected_banner = str(banner if banner is not None else row.get("banner", "")).strip()
    if not selected_banner:
        raise ValueError("A banner is required to explain scenario classification")

    if scenarios_config is None:
        with DEFAULT_SCENARIO_CONFIG_PATH.open(encoding="utf-8") as config_file:
            scenarios_config = yaml.safe_load(config_file)

    scenario_results = []
    classification = "unclassified"
    for scenario_name, scenario_config in get_applicable_scenarios(
        scenarios_config, selected_banner
    ).items():
        failed_conditions = []
        for metric, rule in scenario_config.get("conditions", {}).items():
            actual_value = row.get(metric)
            operator = rule.get("operator")
            expected_value = rule.get("value")
            if metric in row and evaluate_condition(actual_value, operator, expected_value):
                continue

            serializable_actual = _serializable_value(actual_value)
            reason = (
                f"Missing required metric {metric!r}"
                if metric not in row
                else f"{metric}={serializable_actual!r} failed "
                     f"{operator} {expected_value!r}"
            )
            failed_conditions.append(
                {
                    "metric": metric,
                    "actual_value": serializable_actual,
                    "operator": operator,
                    "expected_value": _serializable_value(expected_value),
                    "reason": reason,
                }
            )

        matched = not failed_conditions
        scenario_results.append(
            {
                "scenario_name": scenario_name,
                "description": scenario_config.get("description", ""),
                "matched": matched,
                "failed_condition_count": len(failed_conditions),
                "failed_conditions": failed_conditions,
            }
        )
        if matched and classification == "unclassified":
            classification = scenario_name

    minimum_failures = min(
        (result["failed_condition_count"] for result in scenario_results),
        default=0,
    )
    closest_scenarios = (
        [
            result["scenario_name"]
            for result in scenario_results
            if result["failed_condition_count"] == minimum_failures
        ]
        if classification == "unclassified"
        else []
    )

    return {
        "banner": selected_banner,
        "cardnumber": _serializable_value(row.get("cardnumber")),
        "root_purchase_transnumber": _serializable_value(
            row.get("root_purchase_transnumber")
        ),
        "classification": classification,
        "is_unclassified": classification == "unclassified",
        "closest_scenarios": closest_scenarios,
        "scenario_results": scenario_results,
    }


def _validate_required_columns(transactions: pd.DataFrame) -> None:
    """Ensure transaction data contains every column needed for family lookup.

    Args:
        transactions: Transaction rows to validate.

    Raises:
        ValueError: If one or more required columns are missing.
    """
    missing_columns = [column for column in REQUIRED_COLUMNS if column not in transactions.columns]
    if missing_columns:
        raise ValueError("Transaction data is missing required columns: " + ", ".join(missing_columns))


def _normalize_identifiers(transactions: pd.DataFrame) -> pd.DataFrame:
    """Return a copy with identifiers converted to trimmed pandas strings.

    Converting identifiers to strings preserves values such as leading-zero card
    and transaction numbers. The input DataFrame is not modified.

    Args:
        transactions: Transaction rows whose identifier columns will be normalized.

    Returns:
        A copy of the rows with normalized identifier columns.
    """
    normalized = transactions.copy()
    for column in IDENTIFIER_COLUMNS:
        normalized[column] = normalized[column].astype("string").str.strip()
    return normalized


def load_transactions_excel(excel_path: str | Path,
                            sheet_name: str | int = 0) -> pd.DataFrame:
    """Load and validate transaction rows from an Excel worksheet.

    Identifier columns are read as strings so Excel values such as ``000100``
    retain their leading zeros. Required family-link columns are validated before
    the normalized rows are returned.

    Args:
        excel_path: Path to the local ``.xlsx`` workbook.
        sheet_name: Worksheet name or zero-based worksheet index. Defaults to the
            first worksheet.

    Returns:
        The validated transaction rows with normalized identifiers.

    Raises:
        ValueError: If a required column is missing.
        FileNotFoundError: If ``excel_path`` does not exist.
    """
    transactions = pd.read_excel(excel_path,
                                 sheet_name=sheet_name,
                                 dtype={column: "string" for column in IDENTIFIER_COLUMNS},
                                 engine="openpyxl",
                                )
    _validate_required_columns(transactions)

    return _normalize_identifiers(transactions)


def get_transaction_family(transactions: pd.DataFrame,
                           *,
                           banner: str,
                           cardnumber: str,
                           root_transaction_id: str) -> pd.DataFrame:
    """Find all rows belonging to one root purchase's transaction family.

    The search is restricted to one banner and card. A root must be a ``PURCHASE``
    whose transaction and originating transaction identifiers match. Descendants
    are discovered breadth-first using ``original_transaction_num`` as the
    preferred predecessor, then ``originating_transnumber`` as a fallback. The
    visited set prevents cycles, and all point-detail rows for discovered
    transaction identifiers are retained.

    Args:
        transactions: Loaded transaction rows containing the required columns.
        banner: Banner that owns the transaction family.
        cardnumber: Card number that owns the transaction family.
        root_transaction_id: Transaction identifier of the root purchase.

    Returns:
        A new DataFrame containing every row reachable from the root, with a fresh
        integer index.

    Raises:
        ValueError: If required columns are missing or the specified root purchase
            does not exist in the requested banner and card scope.
    """
    _validate_required_columns(transactions)
    normalized = _normalize_identifiers(transactions)

    banner = str(banner).strip()
    cardnumber = str(cardnumber).strip()
    root_transaction_id = str(root_transaction_id).strip()

    scope_mask = (normalized["banner"].eq(banner) & normalized["cardnumber"].eq(cardnumber)).fillna(False)
    scoped = normalized.loc[scope_mask].copy()

    root_mask = (scoped["transactiontype"].astype("string").str.strip().str.upper().eq("PURCHASE")
                 & scoped["transnumber"].eq(root_transaction_id)
                 & scoped["originating_transnumber"].eq(root_transaction_id)).fillna(False)
    if not root_mask.any():
        raise ValueError("Root purchase was not found for "
                         f"banner={banner!r}, cardnumber={cardnumber!r}, "
                         f"root_transaction_id={root_transaction_id!r}"
                         )

    original_transaction = scoped["original_transaction_num"]
    predecessor = original_transaction.mask(original_transaction.isna() | original_transaction.eq(""),
                                            scoped["originating_transnumber"]
                                            )
    scoped["_predecessor_transnumber"] = predecessor.mask(predecessor.isna() | predecessor.eq(""),
                                                          scoped["transnumber"]
                                                          )

    visited = {root_transaction_id}
    frontier = {root_transaction_id}
    while frontier:
        children = set(
            scoped.loc[
                scoped["_predecessor_transnumber"].isin(frontier),
                "transnumber",
            ].dropna()
        )
        frontier = children - visited
        visited.update(frontier)

    family = scoped.loc[scoped["transnumber"].isin(visited)].drop(
        columns="_predecessor_transnumber"
    )
    return family.reset_index(drop=True)