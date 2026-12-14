import tempfile
import unittest
from pathlib import Path

import pandas as pd

from app.mcp_tools import (
    explain_scenario_classification,
    get_transaction_family,
    load_transactions_excel,
)


class ExcelFamilyTest(unittest.TestCase):
    def setUp(self) -> None:
        self.transactions = pd.DataFrame(
            [
                {
                    "banner": "SEF",
                    "cardnumber": "000042",
                    "transnumber": "000100",
                    "originating_transnumber": "000100",
                    "original_transaction_num": "",
                    "transactiontype": "PURCHASE",
                    "pointtype": "DOLLARS",
                    "loyaltycurrency": 100,
                },
                {
                    "banner": "SEF",
                    "cardnumber": "000042",
                    "transnumber": "000100",
                    "originating_transnumber": "000100",
                    "original_transaction_num": "000300",
                    "transactiontype": "PURCHASE",
                    "pointtype": "BONUS",
                    "loyaltycurrency": 10,
                },
                {
                    "banner": "SEF",
                    "cardnumber": "000042",
                    "transnumber": "000200",
                    "originating_transnumber": "999999",
                    "original_transaction_num": "000100",
                    "transactiontype": "RETURN",
                    "pointtype": "DOLLARS",
                    "loyaltycurrency": -40,
                },
                {
                    "banner": "SEF",
                    "cardnumber": "000042",
                    "transnumber": "000300",
                    "originating_transnumber": "000200",
                    "original_transaction_num": "",
                    "transactiontype": "PURCHASE",
                    "pointtype": "DOLLARS",
                    "loyaltycurrency": 40,
                },
                {
                    "banner": "OTHER",
                    "cardnumber": "000042",
                    "transnumber": "000200",
                    "originating_transnumber": "000100",
                    "original_transaction_num": "000100",
                    "transactiontype": "RETURN",
                    "pointtype": "DOLLARS",
                    "loyaltycurrency": -100,
                },
            ]
        )

    def _write_excel(self, transactions: pd.DataFrame) -> Path:
        temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(temporary_directory.cleanup)
        excel_path = Path(temporary_directory.name) / "transactions.xlsx"
        transactions.to_excel(excel_path, index=False, engine="openpyxl")
        return excel_path

    def test_loader_preserves_identifiers_as_strings(self) -> None:
        loaded = load_transactions_excel(self._write_excel(self.transactions))

        self.assertEqual(str(loaded["transnumber"].dtype), "string")
        self.assertEqual(loaded.loc[0, "cardnumber"], "000042")
        self.assertEqual(loaded.loc[0, "transnumber"], "000100")

    def test_loader_rejects_missing_required_columns(self) -> None:
        incomplete = self.transactions.drop(columns="transactiontype")

        with self.assertRaisesRegex(ValueError, "transactiontype"):
            load_transactions_excel(self._write_excel(incomplete))

    def test_family_lookup_returns_all_rows_and_stays_in_scope(self) -> None:
        loaded = load_transactions_excel(self._write_excel(self.transactions))

        family = get_transaction_family(
            loaded,
            banner="SEF",
            cardnumber="000042",
            root_transaction_id="000100",
        )

        self.assertEqual(len(family), 4)
        self.assertEqual(
            set(family["transnumber"]),
            {"000100", "000200", "000300"},
        )
        self.assertEqual(set(family["banner"]), {"SEF"})

    def test_family_lookup_rejects_a_non_root_transaction(self) -> None:
        with self.assertRaisesRegex(ValueError, "Root purchase was not found"):
            get_transaction_family(
                self.transactions,
                banner="SEF",
                cardnumber="000042",
                root_transaction_id="000200",
            )

    def test_explanation_reports_failed_conditions_for_unclassified_family(self) -> None:
        scenarios_config = {
            "scenarios": {
                "purchase_only": {
                    "description": "Purchase without returns.",
                    "conditions": {
                        "return_count": {"operator": "equal", "value": 0},
                        "final_balance": {"operator": "greater_than", "value": 0},
                    },
                },
                "full_return": {
                    "description": "Return that closes the balance.",
                    "conditions": {
                        "return_count": {
                            "operator": "greater_than_or_equal",
                            "value": 1,
                        },
                        "final_balance": {"operator": "equal", "value": 0},
                    },
                },
            }
        }
        summary_row = {
            "banner": "OTHER",
            "cardnumber": "000042",
            "root_purchase_transnumber": "000100",
            "return_count": 1,
            "final_balance": 25,
        }

        report = explain_scenario_classification(
            summary_row,
            scenarios_config=scenarios_config,
        )

        self.assertEqual(report["classification"], "unclassified")
        self.assertEqual(report["closest_scenarios"], ["purchase_only", "full_return"])
        self.assertEqual(
            report["scenario_results"][0]["failed_conditions"][0]["metric"],
            "return_count",
        )
        self.assertEqual(
            report["scenario_results"][1]["failed_conditions"][0]["metric"],
            "final_balance",
        )


if __name__ == "__main__":
    unittest.main()