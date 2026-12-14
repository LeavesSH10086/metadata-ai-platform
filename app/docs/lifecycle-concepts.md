# Transaction Lifecycle Concepts

## Purpose

The lifecycle detection engine reads loyalty point-detail records, groups related
transactions into purchase families, summarizes each family's activity, assigns a
configured lifecycle scenario, and writes an event-level Parquet data set for
downstream analysis.

The source is the Hive table configured as `source_table` in
[`runtime_parameters.yaml`](../metadata/runtime_parameters.yaml). The current
configuration points to `epsilon_lms_encrypted_raw.lms_point_detail`.

[`run_engine.py`](../run_engine.py) is the pipeline entry point and owns the stage
order described below.

## Processing Flow

```mermaid
flowchart TD
		Config["YAML configuration"] --> Extract["1. Extract source rows"]
		Source["lms_point_detail"] --> Extract
		Extract --> Normalize["2. Normalize events and links"]
		Normalize --> Expand["3. Expand purchase-family graph"]
		Normalize --> FamilyEvents["Build shared family events"]
		Expand --> FamilyEvents
		FamilyEvents --> Summary["4. Aggregate lifecycle metrics"]
		Summary --> Classify["5. Classify family scenario"]
		Config --> Classify
		Classify --> Final["6. Reattach scenario to events"]
		FamilyEvents --> Final
		Final --> Validate["7. Validate output contract"]
		Config --> Validate
		Validate --> Parquet["Parquet data lake output"]
```

The shared `family_event_df` is persisted with `MEMORY_AND_DISK` because both the
summary stage and the final-table stage consume it. It is unpersisted after the
output is saved.

## Core Data Model

### Event

An event is a source row identified in family joins by `banner`, `cardnumber`, and
`transnumber`. A transaction number can have multiple point-detail rows, so family
metrics use distinct transaction counts where appropriate.

### Root purchase

A row is a root purchase when its normalized event is `PURCHASE` and
`transnumber = originating_transnumber`. Its `transnumber` becomes the
`root_purchase_transnumber` for the family.

### Transaction family

A family contains a root purchase and every descendant reachable through
`predecessor_transnumber`. Family traversal is scoped by `banner` and `cardnumber`
so equal transaction numbers from different customers or banners are not joined.

### Scenario

A scenario is a named set of conditions over one family's aggregate metrics.
Scenarios are evaluated in YAML declaration order, and the first complete match
wins. A valid family that matches no rule is labeled `unclassified`.

## Pipeline Stages

### Step 0: Load configuration

[`step0_yaml_loader.py`](../pyspark/step0_yaml_loader.py) loads four YAML files:

| File | Runtime role |
| --- | --- |
| [`runtime_parameters.yaml`](../metadata/runtime_parameters.yaml) | Source table, extraction range, banner, selected columns, HQL paths, output path, and write mode |
| [`scenario_classification.yaml`](../metadata/scenario_classification.yaml) | Ordered scenario names, descriptions, and metric conditions |
| [`banner_capabilities.yaml`](../metadata/banner_capabilities.yaml) | Declared per-banner capabilities; see [Current limitations](#current-limitations) |
| [`output_schema.yaml`](../metadata/output_schema.yaml) | Output column order, Spark cast types, and nullability |

Configuration loading returns Python dictionaries. Structural validation is not
performed at this stage, so missing keys fail when their consuming stage accesses
them.

### Step 1: Extract the base DataFrame

[`step1_build_base_df.py`](../pyspark/step1_build_base_df.py) substitutes runtime
values into [`step1_base_extract.hql`](../hql_patterns/step1_base_extract.hql) and
executes it with Spark SQL.

The extraction:

- selects the configured `required_columns` with `DISTINCT`;
- includes partitions at or after `partition_batch_ts`;
- includes events whose configured date column is at or after `start_date`;
- restricts rows to the configured `banner`; and
- includes only `record_type = '02'`.

The current required columns are `cardnumber`, `transnumber`,
`originating_transnumber`, `original_transaction_num`, `transactiontype`,
`pointtype`, `pointdate`, `transdate`, `loyaltycurrency`, and `banner`.

### Step 2: Normalize events and relationships

[`step2_build_normalized_df.py`](../pyspark/step2_build_normalized_df.py) registers
the base DataFrame as the `base_extract` temporary view, then applies
[`step2_normalize_events.hql`](../hql_patterns/step2_normalize_events.hql).

It adds three semantic columns:

| Column | Meaning |
| --- | --- |
| `normalized_event` | Maps root purchases to `PURCHASE`, non-root purchase rows to `REPOSTING`, preserves `RETURN`, `EXCHANGE`, and `VOID`, and maps both `REDEEM` and `COMMIT REDEEM` to `REDEEM` |
| `root_purchase_flag` | `1` for a root purchase and `0` otherwise |
| `predecessor_transnumber` | Uses non-blank `original_transaction_num`, otherwise non-blank `originating_transnumber`, otherwise the row's own `transnumber` |

The predecessor precedence is the relationship contract used by graph expansion.
Unknown transaction types pass through as their original value.

### Step 3: Discover transaction families

[`step3_recursive_graph_expansion.py`](../pyspark/step3_recursive_graph_expansion.py)
performs a breadth-first traversal:

1. Seed one traversal for every root purchase.
2. Build directed edges from `predecessor_transnumber` to `transnumber`, excluding
	 self-edges and null identifiers.
3. Join the current frontier to those edges on `banner`, `cardnumber`, and parent
	 transaction number.
4. Left-anti join candidates against previously visited family members. This
	 removes duplicates and prevents cycles from expanding forever.
5. Continue until the frontier is empty.

The output maps each discovered member to a family with the columns `banner`,
`cardnumber`, `root_purchase_transnumber`, and `transnumber`. Expansion is capped
at 100 iterations by default; reaching that cap raises `RuntimeError` rather than
returning a partial mapping.

### Shared family-event view

[`family_event_builder.py`](../pyspark/common/family_event_builder.py) joins the
normalized events to the family mapping. It also derives `event_date` from the
first ten characters of `pointdate`.

An event may be reachable from more than one root. The builder counts candidate
family mappings and uses an owner transaction to disambiguate them. `REPOSTING`
owns itself; other events use a non-blank `original_transaction_num` when present,
then fall back to their own transaction number. If that owner is a known root, the
event is retained only under that root. Events without a direct-root owner remain
under their discovered mappings.

This produces the event-level `family_event_df` used by steps 4 and 6.

### Step 4: Build the family lifecycle summary

[`step4_lifecycle_builder.py`](../pyspark/step4_lifecycle_builder.py) produces one
summary row per `banner`, `cardnumber`, and `root_purchase_transnumber`.

Before aggregation, a generic `VOID` is resolved from the transaction referenced
by `original_transaction_num`:

- a referenced return produces `VOID_RETURN`;
- a referenced exchange produces `VOID_EXCHANGE`; and
- a matching purchase/self-reference produces `VOID_PURCHASE`.

The summary contains these classification metrics:

| Metric | Definition |
| --- | --- |
| `root_purchase_count` | Distinct root transactions represented by `PURCHASE` |
| `reposting_count` | Distinct `REPOSTING` transactions |
| `return_count` | Distinct `RETURN` transactions |
| `exchange_count` | Distinct `EXCHANGE` transactions |
| `void_purchase_count` | Distinct resolved `VOID_PURCHASE` transactions |
| `void_return_count` | Distinct resolved `VOID_RETURN` transactions |
| `void_exchange_count` | Distinct resolved `VOID_EXCHANGE` transactions |
| `redeem_count` | Distinct redeem transactions |
| `day_context_same_flag` | `1` when a return or exchange occurred on the root purchase date, otherwise `0` |
| `final_balance` | Sum of `loyaltycurrency` across family event rows |

`root_purchase_date` is the maximum event date among rows representing the root
purchase. Exchange families also receive `original_purchase_loyalty_currency`,
`reposting_loyalty_currency`, `exchange_price_difference`, and an
`exchange_price_comparison` of `LOWER`, `HIGHER`, or `EQUAL`.

### Step 5: Classify each family

[`step5_scenario_classifier.py`](../pyspark/step5_scenario_classifier.py) collects
the family summaries to the driver, evaluates the configured scenarios in order,
and joins each result back to its summary row.

Every condition in a scenario must match. Supported operators are `any`, `equal`,
`greater_than_or_equal`, `less_than_or_equal`, `greater_than`, and `less_than`.
Because matching is first-match-wins, broad rules placed early in
[`scenario_classification.yaml`](../metadata/scenario_classification.yaml) can
shadow more specific rules later in the file.

The classifier currently applies two name-based banner filters:

- scenarios prefixed with `ctp_` are available only when the runtime banner is
	`CTP`; and
- scenario names containing `void` are excluded for `SEF`, `SRF`, `HOC`, `BM`,
	`FGLF`, and `CTP`.

### Step 6: Build the final event-level table

[`step6_final_table_builder.py`](../pyspark/step6_final_table_builder.py) joins the
classified family summary back to `family_event_df` on `banner`, `cardnumber`, and
`root_purchase_transnumber`. It renames `normalized_event` to `transaction_type`,
adds the current Spark timestamp, and removes duplicate output rows.

The scenario therefore describes the whole family, while each output row describes
one normalized event in that family.

### Step 7: Validate and save output

[`step7_save_output.py`](../pyspark/step7_save_output.py) applies the schema from
[`output_schema.yaml`](../metadata/output_schema.yaml). It rejects an empty output
path or schema, duplicate schema field names, missing DataFrame columns, and nulls
in non-nullable fields. Selected fields are cast and ordered according to the YAML,
then written as Parquet using the configured `append` or `overwrite` mode.

The current output contract is:

| Column | Type | Nullable |
| --- | --- | --- |
| `scenario_name` | string | No |
| `banner` | string | No |
| `cardnumber` | string | Yes |
| `root_purchase_date` | string | Yes |
| `root_purchase_transnumber` | string | No |
| `event_date` | string | Yes |
| `transnumber` | string | No |
| `transaction_type` | string | No |
| `pipelne_operation_ts` | timestamp | Yes |

`pipelne_operation_ts` is intentionally shown exactly as implemented in the current
schema and final-table code.

## Important Invariants

- Relationship joins are scoped by `banner` and `cardnumber`.
- A family always starts from an extracted root `PURCHASE`; transactions not
	reachable from a root do not reach the final output.
- Graph membership is unique per banner, card, root, and transaction tuple.
- Family counts are distinct transaction counts, while `final_balance` sums event
	rows.
- Scenario order is part of the business contract.
- Required output columns are checked for nulls before the Parquet write.

## Current Limitations

- `banner_capabilities.yaml` is loaded and passed into `ScenarioClassifier`, but
	the current filtering logic does not read its `support_void` values. Banner
	behavior is hard-coded in `get_scenarios_for_banner`.
- Scenario-level `requires` blocks in `scenario_classification.yaml` are not
	evaluated by the current classifier.
- Classification calls `collect()`, so all family summaries and row-by-row rule
	evaluation occur on the Spark driver. This may not scale to large family counts.
- YAML structure and runtime parameter combinations are not validated when loaded.
- The output field `pipelne_operation_ts` contains a spelling error that is now
	part of the persisted schema contract. Renaming it requires a coordinated schema
	migration.
- First-match-wins evaluation makes later overlapping scenarios unreachable when
	an earlier, broader scenario already matches.

## Related Documentation

- [`architecture.md`](architecture.md) describes component boundaries.
- [`metadata-schema.md`](metadata-schema.md) describes metadata contracts.
- [`testing_strategy.md`](testing_strategy.md) describes validation and test
	expectations.



