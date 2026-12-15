def get_runtime_parameters(partition_batch_ts: str, banner: list,  start_date: str):
    params = {
        "source_table": "epsilon_lms_encrypted_raw.lms_point_detail",
        "partition_batch_ts": partition_batch_ts,
        "start_date": start_date,
        "banner": banner,
        "date_col": "pointdate",
        "deployment_purpose": "lifecycle_detection_engine",
        "sample_per_scenario": 1,
        "required_columns": [
            "cardnumber",
            "transnumber",
            "originating_transnumber",
            "original_transaction_num",
            "transactiontype",
            "pointtype",
            "pointdate",
            "transdate",
            "loyaltycurrency",
            "banner"
        ],
        "hql_templates": {
            "step1_base_extract": "/hql_patterns/step1_base_extract.hql",
            "step2_normalize_events": "/hql_patterns/step2_normalize_events.hql"
        },
        "output_table": {
            "database": "bw_customer_analytics2",
            "table_name": "lifecycle_detection_output"
        },
        "output_mode": "append",
        "output_path": "hdfs://prd/business_workspace/encrypted/customer_analytics2/database/lifecycle_detection_output/"

    }
    return params