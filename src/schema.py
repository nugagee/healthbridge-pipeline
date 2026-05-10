# src/schema.py

TABLE_SCHEMAS = {
    # Matches current SOURCE_TABLES in src/extractor.py
    "patient_table": {
        "patient_id": "str",
        "first_name": "str",
        "last_name": "str",
        "date_of_birth": "datetime",
        "gender": "str",
        "phone": "str",
        "email": "str",
        "created_at": "datetime",
    },
    "center_table": {
        "center_id": "str",
        "center_name": "str",
        "city": "str",
        "state": "str",
        "created_at": "datetime",
    },
    "appointment_table": {
        "appointment_id": "str",
        "patient_id": "str",
        "center_id": "str",
        "appointment_date": "datetime",
        "status": "str",
    },
    "payment_table": {
        "payment_id": "str",
        "patient_id": "str",
        "amount": "float",
        "payment_method": "str",
        "payment_status": "str",
        "payment_date": "datetime",
    },
    "test_table": {
        "test_name": "str",
        "category": "str",
        "price": "float",
        "test_id": "str",
    },
    "test_result_table": {
        "result_id": "str",
        "appointment_id": "str",
        "test_id": "str",
        "result_value": "str",
        "result_status": "str",
        "test_date": "datetime",
        "created_at": "datetime",
    },
}

# Columns used for partitioning in each table
PARTITION_COLUMNS = {
    "patient_table": "created_at",
    "center_table": "created_at",
    "appointment_table": "appointment_date",
    "payment_table": "payment_date",
    "test_table": None,  # dimension-like table
    "test_result_table": "test_date",
}
