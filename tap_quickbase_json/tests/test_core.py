"""Tests standard tap features using the built-in SDK tests library."""
import datetime
import json
import re

from singer_sdk.testing import get_standard_tap_tests

from tap_quickbase_json.tap import TapQuickbaseJson

SAMPLE_CONFIG = {
    "qb_hostname": "somehost.quickbase.com",
    "qb_appid": "someid",
    "qb_user_token": "sometoken",
    "start_date": "2022-05-10T00:00:01Z",
    "table_catalog": ["my_table", "my_other_table"],
}

META_TABLES = {
    "qb_meta_tables",
    "qb_meta_fields",
}


def mock_tables_response_json(include=None):
    include = include or ["t1", "t2", "t3"]
    tables = [
        {
            "name": "My Table",
            "id": "t1",
        },
        {
            "name": "My Other Table",
            "id": "t2",
        },
        {
            "name": "My Excluded Table",
            "id": "t3",
        },
    ]
    return [table for table in tables if table["id"] in include]


def mock_fields_response_json(table_id, field_1=None):
    field_1 = field_1 or {
        "id": 1,
        "label": f"Field 1 from table {table_id}",
        "fieldType": "text",
    }

    return [
        field_1,
        {
            "id": 2,
            "label": "Record ID#",
            "fieldType": "recordid",
        },
        {
            "id": 3,
            "label": "Date Modified",
            "fieldType": "timestamp",
        },
    ]


def mock_query_response_json(table_id, field_1=None):
    field_1 = field_1 or {"value": f"Random text for field 1 from {table_id}"}
    return {
        "data": [
            {
                "1": field_1,
                "2": {"value": 1},
                "3": {"value": "2021-02-09T22:22:13Z"},
            }
        ],
        "metadata": {
            "totalRecords": 1,
            "numRecords": 1,
        },
    }


def match_request_query_body(table_id):
    def matcher(request):
        return table_id == request.json()["from"]

    return matcher


def mock_tables_request(requests_mock, include=None):
    requests_mock.get(
        "https://api.quickbase.com/v1/tables", json=mock_tables_response_json(include=include)
    )


def mock_fields_request(requests_mock, table_id, field_1=None):
    requests_mock.get(
        f"https://api.quickbase.com/v1/fields?tableId={table_id}&includeFieldPerms=False",
        json=mock_fields_response_json(table_id, field_1=field_1),
    )


def mock_query_request(requests_mock, table_id, field_1=None):
    requests_mock.post(
        "https://api.quickbase.com/v1/records/query",
        additional_matcher=match_request_query_body(table_id),
        json=mock_query_response_json(table_id, field_1),
    )


def mock_all_requests(requests_mock):
    mock_tables_request(requests_mock)
    for table_id in ["t1", "t2", "t3"]:
        mock_fields_request(requests_mock, table_id)
        mock_query_request(requests_mock, table_id)


def test_standard_tap_tests(requests_mock):
    """Run standard tap tests from the SDK."""
    mock_all_requests(requests_mock)

    tests = get_standard_tap_tests(TapQuickbaseJson, config=SAMPLE_CONFIG)
    for test in tests:
        test()


def test_table_catalog_restricted(requests_mock):
    """Tests that specifying table_catalog excludes unselected tables."""
    mock_all_requests(requests_mock)

    tap = TapQuickbaseJson(config=SAMPLE_CONFIG)
    assert set(tap.streams.keys()) == {"my_table", "my_other_table"} | META_TABLES


def test_table_catalog_not_restricted(requests_mock):
    """Tests that not specifying table_catalog selects all tables."""
    mock_all_requests(requests_mock)

    tap = TapQuickbaseJson(config={**SAMPLE_CONFIG, **{"table_catalog": []}})
    assert set(tap.streams.keys()) == {"my_table", "my_other_table", "my_excluded_table"} | META_TABLES


def test_empty_timestamps(requests_mock):
    """Tests that empty timestamp fields are converted to None/Null"""
    mock_tables_request(requests_mock, include="t1")
    mock_fields_request(
        requests_mock,
        "t1",
        field_1={
            "id": 1,
            "label": "Field 1",
            "fieldType": "timestamp",
        },
    )
    mock_query_request(requests_mock, "t1", field_1={"value": ""})

    tap = TapQuickbaseJson(config=SAMPLE_CONFIG)
    stream = tap.streams["my_table"]
    record = next(stream.get_records({}))
    assert record["field_1"] is None


def test_infinity_is_none(requests_mock):
    """Tests that Infinities are converted to None/Null"""
    mock_tables_request(requests_mock, include="t1")
    mock_fields_request(
        requests_mock,
        "t1",
        field_1={
            "id": 1,
            "label": "Field 1",
            "fieldType": "number",
        },
    )
    mock_query_request(requests_mock, "t1", field_1=json.loads('{"value": Infinity}'))

    tap = TapQuickbaseJson(config=SAMPLE_CONFIG)
    stream = tap.streams["my_table"]
    record = next(stream.get_records({}))
    assert record["field_1"] is None


class FakeTable:
    """Answers record queries like Quickbase: every page is a new query on the records as they are now."""

    PAGE_SIZE = 3

    def __init__(self, modified):
        """Takes the modification time, in seconds, of each record id."""
        self.modified = modified
        self.after_first_page = None

    def query(self, request, _context):
        body = request.json()
        compare = {
            "OAF": lambda value, limit: value >= limit,
            "BF": lambda value, limit: value < limit,
            "GT": lambda value, limit: value > limit,
        }
        clauses = re.findall(r"\{'(\d+)'\.(\w+)\.'(\d+)'\}", body["where"])

        def value(record_id, field_id):
            return record_id if int(field_id) == 2 else self.modified[record_id] * 1000

        found = [
            record_id
            for record_id in self.modified
            if all(compare[op](value(record_id, field), int(limit)) for field, op, limit in clauses)
        ]
        found.sort(key=lambda record_id: (value(record_id, body["sortBy"][0]["fieldId"]), record_id))
        skip = body.get("options", {}).get("skip", 0)
        page = found[skip:][: self.PAGE_SIZE]
        response = {
            "data": [
                {
                    "1": {"value": "text"},
                    "2": {"value": record_id},
                    "3": {
                        "value": datetime.datetime.utcfromtimestamp(self.modified[record_id]).isoformat()
                        + "Z"
                    },
                }
                for record_id in page
            ],
            "metadata": {"totalRecords": len(found), "numRecords": len(page)},
        }
        if self.after_first_page:
            self.after_first_page()
            self.after_first_page = None
        return response

    def synced_ids(self, requests_mock):
        mock_tables_request(requests_mock, include="t1")
        mock_fields_request(requests_mock, "t1")
        requests_mock.post("https://api.quickbase.com/v1/records/query", json=self.query)
        stream = TapQuickbaseJson(config=SAMPLE_CONFIG).streams["my_table"]
        return {record["record_id_nbr"] for record in stream.get_records({})}


START = 1700000000


def test_record_edited_between_pages(requests_mock):
    """Tests that editing a record we already have does not make us miss another one."""
    table = FakeTable({record_id: START + record_id for record_id in range(1, 9)})
    table.after_first_page = lambda: table.modified.update({2: START + 100})
    assert table.synced_ids(requests_mock) == set(range(1, 9))


def test_record_deleted_between_pages(requests_mock):
    """Tests that deleting a record we already have does not make us miss another one."""
    table = FakeTable({record_id: START + record_id for record_id in range(1, 9)})
    table.after_first_page = lambda: table.modified.pop(2)
    assert table.synced_ids(requests_mock) == set(range(1, 9))


def test_more_records_in_one_second_than_in_a_page(requests_mock):
    """Tests that records of a bulk import, all modified in the same second, are all returned."""
    table = FakeTable({**{record_id: START for record_id in range(1, 9)}, 9: START + 1, 10: START + 5})
    table.after_first_page = lambda: table.modified.update({2: START + 100})
    assert table.synced_ids(requests_mock) == set(range(1, 11))


def test_second_field_named_like_date_modified(requests_mock):
    """Tests that a blank field, whose name cleans up to date_modified, is not used for paging."""
    table = FakeTable({record_id: START + record_id for record_id in range(1, 9)})
    mock_tables_request(requests_mock, include="t1")
    extra = [{"id": 9, "label": "Date-Modified", "fieldType": "timestamp"}]
    requests_mock.get("https://api.quickbase.com/v1/fields", json=mock_fields_response_json("t1") + extra)
    asked = requests_mock.post("https://api.quickbase.com/v1/records/query", json=table.query)
    stream = TapQuickbaseJson(config=SAMPLE_CONFIG).streams["my_table"]
    assert {record["record_id_nbr"] for record in stream.get_records({})} == set(range(1, 9))
    assert all(request.json()["where"].startswith("{'3'.OAF.") for request in asked.request_history)


def test_no_key_properties_in_catalog(requests_mock):
    """Tests that paging does not depend on the primary keys the catalog asks for."""
    table = FakeTable({record_id: START for record_id in range(1, 9)})
    mock_tables_request(requests_mock, include="t1")
    mock_fields_request(requests_mock, "t1")
    requests_mock.post("https://api.quickbase.com/v1/records/query", json=table.query)
    stream = TapQuickbaseJson(config=SAMPLE_CONFIG).streams["my_table"]
    stream.primary_keys = []
    assert {record["record_id_nbr"] for record in stream.get_records({})} == set(range(1, 9))
