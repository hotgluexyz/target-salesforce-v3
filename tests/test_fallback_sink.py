from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from hotglue_etl_exceptions import InvalidPayloadError

from target_salesforce_v3.sinks import FallbackSink


def test_fallback_sink_raises_invalid_payload_error_for_account_create_failure():
    sink = FallbackSink.__new__(FallbackSink)
    sink.logger = Mock()
    sink.stream_name = "Account"
    sink._config = {}
    sink.key_properties = []
    sink._target = SimpleNamespace(read_only_fields={})
    sink.sf_fields_description = Mock(return_value={
        "createable": ["Name"],
        "custom": [],
        "required": [],
        "external_ids": [],
        "pickable": {},
    })
    sink.request_api = Mock(side_effect=Exception("INVALID_FIELD_FOR_INSERT_UPDATE: Name"))
    sink.link_attachment_to_object = Mock()
    sink._handle_person_account = Mock()

    with pytest.raises(
        InvalidPayloadError,
        match="Attempted to write read-only fields. Unable to extract read-only fields to retry request: INVALID_FIELD_FOR_INSERT_UPDATE: Name",
    ):
        sink.upsert_record({"object_type": "Account", "Name": "Invalid"}, context={})


def _fallback_sink(fields, stream="OrderItem", config=None):
    sink = FallbackSink.__new__(FallbackSink)
    sink.logger = Mock()
    sink.stream_name = stream
    sink._config = config or {}
    sink._target = SimpleNamespace(read_only_fields={})
    sink.get_sobjects_list = Mock(return_value=[{"name": stream, "label": stream, "labelPlural": stream}])
    sink.get_fields_for_object = Mock(return_value=fields)
    sink.request_api = Mock()
    return sink


ORDER_ITEM_FIELDS = {
    "OrderId": {"type": "reference", "referenceTo": ["Order"], "createable": True, "updateable": False},
    "OwnerId": {"type": "reference", "referenceTo": ["User", "Group"], "createable": True, "updateable": True},
    "Quantity": {"type": "double", "createable": True, "updateable": True},
}


def test_fallback_sink_relation_fields_are_single_object_lookups():
    sink = _fallback_sink(ORDER_ITEM_FIELDS)
    assert sink.relation_fields == [{"field": "OrderId", "objectName": "Order"}]


def test_fallback_sink_rejects_unresolved_parent_and_keeps_resolved_id():
    sink = _fallback_sink(ORDER_ITEM_FIELDS)
    with pytest.raises(InvalidPayloadError, match="did not match an exported Order"):
        sink.preprocess_record({"OrderId": "sq:order-1", "Quantity": 1}, context={})
    record = sink.preprocess_record({"OrderId": "801fj00002MJaBlAAL", "Quantity": 1}, context={})
    assert record["OrderId"] == "801fj00002MJaBlAAL"


def test_fallback_sink_update_by_id_omits_create_only_fields():
    sink = _fallback_sink(ORDER_ITEM_FIELDS)
    sink.request_api.return_value = SimpleNamespace(status_code=204)
    result = sink._update_by_id(
        {"OrderId": "801fj00002MJaBlAAL", "Quantity": 2}, "sobjects/OrderItem", "OrderItem",
        None, {}, "802fj00001FkQmMAAV",
    )
    assert result == ("802fj00001FkQmMAAV", True, {})
    assert sink.request_api.call_args.kwargs["request_data"] == {"Quantity": 2}


def test_fallback_sink_looks_up_by_read_only_boolean_field():
    fields = {"IsStandard": {"type": "boolean", "createable": False, "updateable": False},
              "Name": {"type": "string", "createable": True, "updateable": True}}
    sink = _fallback_sink(fields, "Pricebook2", {"lookup_fields": {"Pricebook2": "IsStandard"}})
    sink.request_api.return_value = Mock(json=Mock(return_value={"records": [{"Id": "01s3j000001xfJEAAY"}]}))
    record = sink.preprocess_record({"IsStandard": True}, context={})
    assert record["Id"] == "01s3j000001xfJEAAY"
    assert "IsStandard = true" in sink.request_api.call_args.kwargs["params"]["q"]


def test_fallback_sink_lookup_skips_date_cleared_by_clear_falsy_date_fields():
    fields = {"ReviewDate__c": {"type": "date", "createable": True, "updateable": True},
              "Name": {"type": "string", "createable": True, "updateable": True}}
    sink = _fallback_sink(fields, "Thing__c", {"lookup_fields": {"Thing__c": ["ReviewDate__c", "Name"]}})
    sink.request_api.return_value = Mock(json=Mock(return_value={"records": []}))
    sink.preprocess_record({"ReviewDate__c": False, "Name": "A"}, context={})
    query = sink.request_api.call_args.kwargs["params"]["q"]
    assert "ReviewDate__c" not in query.split("WHERE", 1)[1]
    assert "Name = 'A'" in query


def test_fallback_sink_lookup_skips_empty_read_only_date():
    fields = {"Closed__c": {"type": "date", "createable": False, "updateable": False},
              "Name": {"type": "string", "createable": True, "updateable": True}}
    sink = _fallback_sink(fields, "Thing__c", {"lookup_fields": {"Thing__c": ["Closed__c", "Name"]}})
    sink.request_api.return_value = Mock(json=Mock(return_value={"records": []}))
    sink.preprocess_record({"Closed__c": False, "Name": "A"}, context={})
    where = sink.request_api.call_args.kwargs["params"]["q"].split("WHERE", 1)[1]
    assert "Closed__c" not in where and "Name = 'A'" in where
