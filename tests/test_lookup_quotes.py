from types import SimpleNamespace
from unittest.mock import Mock

from target_salesforce_v3.client import SalesforceV3Sink
from target_salesforce_v3.sinks import (
    CampaignSink,
    ContactsSink,
    DealsSink,
    FallbackSink,
)


class _NamedFallbackSink(FallbackSink):
    # `name` is a read-only property on the base sink, so it is a class
    # attribute here; tests may reassign it on the instance.
    name = "Account"


def _queries(sink):
    return [
        c.kwargs.get("query", c.args[0] if c.args else None)
        for c in sink.query_sobject.call_args_list
    ]


def _contact_sink():
    sink = ContactsSink.__new__(ContactsSink)
    sink.logger = Mock()
    sink._config = {}
    sink.contact_type = "Contact"
    sink.endpoint = "sobjects/Contact"
    sink.validate_input = lambda record: record
    sink.validate_output = lambda mapping: mapping
    sink.get_pickable = Mock(return_value=None)
    sink.query_sobject = Mock(return_value=[])
    return sink


def _fallback_sink(config=None):
    sink = _NamedFallbackSink.__new__(_NamedFallbackSink)
    sink.logger = Mock()
    sink.stream_name = "Account"
    sink._config = config or {}
    sink.key_properties = []
    sink._target = SimpleNamespace(read_only_fields={})
    sink.sf_fields_description = Mock(
        return_value={
            "createable": ["Ext__c"],
            "custom": [],
            "required": [],
            "external_ids": ["Ext__c"],
            "pickable": {},
        }
    )
    sink.query_sobject = Mock(return_value=[])
    sink.request_api = Mock()
    sink.link_attachment_to_object = Mock()
    sink._handle_person_account = Mock()
    return sink


def test_escape_helper_escapes_backslash_before_quotes():
    esc = SalesforceV3Sink._escape_sql_quotes
    assert esc("a\\") == "a\\\\"
    assert esc("o'b") == "o\\'b"
    assert esc("\\'") == "\\\\\\'"
    assert esc('say "hi"') == 'say \\"hi\\"'
    assert esc("plain@example.com") == "plain@example.com"
    assert esc(None) is None


def test_contact_email_lookup_is_escaped_and_payload_is_not():
    sink = _contact_sink()
    mapping = sink.preprocess_record({"email": "o'brien@example.com"}, {})
    assert _queries(sink) == [
        "SELECT Id from Contact WHERE Email = 'o\\'brien@example.com'"
    ]
    assert mapping["Email"] == "o'brien@example.com"


def test_contact_external_id_lookup_is_escaped_and_payload_is_not():
    sink = _contact_sink()
    record = {"external_id": {"name": "Ext__c", "value": "a'b\\"}}
    mapping = sink.preprocess_record(record, {})
    assert _queries(sink) == ["SELECT Id from Contact WHERE Ext__c = 'a\\'b\\\\'"]
    assert mapping["Ext__c"] == "a'b\\"


def test_contact_email_lookup_unchanged_without_quotes():
    sink = _contact_sink()
    sink.preprocess_record({"email": "plain@example.com"}, {})
    assert _queries(sink) == [
        "SELECT Id from Contact WHERE Email = 'plain@example.com'"
    ]


def test_topic_lookup_is_escaped():
    sink = _contact_sink()
    try:
        sink.assign_to_topic("003", ["Women's Day"])
    except Exception:
        pass  # only the query text matters here
    assert _queries(sink)[0] == (
        "SELECT Id, CreatedDate from Topic WHERE Name = 'Women\\'s Day' "
        "ORDER BY CreatedDate ASC"
    )


def test_deal_contact_email_lookup_is_escaped():
    sink = DealsSink.__new__(DealsSink)
    sink.logger = Mock()
    sink._config = {}
    sink.validate_input = lambda record: record
    sink.get_pickable = Mock(return_value=None)
    sink.query_sobject = Mock(return_value=[])
    record = {
        "title": "Deal",
        "status": "Open",
        "close_date": "2024-01-01",
        "contact_email": "o'brien@example.com",
    }
    try:
        sink.preprocess_record(record, {})
    except Exception:
        pass  # only the query text matters here
    assert _queries(sink)[0] == (
        "SELECT Id, AccountId from Contact WHERE Email = 'o\\'brien@example.com'"
    )


def test_campaign_name_lookup_is_escaped_and_payload_is_not():
    sink = CampaignSink.__new__(CampaignSink)
    sink.logger = Mock()
    sink._config = {}
    sink.validate_input = lambda record: record
    sink.validate_output = lambda mapping: mapping
    sink.query_sobject = Mock(return_value=[])
    mapping = sink.preprocess_record({"name": "Women's Day"}, {})
    assert _queries(sink)[0] == (
        "SELECT Name,Id,CreatedDate from Campaign WHERE Name = 'Women\\'s Day' "
        "ORDER BY CreatedDate ASC"
    )
    assert mapping["Name"] == "Women's Day"


def test_fallback_only_upsert_accounts_lookup_is_escaped():
    sink = _fallback_sink({"only_upsert_accounts": True})
    record = {"object_type": "Account", "Ext__c": "O'Neil\\"}
    try:
        sink.upsert_record(record, context={})
    except Exception:
        pass  # only the query text matters here
    assert _queries(sink)[0] == (
        "SELECT Id,Ext__c FROM Account WHERE Ext__c='O\\'Neil\\\\'"
    )


def test_fallback_link_attachment_external_id_lookup_is_escaped():
    sink = _fallback_sink()
    sink.name = "ContentVersion"
    sink.link_attachment_to_object = FallbackSink.link_attachment_to_object.__get__(
        sink
    )
    response = Mock()
    response.json.return_value = {"records": [{"ContentDocumentId": "069"}]}
    sink.request_api = Mock(return_value=response)
    try:
        sink.link_attachment_to_object("068", {"Account/Ext__c": "O'Neil"})
    except Exception:
        pass  # only the query text matters here
    queries = [
        c.kwargs.get("params", {}).get("q") for c in sink.request_api.call_args_list
    ]
    assert "SELECT Id FROM Account WHERE Ext__c = 'O\\'Neil'" in queries
