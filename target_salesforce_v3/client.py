"""SalesforceV3 target sink class, which handles writing streams."""

from __future__ import annotations

import time
import re
import functools

import backoff
import requests

from datetime import datetime

from hotglue_singer_sdk.exceptions import FatalAPIError, RetriableAPIError
from hotglue_singer_sdk.sinks import RecordSink
from hotglue_etl_exceptions import InvalidPayloadError, InvalidCredentialsError

from target_salesforce_v3.auth import SalesforceV3Authenticator, get_token_url

from hotglue_singer_sdk.target_sdk.client import HotglueSink
import os
import json

from typing import Union, get_origin, get_args

__location__ = os.path.realpath(os.path.join(os.getcwd(), os.path.dirname(__file__)))


class TargetSalesforceQuotaExceededException(InvalidCredentialsError):
    pass


class MissingRequiredFieldException(Exception):
    pass


class NoCreatableFieldsException(Exception):
    pass


class SalesforceV3Sink(HotglueSink, RecordSink):
    """SalesforceV3 target sink class."""

    unified_to_sf_fields: dict[str, list[str]] = {}

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.api_version = self.config.get("api_version", "55.0").replace("v", "")
        self._object_fields_cache = {}
        self._sobjects_list_cache = None
        self._authenticator = None

    @property
    def permission_set_ids(self):
        params = {"q": "SELECT Id FROM PermissionSet"}
        response = self.request_api("GET", endpoint="query", params=params, headers={"Content-Type": "application/json"})
        return [r["Id"] for r in response.json()["records"]]

    @property
    def http_headers(self) -> dict:
        """Return the http headers needed."""
        headers = {}
        headers["Content-Type"] = "application/json"
        headers.update(self.authenticator.auth_headers or {})
        if "user_agent" in self.config:
            headers["User-Agent"] = self.config.get("user_agent")
        return headers
    
    @property
    def lookup_fields_dict(self):
        return self.config.get("lookup_fields") or {}

    def get_sobjects_list(self):
        """Salesforce sobjects catalog; fetched once per sink instance."""
        if self._sobjects_list_cache is None:
            self._sobjects_list_cache = (
                self.request_api("GET", endpoint="sobjects").json().get("sobjects", [])
            )
        return self._sobjects_list_cache

    def get_fields_for_object(self, object_type):
        """Describe fields for an object type; cached for the sink lifetime."""
        if object_type in self._object_fields_cache:
            return self._object_fields_cache[object_type]

        for obj in self.get_sobjects_list():
            if object_type in (obj["name"], obj["label"], obj["labelPlural"]):
                fields = {
                    f["name"]: f
                    for f in self.request_api(
                        "GET", endpoint=f"sobjects/{obj['name']}/describe"
                    ).json().get("fields", [])
                }
                self._object_fields_cache[object_type] = fields
                return fields
        return None

    def validate_response(self, response: requests.Response) -> None:
        """Validate HTTP response."""
        if response.status_code in [429] or 500 <= response.status_code < 600:
            msg = self.response_error_message(response)
            raise RetriableAPIError(msg)
        elif 400 <= response.status_code < 500:
            if response.status_code == 400 and "message" in response.text:
                try:
                    error = response.json()[0]
                    msg = f"{error['errorCode']}: {error['message']}"
                except:
                    msg = response.text
                self.logger.error(self.response_error_message(response))
                raise InvalidPayloadError(msg)
            elif response.status_code == 401:
                try:
                    error = response.json()[0]
                    msg = f"{error['errorCode']}: {error['message']}"
                except:
                    msg = response.text
                raise InvalidCredentialsError(msg)
            try:
                msg = response.text
                if not msg or not str(msg).strip():
                    msg = self.response_error_message(response)
            except:
                msg = self.response_error_message(response)
            raise FatalAPIError(msg)

    def response_error_message(self, response: requests.Response) -> str:
        """Build error message for invalid http statuses."""
        if 400 <= response.status_code < 500:
            error_type = "Client"
        else:
            error_type = "Server"

        return (
            f"{response.status_code} {error_type} Error: "
            f"{response.reason} for path: {self.endpoint}"
            f"Response: {response.text}"
            f"Request URL: {response.request.url}"
            f"Request data: {response.request.body}"
        )

    def check_salesforce_limits(self, response):
        limit_info = response.headers.get("Sforce-Limit-Info")
        quota_percent_total = self.config.get("quota_percent_total", 80)

        match = re.search("^api-usage=(\d+)/(\d+)$", limit_info)
        if match is None:
            return
        remaining, allotted = map(int, match.groups())

        self.logger.info("Used %s of %s daily REST API quota", remaining, allotted)
        percent_used_from_total = (remaining / allotted) * 100

        if percent_used_from_total > quota_percent_total:
            total_message = (
                "Salesforce has reported {}/{} ({:3.2f}%) total REST quota "
                "used across all Salesforce Applications. Terminating "
                "replication to not continue past configured percentage "
                "of {}% total quota."
            ).format(remaining, allotted, percent_used_from_total, quota_percent_total)
            raise TargetSalesforceQuotaExceededException(total_message)

    @staticmethod
    def _strip_empty_associations(data):
        """Remove association fields (__r) whose external ID values are all empty or null.

        Salesforce returns confusing errors (e.g. INVALID_FIELD: Foreign key
        external ID: not found) when an association reference is sent with
        blank identifiers.  Stripping them here is safe - an empty association
        can never resolve to a record.
        """
        if not isinstance(data, dict):
            return data
        return {
            k: v for k, v in data.items()
            if not (k.endswith("__r") and isinstance(v, dict) and all(val in (None, "") for val in v.values()))
        }

    @backoff.on_exception(
        backoff.expo,
        (RetriableAPIError, requests.exceptions.ReadTimeout, requests.exceptions.ConnectionError, ConnectionResetError),
        max_tries=8,
        factor=3,
    )
    def _request(
        self, http_method, endpoint, params=None, request_data=None, headers=None
    ) -> requests.PreparedRequest:
        """Prepare a request object."""
        url = self.url(endpoint)
        headers = self.http_headers

        if request_data and isinstance(request_data, dict):
            request_data = self._strip_empty_associations(request_data)

        response = requests.request(
            method=http_method,
            url=url,
            params=params,
            headers=headers,
            json=request_data
        )

        # NOTE: handle PATCH
        if http_method == "PATCH" and response.status_code == 400:
            data = response.json()
            if isinstance(data, list) and len(data) > 0:
                error = data[0] or dict()
                if error.get("errorCode") == "INVALID_FIELD_FOR_INSERT_UPDATE":
                    return self._request(
                        http_method, endpoint, params=params, request_data={k: v for k,v in request_data.items() if k not in error.get("fields")}, headers=headers
                    )
        try:
            self.validate_response(response)
        except InvalidCredentialsError as e:
            self.authenticator.invalidate()
            raise RetriableAPIError(f"{e}, refreshing token and retrying request")
        return response

    def request_api(self, http_method, endpoint=None, params=None, request_data=None, headers=None):
        """Request records from REST endpoint(s), returning response records."""
        if self._target.quota_exceeded_message:
            raise TargetSalesforceQuotaExceededException(self._target.quota_exceeded_message)

        start_time = time.time()
        resp = self._request(http_method, endpoint, params, request_data, headers)
        end_time = time.time()
        self.logger.info(f"\t\tRequest time: {end_time - start_time} seconds. {http_method} {endpoint}")

        try:
            self.check_salesforce_limits(resp)
        except TargetSalesforceQuotaExceededException as exc:
            self.logger.error(str(exc))
            self._target.quota_exceeded_message = str(exc)
        except Exception:
            self.logger.exception("Failed to check Salesforce API limits")

        return resp

    def upsert_record(self, record: dict, context: dict) -> None:
        """Process the record."""
        state_updates = dict()
        # Getting custom fields from record
        # self.process_custom_fields(record)

        if not record:
            return "", True, {"state": "no fields to post or update"}

        fields = self.sf_fields_description()

        for field in fields["external_ids"]:
            if record.get(field):
                try:
                    update_record = record.copy()
                    update_record.pop(field)
                    url = "/".join([self.endpoint, field, record[field]])
                    response = self.request_api(
                        "PATCH", endpoint=url, request_data=update_record
                    )
                    id = response.json().get("id")
                    self.logger.info(f"{self.name} updated with id: {id}")
                    return id, True, state_updates
                except:
                    self.logger.info(f"{field} with id {record[field]} does not exist.")

        if "Id" in record:
            if "ContactId" in record.keys():
                del record["ContactId"]
            id = record.pop("Id")
            url = "/".join([self.endpoint, id])
            response = self.request_api("PATCH", endpoint=url, request_data=record)
            response.raise_for_status()
            self.logger.info(f"{self.name} updated with id: {id}")
            return id, True, state_updates

        response = self.request_api("POST", request_data=record)
        try:
            id = response.json().get("id")
            self.logger.info(f"{self.name} created with id: {id}")
            return id, True, state_updates
        except:
            pass

    @property
    def authenticator(self):
        if self._authenticator is None:
            self._authenticator = SalesforceV3Authenticator(
                self._target,
                auth_endpoint=get_token_url(self._target._config),
            )
        return self._authenticator

    @staticmethod
    def clean_dict_items(dict):
        return {k: v for k, v in dict.items() if v not in [None, ""]}

    def clean_payload(self, item):
        item = self.clean_dict_items(item)
        output = {}
        for k, v in item.items():
            if isinstance(v, datetime):
                dt_str = v.strftime("%Y-%m-%dT%H:%M:%S%z")
                if len(dt_str) > 20:
                    output[k] = f"{dt_str[:-2]}:{dt_str[-2:]}"
                else:
                    output[k] = dt_str
            elif isinstance(v, dict):
                output[k] = self.clean_payload(v)
            else:
                output[k] = v
        return output

    def url(self, endpoint=None):
        if not endpoint:
            endpoint = self.endpoint
        instance_url = self.config.get("instance_url")
        if not instance_url:
            raise Exception("instance_url not defined in config")
        return f"{instance_url}/services/data/v{self.api_version}/{endpoint}"
    
    def get_unified_list_fields(self):
        """Return field names that are list types (List[...] or Optional[List[...]])."""
        list_fields = []
        for field_name, field in self.unified_schema.model_fields.items():
            annotation = field.annotation
            origin = get_origin(annotation)
            if origin is list:
                list_fields.append(field_name)
            elif origin is Union:
                args = get_args(annotation)
                if any(get_origin(a) is list for a in args):
                    list_fields.append(field_name)
        return list_fields


    def validate_input(self, record: dict):
        if not record:
            return {}
        if isinstance(record,dict):
            list_fields = self.get_unified_list_fields()
            for f in list_fields:
                if record.get(f) and not isinstance(record[f], list):
                    try:
                        record[f] = json.loads(record[f])
                    except:
                        self.logger.warning(f"Failed to parse {f} as list. Value: {record[f]}") 
            return self.unified_schema(**record).model_dump()
        else:
            raise Exception(f"Invalid record: {record}")

    def sf_fields(self, object_type=None):
        if not object_type:
            sobject = self.request_api("GET", f"{self.endpoint}/describe/")
        else:
            sobject = self.request_api("GET", f"sobjects/{object_type}/describe/")
        return [f for f in sobject.json()["fields"]]

    @functools.cache
    def sf_fields_description(self, object_type=None):
        fld = self.sf_fields(object_type=object_type)
        fields = {}
        fields["createable"] = [
            f["name"] for f in fld if f["createable"] and not f["custom"]
        ]
        fields["custom"] = [
            f["name"] for f in fld if f["custom"]
        ]
        fields["createable_not_default"] = [
            f["name"]
            for f in fld
            if f["createable"] and not f["defaultedOnCreate"] and not f["custom"]
        ]
        fields["required"] = [
            f["name"]
            for f in fld
            if not f["nillable"] and f["createable"] and not f["defaultedOnCreate"]
        ]
        fields["external_ids"] = [f["name"] for f in fld if f["externalId"]]
        fields["pickable"] = {}
        for field in fld:
            if field["picklistValues"]:
                fields["pickable"][field["name"]] = [
                    p["label"] for p in field["picklistValues"] if p["active"]
                ]
        return fields

    def get_pickable(self, record_field, sf_field, default=None, select_first=False):
        fields_dict = self.sf_fields_description()
        pickable_fields = fields_dict["pickable"]
        if sf_field not in pickable_fields:
            return default
        valid_options = [re.sub(r'\W+', '', choice).lower() for choice in pickable_fields[sf_field]]
        nice_valid_options = [choice for choice in pickable_fields[sf_field]]

        if record_field not in valid_options:
            if select_first:
                self.logger.warning(
                    f"Using {nice_valid_options[0]} as {sf_field} {record_field} is not valid, valid values are {nice_valid_options}"
                )
                record_field = valid_options[0]
            else:
                record_field = default
        else:
            record_field = nice_valid_options[valid_options.index(record_field)]
        return record_field

    def sf_field_detais(self, field_name):
        fields = self.sf_fields
        return next((f for f in fields if f["name"] == field_name), None)

    def validate_output(self, mapping):
        mapping = self.clean_payload(mapping)
        payload = {}
        fields_dict = self.sf_fields_description()
        if not fields_dict["createable"]:
            raise NoCreatableFieldsException(f"No creatable fields for stream {self.name} stream, check your permissions")
        for k, v in mapping.items():
            if k == "campaign_member_fields" and self.name.lower() in ["contacts", "customers"]:
                payload[k] = v
            if k.endswith("__c") or k in fields_dict["createable"] + ["Id"]:
                payload[k] = v

        # required = self.sf_fields_description["required"]
        # for req_field in required:
        #     if req_field not in payload:
        #         raise MissingRequiredFieldException(req_field)
        return payload

    def query_sobject(self, query, fields=None):
        params = {"q": query}
        response = self.request_api("GET", endpoint="query", params=params)
        response = response.json()["records"]
        if not fields:
            return response
        return [{k: v for k, v in r.items() if k in fields} for r in response]

    def process_custom_fields(self, record, exclude_fields=[]) -> list:
        """
        Process custom fields for Salesforce.

        This method checks the custom fields present in the given record and creates any missing custom fields in Salesforce.
        Only executes if 'create_custom_fields' is enabled in the config.

        Args:
            record (list of dict): List of custom field dicts, each with at least a 'name' key (and optionally 'label').

        Returns:
            list: Names of newly created custom fields.
        """

        # If the config.json does not specify to create the custom fields
        # automatically, then just don't execute this function
        if not self.config.get('create_custom_fields', False):
            return []

        new_custom_fields = []

        # Checking if the custom fields already exist in
        fields_dict = self.sf_fields_description()
        salesforce_custom_fields = fields_dict['custom']

        needs_to_refresh_fields_cache = False
        for cf in record:
            cf_name = cf['name']
            if cf_name in exclude_fields:
                self.logger.info(f"Not creating {cf_name} as it's in exclude_fields list")
                continue
            if not cf_name.endswith('__c'):
                cf_name+='__c'
            if cf_name not in salesforce_custom_fields:
                # If there's a custom field in the record that is not in Salesforce
                # create it
                self.add_custom_field(cf['name'], label = cf.get('label'))
                new_custom_fields.append(cf_name)
                needs_to_refresh_fields_cache = True
        
        if needs_to_refresh_fields_cache:
            self.logger.info("Refreshing fields cache")
            self.sf_fields_description.cache_clear()
            self._object_fields_cache.clear()
        return new_custom_fields

    def process_custom_field_value (self, value):
        if isinstance(value, str) and value.lower() in ["true", "false"]:
            return True if value.lower() == "true" else False
        return value

    def add_custom_field(self,cf,label=None):
        if not label:
            label = cf

        if not cf.endswith('__c'):
            cf += '__c'
        # Getting token and building the payload
        access_token = self.http_headers['Authorization'].replace('Bearer ','')
        sobject = self.endpoint.replace('sobjects/','')

        if sobject == 'Task':
            # If it's a task's custom field we need to create it under
            # `Activity` sObject, so we change `Task` -> `Activity`
            sobject = 'Activity'

        url = self.url(
            f"services/Soap/m/{self.api_version}"
        ).replace(
            f'services/data/v{self.api_version}/',''
        )

        # If the new custom field is an external id it needs to contain 'externalid'
        external_id = 'true' if 'externalid' in cf.lower() else 'false'

        xml_payload = f"""<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/">
                            <s:Header>
                                <h:SessionHeader xmlns:h="http://soap.sforce.com/2006/04/metadata"
                                xmlns="http://soap.sforce.com/2006/04/metadata"
                                xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
                                xmlns:xsd="http://www.w3.org/2001/XMLSchema">
                                <sessionId>{access_token}</sessionId>
                                </h:SessionHeader>
                            </s:Header>
                            <s:Body xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
                                xmlns:xsd="http://www.w3.org/2001/XMLSchema">
                                <createMetadata xmlns="http://soap.sforce.com/2006/04/metadata">
                                <metadata xsi:type="CustomField">
                                    <fullName>{sobject}.{cf}</fullName>
                                    <label>{label}</label>
                                    <externalId>{external_id}</externalId>
                                    <type>Text</type>
                                    <length>100</length>
                                </metadata>
                                </createMetadata>
                            </s:Body>
                        </s:Envelope>"""

        response = requests.request(
            method="POST",
            url=url,
            headers={'Content-Type':"text/xml","SOAPAction":'""'},
            data=xml_payload
        )
        self.validate_response(response)

        # update field permissions for custom field per profile
        if sobject == 'Activity':
            # But then, we need to add the permissions to the Task sObject
            # So we change it back again from `Activity` -> `Task`
            sobject = 'Task'
        for permission_set_id in getattr(self, "permission_set_ids", []):
            self.update_field_permissions(permission_set_id, sobject_type=sobject, field_name=f"{sobject}.{cf}")

    def update_field_permissions(self,permission_set_id, sobject_type, field_name):
        payload = {
            "allOrNone": True,
            "compositeRequest": [
                {
                    "referenceId": "NewFieldPermission",
                    "body": {
                        "ParentId": permission_set_id,
                        "SobjectType": sobject_type,
                        "Field": field_name,
                        "PermissionsEdit": "true",
                        "PermissionsRead": "true"
                    },
                    "url": f"/services/data/v{self.api_version}/sobjects/FieldPermissions/",
                    "method": "POST"
                }
            ]
        }

        response = self.request_api("POST", endpoint="composite", request_data=payload, headers={"Content-Type": "application/json"})
        self.logger.info(f"Field permission for {field_name} updated for permission set {permission_set_id}, response: {response.text}")
    

    def _get_fields_to_preserve(self, existing_record):
        """Return the populated Salesforce fields that must not be overwritten.

        When `only_upsert_empty_fields` is a list, only the listed fields are
        preserved. Entries can be unified or Salesforce field names.
        """
        populated = [field for field, value in existing_record.items() if value]
        selected = self.config.get("only_upsert_empty_fields")
        if not isinstance(selected, list):
            return populated

        sf_fields = {
            sf_field
            for field in selected
            for sf_field in self.unified_to_sf_fields.get(field, [field])
        }
        return [field for field in populated if field in sf_fields]

    def map_only_empty_fields(self, mapping, sobject_name, lookup_filter):
        fields = [field for field in mapping.keys()]
        if "Id" not in fields:
            fields.append("Id")   
        fields = ",".join(fields)
        data = self.query_sobject(
            query = f"SELECT {fields} from {sobject_name} WHERE {lookup_filter}",
        )
        if data:
            existing_record = data[0]
            preserved = self._get_fields_to_preserve(existing_record)
            mapping = {k: v for k, v in mapping.items() if k not in preserved}
            mapping["Id"] = existing_record["Id"]
        return mapping

    @staticmethod
    def _escape_sql_quotes(value):
        """Escape single and double quotes for safe use in SOQL string literals."""
        if value is None:
            return value
        s = str(value)
        return s.replace('"', r'\"').replace("'", r"\'")

    def get_lookup_filter(self, lookup_values, method):
        conditions = []
        if lookup_values:
            query_operator = "AND" if method == "all" else "OR"
            for field, value in lookup_values.items():
                safe_value = self._escape_sql_quotes(value)
                conditions.append(f"{field} = '{safe_value}'")

            return f" {query_operator} ".join(conditions)
    
    def read_json_file(self, filename):
        # read file
        with open(os.path.join(__location__, f"{filename}"), "r") as filetoread:
            data = filetoread.read()

        # parse file
        content = json.loads(data)

        return content
    
    def map_country(self, country):
        if country:
            countries = self.read_json_file("countries.json")
            mapped_country = countries.get(country) or (country if country in countries.values() else None)
            if not mapped_country:
                self.logger.info(f"Country '{country}' is not a valid value, not sending country in the payload.")
            return mapped_country
