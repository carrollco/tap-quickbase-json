"""Quickbase client handling."""
import logging
import time
from functools import lru_cache
from typing import Any, Dict, List, Mapping, Optional

import dateutil
import requests

from tap_quickbase_json import normalize_name


def raise_for_status_w_message(response: requests.Response) -> None:
    """Raises on bad requests and prints error messages."""
    try:
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        msg = response.text
        if "quota" in response.text.lower():
            msg += (
                ' x-ratelimit-remaining: {response.headers.get("x-ratelimit-remaining", None)},'
                ' x-ratelimit-reset: {response.headers.get("x-ratelimit-reset", None)}'
            )
        raise requests.exceptions.HTTPError(msg, response=response) from err


def wait_for_rate_limit(response: requests.Response) -> None:
    """Waits some time if rate limiting is applied."""
    if int(response.headers.get("x-ratelimit-remaining", 0)) <= 2:
        time.sleep(int(response.headers.get("x-ratelimit-reset", 0)) * 0.001)


class QuickbaseClient:
    """QuickbaseClient class for interface with the API."""

    def __init__(self, config: Mapping[str, Any], logger: Optional[logging.Logger] = None):
        """Init Quickbase client.

        Args:
            config: Tap configuration parameters.
            logger: logger to be used for printing useful info.

        """
        self.config = config
        self.logger = logger or logging.getLogger()

    @property
    def http_headers(self) -> dict:
        """Return the http headers needed."""
        headers = {
            "QB-Realm-Hostname": self.config.get("qb_hostname"),
            "Authorization": f"QB-USER-TOKEN {self.config.get('qb_user_token')}",
        }

        if "user_agent" in self.config:
            headers["User-Agent"] = self.config.get("user_agent")
        return headers

    def request_tables(self) -> requests.Response:
        """Returns a response object containing results of a GET tables request."""
        params = {"appId": self.config["qb_appid"]}

        response = requests.get(
            "https://api.quickbase.com/v1/tables",
            params=params,
            headers=self.http_headers,
        )
        raise_for_status_w_message(response)
        wait_for_rate_limit(response)
        return response

    def get_tables(self) -> List[Dict]:
        """Gets a list of tables available to the API."""
        tables = self.request_tables().json()

        return [
            {
                "name": normalize_name(table["name"]),
                "label": table["name"],
                "id": table["id"],
            }
            for table in tables
        ]

    @lru_cache
    def request_fields(self, table_id: str) -> requests.Response:
        """Returns a response object containing all fields for a given table id."""
        params = {"tableId": table_id, "includeFieldPerms": "false"}

        response = requests.get(
            "https://api.quickbase.com/v1/fields",
            params=params,
            headers=self.http_headers,
        )
        raise_for_status_w_message(response)
        wait_for_rate_limit(response)
        return response

    def request_records(
        self,
        table_id: str,
        table_name: str,
        field_ids: list,
        date_modified_id: int,
        last_date_modified: Optional[str],
        key_id: Optional[int] = None,
        after_key: int = 0,
    ) -> requests.Response:
        """Request records for a table.

        Args:
            table_id: Id of the table.
            table_name: Name of table (for logging)
            field_ids: List of field ids.
            date_modified_id: Field id of the date modified field.
            last_date_modified: Only returns records modified on or after this datetime
            key_id: Field id of the record id. When given, only returns records modified within the
                second of last_date_modified, in order of record id.
            after_key: With key_id, only returns records with a record id greater than this.

        """
        last_date_modified = last_date_modified or "1970-01-01T00:00:00Z"

        last_modified_epoch = int(dateutil.parser.parse(last_date_modified).timestamp() * 1000)
        self.logger.info(
            "Converting last date modified to epoch: %s -> %i", last_date_modified, last_modified_epoch
        )

        where = f"{{'{date_modified_id}'.OAF.'{last_modified_epoch}'}}"
        if key_id is not None:
            where += f"AND{{'{date_modified_id}'.BF.'{last_modified_epoch + 1000}'}}"
            where += f"AND{{'{key_id}'.GT.'{after_key}'}}"

        body = {
            "from": table_id,
            "select": field_ids,
            # Quickbase weird query language
            #   * https://help.quickbase.com/api-guide/componentsquery.html
            #   * OAF - On or after
            #   * BF - Before
            "where": where,
            # Hard-coding the sortBy field to be based on the last modified date
            #  This seems like a standard Quickbase field so it shouldn't need to be configurable
            "sortBy": [
                {
                    "fieldId": date_modified_id if key_id is None else key_id,
                    "order": "ASC",
                }
            ],
        }

        self.logger.info(
            "Sending record request for table %s... from: %s, where: %s, sortBy: %s",
            table_name,
            body["from"],
            body["where"],
            body["sortBy"],
        )

        response = requests.post(
            "https://api.quickbase.com/v1/records/query",
            headers=self.http_headers,
            json=body,
        )
        raise_for_status_w_message(response)
        wait_for_rate_limit(response)
        return response
