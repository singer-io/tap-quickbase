import os

from tap_tester.base_suite_tests.base_case import BaseCase


class QuickbaseBaseTest(BaseCase):
    """Setup expectations for test sub classes.

    Metadata describing streams. A bunch of shared methods that are used
    in tap-tester tests. Shared tap-specific methods (as needed).
    """
    start_date = "2025-12-01T00:00:00Z"
    PARENT_TAP_STREAM_ID = "parent-tap-stream-id"

    @staticmethod
    def tap_name():
        """The name of the tap."""
        return "tap-quickbase"

    @staticmethod
    def get_type():
        """The name of the tap."""
        return "platform.quickbase"

    @classmethod
    def expected_metadata(cls):
        """The expected streams and metadata about the streams."""
        return {
            "apps": {
                cls.PRIMARY_KEYS: { "id" },
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.OBEYS_START_DATE: False,
                cls.API_LIMIT: 100
            },
            "events": {
                cls.PRIMARY_KEYS: { "id" },
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.OBEYS_START_DATE: False,
                cls.PARENT_TAP_STREAM_ID: "apps",
                cls.API_LIMIT: 100
            },
            "roles": {
                cls.PRIMARY_KEYS: { "id" },
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.OBEYS_START_DATE: False,
                cls.PARENT_TAP_STREAM_ID: "apps",
                cls.API_LIMIT: 100
            },
            "app_tables": {
                cls.PRIMARY_KEYS: { "id" },
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.OBEYS_START_DATE: False,
                cls.PARENT_TAP_STREAM_ID: "apps",
                cls.API_LIMIT: 100
            },
            "tables": {
                cls.PRIMARY_KEYS: { "id" },
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.OBEYS_START_DATE: False,
                cls.PARENT_TAP_STREAM_ID: "app_tables",
                cls.API_LIMIT: 100
            },
            "table_relationships": {
                cls.PRIMARY_KEYS: { "tableId", "id" },
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.OBEYS_START_DATE: False,
                cls.API_LIMIT: 100
            },
            "table_reports": {
                cls.PRIMARY_KEYS: { "tableId", "id" },
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.OBEYS_START_DATE: False,
                cls.PARENT_TAP_STREAM_ID: "tables",
                cls.API_LIMIT: 100
            },
            "reports": {
                cls.PRIMARY_KEYS: { "id", "tableId" },
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.OBEYS_START_DATE: False,
                cls.PARENT_TAP_STREAM_ID: "table_reports",
                cls.API_LIMIT: 100
            },
            "fields": {
                cls.PRIMARY_KEYS: { "tableId", "id" },
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.OBEYS_START_DATE: False,
                cls.API_LIMIT: 100
            },
            "fields_usage": {
                cls.PRIMARY_KEYS: { "tableId", "id" },
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.REPLICATION_KEYS: set(),
                cls.OBEYS_START_DATE: False,
                cls.API_LIMIT: 100
            },
            # ----------------------------------------------------------------
            # Dynamic streams – discovered at runtime from the QB application.
            # Stream name format: <sanitized_app_name>__<sanitized_table_name>
            # e.g. project_inventory_starter_app__connectors
            # Primary key = record_id (QB field 3, "Record ID#" → sanitized).
            # Replication key = date_modified (QB field 2) → INCREMENTAL.
            # ----------------------------------------------------------------
            "project_inventory_starter_app__projects": {
                cls.PRIMARY_KEYS: {"record_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"date_modified"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 5
            },
            "project_inventory_starter_app__inventory": {
                cls.PRIMARY_KEYS: {"record_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"date_modified"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 5
            },
            "project_inventory_starter_app__purchase_orders": {
                cls.PRIMARY_KEYS: {"record_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"date_modified"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 5
            },
            "project_inventory_starter_app__purchase_order_line_items": {
                cls.PRIMARY_KEYS: {"record_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"date_modified"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 5
            },
            "project_inventory_starter_app__inventory_usage": {
                cls.PRIMARY_KEYS: {"record_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"date_modified"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 5
            },
            "project_inventory_starter_app__connectors": {
                cls.PRIMARY_KEYS: {"record_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"date_modified"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 5
            },
            "project_inventory_starter_app__connector_versions": {
                cls.PRIMARY_KEYS: {"record_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"date_modified"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 5
            },
            "project_inventory_starter_app__connector_logs": {
                cls.PRIMARY_KEYS: {"record_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"date_modified"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 5
            },
            "project_inventory_starter_app__connector_performance": {
                cls.PRIMARY_KEYS: {"record_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"date_modified"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 5
            },
            "project_inventory_starter_app__connector_performance_alerts": {
                cls.PRIMARY_KEYS: {"record_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"date_modified"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 5
            },
            "project_inventory_starter_app__connector_log_attachments": {
                cls.PRIMARY_KEYS: {"record_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"date_modified"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 5
            },
        }

    @staticmethod
    def get_credentials():
        """Authentication information for the test account."""
        credentials_dict = {}
        creds = {
            'qb_user_token': 'TAP_QUICKBASE_ACCESS_TOKEN',
            'qb_url': 'TAP_QUICKBASE_REALM_HOSTNAME',
            'qb_appid': 'TAP_QUICKBASE_APP_ID'
        }

        for cred in creds:
            credentials_dict[cred] = os.getenv(creds[cred])

        return credentials_dict

    def get_properties(self, original: bool = True):
        """Configuration of properties required for the tap."""
        return {
            "start_date": self.start_date,
            "page_size": 10
        }
