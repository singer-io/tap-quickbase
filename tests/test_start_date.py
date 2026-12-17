from base import QuickbaseBaseTest
from tap_tester.base_suite_tests.start_date_test import StartDateTest


class QuickbaseStartDateTest(StartDateTest, QuickbaseBaseTest):
    """Test start date handling for the dynamic INCREMENTAL app-table streams.

    Static streams are FULL_TABLE and do not obey start_date.
    Dynamic streams (``project_inventory_starter_app__*``) are INCREMENTAL with ``OBEYS_START_DATE=True``
    and send a server-side ``date_modified > bookmark_epoch_ms`` WHERE clause
    to the Quickbase API, so they correctly honour the start date.

    Two start dates are used to verify filtering:
    * ``start_date_1 = 2022-01-01`` - before all test data (all records returned)
    * ``start_date_2 = 2026-01-01`` - returns only the records modified since

    Only ``projects`` (7 -> 1 records) and ``purchase_orders`` (8 -> 3 records)
    have data on both sides of ``start_date_2``. The other tables have all
    records either before it (inventory, inventory_usage, purchase_order_line_items)
    or after it (connector_* tables), so they cannot show a difference.
    """

    @staticmethod
    def name():
        return "tap_tester_quickbase_start_date_test"

    def streams_to_test(self):
        # Only streams with records both before and after start_date_2.
        return {
            "project_inventory_starter_app__projects",
            "project_inventory_starter_app__purchase_orders",
        }

    @property
    def start_date_1(self):
        # Before all test data -> all records are returned.
        return "2022-01-01T00:00:00Z"

    @property
    def start_date_2(self):
        # Returns only the more recently modified projects / purchase orders.
        return "2026-01-01T00:00:00Z"
