from base import QuickbaseBaseTest
from tap_tester.base_suite_tests.bookmark_test import BookmarkTest


class QuickbaseBookMarkTest(BookmarkTest, QuickbaseBaseTest):
    """Test tap sets a bookmark and respects it for the next sync of a stream.

    Targets only the dynamic INCREMENTAL app-table streams
    (``project_inventory_starter_app__*``).
    Static streams are FULL_TABLE and therefore excluded from this test.
    """
    bookmark_format = "%Y-%m-%dT%H:%M:%S.%fZ"
    initial_bookmarks = {
        "bookmarks": {}
    }

    @staticmethod
    def name():
        return "tap_tester_quickbase_bookmark_test"

    def streams_to_test(self):
        # Only the dynamic INCREMENTAL app-table streams carry bookmarks.
        # Static streams are FULL_TABLE and must not appear in this test.
        # inventory, inventory_usage and projects are excluded: they have fewer
        # than two distinct date_modified values, so no mid-stream bookmark
        # can be derived.
        excluded = {
            "project_inventory_starter_app__inventory",
            "project_inventory_starter_app__inventory_usage",
            "project_inventory_starter_app__projects",
        }
        return {name for name in self.expected_stream_names()
                if name.startswith("project_inventory_starter_app")
                and name not in excluded}
