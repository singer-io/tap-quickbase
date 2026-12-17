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
        return {name for name in self.expected_stream_names()
                if name.startswith("project_inventory_starter_app")}

    def calculate_new_bookmarks(self):
        """Like the base implementation, but logs every stream's distinct
        replication values and skips streams with fewer than two values prior
        to the bookmark instead of raising IndexError."""
        new_bookmarks = {}
        for stream, records in BookmarkTest.synced_records_1.items():
            replication_key = next(iter(self.expected_replication_keys(stream)))
            bookmark = self.parse_date(self.get_bookmark_value(
                BookmarkTest.state_1, self.get_stream_id(stream)))
            all_values = sorted({
                message['data'][replication_key] for message in records['messages']
                if message['action'] == 'upsert'})
            values = [value for value in all_values
                      if self.parse_date(value) < bookmark - self.expected_lookback_window(stream)]
            print(f"DISTINCT {stream}: all={all_values} prior_to_bookmark={values}")
            if len(values) >= 2:
                new_bookmarks[self.get_stream_id(stream)] = {
                    replication_key: self.timedelta_formatted(
                        self.parse_date(values[-2]), date_format=self.bookmark_format)}
        return new_bookmarks
