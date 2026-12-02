import unittest
from unittest.mock import Mock

from flask import Flask

from alerta.database.backends.postgres.base import Backend


class DatabaseLoggingTest(unittest.TestCase):
    def test_debug_never_renders_bound_values(self):
        app = Flask(__name__)
        cursor = Mock()
        with app.app_context(), self.assertLogs(app.logger, level="DEBUG") as messages:
            Backend()._log(cursor, "SELECT %s", ("private-marker",))
        cursor.mogrify.assert_not_called()
        self.assertNotIn("private-marker", "".join(messages.output))
