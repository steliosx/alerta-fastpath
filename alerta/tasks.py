from typing import List, Optional

from flask import g

from alerta.app import create_celery_app, db
from alerta.exceptions import SoftTimeLimitExceeded
from alerta.models.alert import Alert
from alerta.utils.api import process_action, process_status

celery = create_celery_app()


@celery.task
def action_alerts(alerts: List[str], action: str, text: str, timeout: Optional[int], login: str,
                  customers: Optional[List[str]] = None) -> None:
    failures = 0
    for alert_id in alerts:
        try:
            alert = Alert.find_by_id(alert_id, customers)
            if not alert:
                continue
            g.login = login
            previous_status = alert.status
            alert, item_action, item_text, item_timeout = process_action(alert, action, text, timeout)
            alert = alert.from_action(item_action, item_text, item_timeout)
            if alert is None:
                failures += 1
            elif previous_status != alert.status:
                alert, status, item_text = process_status(alert, alert.status, item_text)
                if alert.from_status(status, item_text, item_timeout) is None:
                    failures += 1
        except SoftTimeLimitExceeded:
            # App-context teardown releases the task connection.
            raise
        except Exception:
            # SQL errors leave the transaction aborted; already committed
            # changes on this item must not be replayed.
            db.rollback_bulk_item()
            failures += 1
    if failures:
        raise RuntimeError(f'Bulk action failed on {failures} of {len(alerts)} selected alerts.')
