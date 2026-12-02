import abc
import logging
from typing import Any, Dict, Union

from flask import Blueprint
from werkzeug.datastructures import ImmutableMultiDict

from alerta.models.alert import Alert

webhooks = Blueprint('webhooks', __name__)

from . import custom  # noqa isort:skip

JSON = Dict[str, Any]


LOG = logging.getLogger('alerta.webhooks')


class WebhookBase(metaclass=abc.ABCMeta):

    def __init__(self, name: str = None) -> None:
        self.name = name or self.__module__
        if self.__doc__:
            LOG.info(f'\n{self.__doc__}\n')

    @abc.abstractmethod
    def incoming(self, path: str, query_string: ImmutableMultiDict, payload: Any) -> Union[Alert, JSON]:
        """
        Parse webhook path, query string and/or payload in JSON or plain text and
        return an alert or a custom JSON response.
        """
        raise NotImplementedError
