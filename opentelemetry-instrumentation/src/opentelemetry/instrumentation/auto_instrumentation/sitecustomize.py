# Copyright The OpenTelemetry Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from logging import getLogger
from os import environ

from opentelemetry.instrumentation.environment_variables import (
    OTEL_PYTHON_AUTO_INSTRUMENTATION_EXPERIMENTAL_GEVENT_PATCH,
)

_logger = getLogger(__name__)

# handle optional gevent monkey patching. This is done via environment variables so it may be used from the
# opentelemetry operator
gevent_patch: str | None = environ.get(
    OTEL_PYTHON_AUTO_INSTRUMENTATION_EXPERIMENTAL_GEVENT_PATCH
)
if gevent_patch is not None:
    if gevent_patch != "patch_all":
        _logger.error(
            "%s value must be `patch_all`",
            OTEL_PYTHON_AUTO_INSTRUMENTATION_EXPERIMENTAL_GEVENT_PATCH,
        )
    else:
        try:
            # pylint: disable=import-outside-toplevel
            from gevent import monkey

            getattr(monkey, gevent_patch)()
        except ImportError:
            _logger.exception(
                "Failed to monkey patch with gevent because gevent is not available"
            )
            raise

from opentelemetry.instrumentation.auto_instrumentation import initialize

initialize()
