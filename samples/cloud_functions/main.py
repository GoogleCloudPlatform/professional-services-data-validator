# Copyright 2020 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# This is a sample to adapt to your needs, not a supported service.
# It has no authentication of its own: see README.md before deploying it.

import json
import logging

from data_validation.data_validation import DataValidation


def _clean_dataframe(df):
    return df.to_json(orient="records", date_format="iso")


def main(request):
    """Handle incoming Data Validation requests.

    request (flask.Request): HTTP request object.
    """
    request = request.get_data()
    try:
        request_json = json.loads(request.decode())
        config = request_json.get("config")
        validator = DataValidation(config)
        df = validator.execute()

        return _clean_dataframe(df), 200, {"Content-Type": "application/json"}
    except Exception:
        logging.exception("An error occurred during validation")
        return (
            "An internal server error occurred.",
            500,
            {"Content-Type": "text/plain; charset=utf-8"},
        )
