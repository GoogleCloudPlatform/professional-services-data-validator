# Copyright 2026 Google LLC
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

import json
import logging

from data_validation import clients, consts, exceptions, util
from data_validation.config_manager import ConfigManager
from data_validation.data_validation import DataValidation
from data_validation.result_handlers.text import CsvOutput, TextResultHandler


def run_validation(
    config_manager: ConfigManager, dry_run=False, verbose=False, csv_output=None
):
    """Run a single validation.

    Args:
        config_manager (ConfigManager): Validation config manager instance.
        dry_run (bool): Print source and target SQL to stdout in lieu of validation.
        verbose (bool): Validation setting to log queries run.
        csv_output (CsvOutput): CSV output shared by sequential validations.
    """
    # Only use cached connection for SQLAlchemy backends that manage reconnects for us.
    source_client = (
        config_manager.source_client
        if clients.is_sqlalchemy_backend(config_manager.source_client)
        else None
    )
    target_client = (
        config_manager.target_client
        if clients.is_sqlalchemy_backend(config_manager.target_client)
        else None
    )
    # Though trims string based primary key value has been deprecated, some YAML files may still have that property set.
    if config_manager.trim_string_pks():
        logging.warning(
            "Trim String Primary Keys has been deprecated, validation results may vary"
        )
    try:
        with DataValidation(
            config_manager.config,
            validation_builder=None,
            result_handler=None,
            verbose=verbose,
            cached_source_client=source_client,
            cached_target_client=target_client,
        ) as validator:
            logging.info(
                "Run id %s started for table %s (config file: %s)",
                validator.run_metadata.run_id,
                config_manager.full_source_table,
                config_manager.config.get(consts.CONFIG_FILE),
            )

            if dry_run:
                util.print_output(
                    json.dumps(
                        {
                            "source_query": util.ibis_table_to_sql(
                                validator.validation_builder.get_source_query(),
                                source_client,
                            ),
                            "target_query": util.ibis_table_to_sql(
                                validator.validation_builder.get_target_query(),
                                target_client,
                            ),
                        },
                        indent=4,
                    )
                )
            else:
                if csv_output is not None and isinstance(
                    validator.result_handler, TextResultHandler
                ):
                    validator.result_handler.csv_output = csv_output
                validator.execute()
    except Exception as e:
        if config_manager.full_source_table:
            raise exceptions.ValidationException(
                f"Validation failed for table '{config_manager.full_source_table}': {e}"
            ) from e
        raise


def run_validations(args, config_managers):
    """Run and manage a series of validations.

    By default the first validation that raises an exception stops the run. When
    args.continue_on_error is set, each failure is logged and the remaining validations
    still run. A single exception naming the failed validations is raised at the end.

    Args:
        args (Namespace): User specified arguments.
        config_managers (list[ConfigManager]): List of config manager instances.
    """
    continue_on_error = getattr(args, "continue_on_error", False)
    serial = getattr(args, "concurrency", 1) == 1
    csv_output = None
    failed_validations = []
    for index, config_manager in enumerate(config_managers, start=1):
        try:
            # Concurrent files or other formats can interrupt a CSV report.
            if (
                serial
                and config_manager.config.get(consts.CONFIG_FORMAT)
                == consts.FORMAT_TYPE_CSV
            ):
                csv_output = csv_output or CsvOutput()
            else:
                csv_output = None
            run_validation(
                config_manager,
                dry_run=args.dry_run,
                verbose=args.verbose,
                csv_output=csv_output,
            )
        except Exception as e:
            if not continue_on_error:
                raise
            logging.error(
                "%s Continuing with the next validation.", str(e), exc_info=True
            )
            failed_validations.append(
                config_manager.full_source_table or f"validation {index}"
            )
    if failed_validations:
        raise exceptions.ValidationException(
            f"{len(failed_validations)} of {len(config_managers)} validations failed: "
            + ", ".join(failed_validations)
        )
