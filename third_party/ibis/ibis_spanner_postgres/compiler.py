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

"""Compile-only SQLAlchemy compiler for Spanner PostgreSQL dialect."""

import ibis.expr.operations as ops
from ibis.backends.base.sql.alchemy.query_builder import _AlchemyTableSetFormatter
from ibis.backends.postgres.compiler import (
    PostgreSQLCompiler,
    PostgreSQLExprTranslator,
)
import sqlalchemy as sa
from sqlalchemy.ext.compiler import compiles

from third_party.ibis.ibis_spanner_postgres.registry import operation_registry


class _VerbatimTextClause(sa.sql.elements.TextClause):
    """TextClause emitting raw SQL without :param parsing or \\: unescaping."""

    inherit_cache = True

    def __init__(self, text: str):
        self._bindparams = {}
        self.text = text


@compiles(_VerbatimTextClause)
def _compile_verbatim_text_clause(element, compiler, **kw):
    return element.text


class _SpannerPostgresTableSetFormatter(_AlchemyTableSetFormatter):
    """TableSetFormatter that emits custom SQL queries verbatim.

    Adapts the `ops.SQLQueryResult` and `ops.SQLStringView` branches from
    upstream `ibis.backends.base.sql.alchemy.query_builder._AlchemyTableSetFormatter._format_table`.
    DVT change: replaces `sa.text(op.query)` with `_VerbatimTextClause(op.query)`
    so SQLAlchemy does not parse `:word` tokens (e.g. JSON literals like
    `'{"a":1}'::jsonb`) as unbound bind parameters (silently rendered as `NULL`
    under `literal_binds=True`) or unescape `\\:`. All other table ops delegate
    to `super()._format_table()`.
    """

    def _format_table(self, op):
        orig_op = op
        if isinstance(op, (ops.SelfReference, ops.Sample)):
            op = op.table

        if isinstance(op, (ops.SQLQueryResult, ops.SQLStringView)):
            ctx = self.context
            alias = ctx.get_ref(orig_op)
            translator = ctx.compiler.translator_class(op, ctx)
            columns = translator._schema_to_sqlalchemy_columns(op.schema)
            # The newline stops a trailing -- comment in the query from commenting out
            # the closing parenthesis when the query is wrapped as a subquery.
            result = _VerbatimTextClause(op.query + "\n").columns(*columns)
            if isinstance(op, ops.SQLStringView):
                result = result.cte(op.name)
            result = alias if hasattr(alias, "name") else result.alias(alias)
            if isinstance(orig_op, ops.Sample):
                result = self._format_sample(orig_op, result)
            ctx.set_ref(orig_op, result)
            return result

        return super()._format_table(orig_op)


class SpannerPostgresExprTranslator(PostgreSQLExprTranslator):
    _registry = operation_registry
    _dialect_name = "postgresql"


class SpannerPostgresCompiler(PostgreSQLCompiler):
    translator_class = SpannerPostgresExprTranslator
    table_set_formatter_class = _SpannerPostgresTableSetFormatter
