from pathlib import Path

import jinja2

REPO_ROOT = Path(__file__).resolve().parent.parent


class _Adapter:
    module = None

    def dispatch(self, name, package=None):
        return getattr(self.module, "default__" + name)


class _Exceptions:
    @staticmethod
    def raise_compiler_error(message):
        raise RuntimeError(message)


def render_macro(macro_file, macro_name, *args, **kwargs):
    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(str(REPO_ROOT / "macros")),
        extensions=["jinja2.ext.do"],
    )
    adapter = _Adapter()
    dbt_globals = {
        "adapter": adapter,
        "exceptions": _Exceptions(),
        "return": lambda value: value,
    }
    adapter.module = env.get_template(macro_file + ".sql").make_module(dbt_globals)
    return str(getattr(adapter.module, macro_name)(*args, **kwargs))


def make_view(spark, name, ddl_schema, rows):
    spark.createDataFrame(rows, ddl_schema).createOrReplaceTempView(name)
