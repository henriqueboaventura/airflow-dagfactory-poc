from __future__ import annotations

from typing import Any

from airflow.operators.python import PythonVirtualenvOperator


def _run_entrypoint(module_name: str, func_name: str):
    # This function's SOURCE TEXT is extracted (inspect.getsource) and
    # re-executed as-is inside the isolated venv's interpreter - it must
    # not depend on anything from the enclosing closure/module, only on
    # its own parameters (which travel through op_kwargs, properly
    # pickled) and imports done inside the function body.
    import importlib

    module = importlib.import_module(module_name)
    func = getattr(module, func_name)
    return func()


class PackagePythonVirtualenvOperator(PythonVirtualenvOperator):
    """
    PythonVirtualenvOperator that installs a package (via `requirements` /
    `index_urls`, e.g. from a private JFrog index) and runs one of its
    functions - no per-DAG callables.py boilerplate required.

    dag-factory YAML usage:
        operator: common.operators.PackagePythonVirtualenvOperator
        entrypoint: "poc_app:run"        # "module:function"
        requirements:
          - "poc_app==0.1.0"
        index_urls:
          - "https://user:token@company.jfrog.io/artifactory/api/pypi/pypi/simple"
        python_version: "3.11"
        system_site_packages: false
    """

    def __init__(
        self,
        *,
        entrypoint: str,
        op_kwargs: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        # dag-factory forces python_callable_name/python_callable_file to be
        # set for any PythonOperator subclass; it resolves them into a
        # "python_callable" kwarg before instantiating us. We always build
        # our own callable, so that resolved value is discarded here.
        kwargs.pop("python_callable", None)

        module_name, _, func_name = entrypoint.partition(":")
        if not func_name:
            raise ValueError(f"entrypoint must be 'module:function', got {entrypoint!r}")

        merged_kwargs = dict(op_kwargs or {})
        merged_kwargs["module_name"] = module_name
        merged_kwargs["func_name"] = func_name

        super().__init__(
            python_callable=_run_entrypoint,
            op_kwargs=merged_kwargs,
            **kwargs,
        )
