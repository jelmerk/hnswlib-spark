import os
import sys

sys.path.insert(0, os.path.abspath("../src/main/python"))

project = "hnswlib-spark"
copyright = "Jelmer Kuperus"
release = os.getenv("READTHEDOCS_VERSION_NAME", "")

extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.napoleon",
    "sphinx.ext.intersphinx",
    "sphinx.ext.viewcode",
]

autodoc_default_options = {
    "members": True,
    "inherited-members": True,
    "show-inheritance": True,
}
autodoc_typehints = "description"
napoleon_numpy_docstring = True

intersphinx_mapping = {
    "python": ("https://docs.python.org/3", None),
    "pyspark": ("https://spark.apache.org/docs/latest/api/python", None),
}

html_theme = "pydata_sphinx_theme"
html_title = "hnswlib-spark"
html_theme_options = {
    "github_url": "https://github.com/jelmerk/hnswlib-spark",
    "external_links": [
        {"name": "User guide", "url": "https://www.hnswlib-spark.org"},
    ],
}
