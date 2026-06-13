# Astronomer Astro Runtime image.
# `astro dev start` builds from this file to run Airflow locally, and
# `astro deploy` ships the same image to an Astronomer Deployment.
#
# Astro Runtime bundles a production-tuned Airflow + provider packages.
FROM quay.io/astronomer/astro-runtime:11.6.0

# Put the project's source modules on PYTHONPATH so DAGs can
# `import ingestion.*`, `import transformations.*`, `import utils.*`.
# The Astro project root (/usr/local/airflow) is the build context, so these
# folders are copied into the image automatically by the Astro build.
ENV PYTHONPATH="/usr/local/airflow:${PYTHONPATH}"

# Point the pipeline's storage abstraction at a writable path inside the image.
ENV PIPELINE_STORAGE_ROOT=/usr/local/airflow/storage
