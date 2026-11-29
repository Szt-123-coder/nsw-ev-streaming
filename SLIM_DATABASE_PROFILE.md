# Slim submission database profile

The repository and final slim ZIP use this profile. Original full databases
are preserved under the Git-ignored local_backups/ directory, and the previous
ZIP remains available locally.

To follow the teaching-team advice not to resubmit Assignment 1 ABS shapes:
- core.geographic_region.geometry contains POLYGON EMPTY for its 28 rows,
  retaining the existing GEOMETRY NOT NULL column and all constraints.
- staging.task2_sa4_region_source.geometry is NULL for its 28 rows.
- Region IDs/names/CRS, station IDs, latitude/longitude, station point geometry,
  other A1 attributes, A2 events, receipts, views, indexes and constraints remain.
- Files were rebuilt into compact DuckDB copies. No shapefiles are included.

The A1 source asset and all three A2 database files use the same stripped A1
profile. data/source_assets/manifest.json records the new restore hash and the
original unstripped A1 hash. a2.provenance.a1_sha256 points to the packaged A1;
original_a1_sha256 retains the original source identity.

Historical evidence and report statements about unchanged A1 tables describe
the original project runs. The deliberate region-geometry omission in this
submission profile is documented here; do not interpret empty geometry as
missing source data in the original Assignment 1 database.

Setup and CLI commands remain those in README.md. Spatial-extension downloads
were used only to build and verify this packaging variant; ordinary restoration,
unit tests, publisher, store and dashboard do not require spatial installation.
All generated source CSVs and event streams remain included, as do the actual
153-event subscriber DB, full offline analysis DB and 30-event acceptance DB.
Reports are submitted separately, not included in this code/data ZIP.
