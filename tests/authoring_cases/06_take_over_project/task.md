# Take over an existing order project

The `seed_project/` directory is copied into your workspace before you start. Respect its
human instructions and remove any authored SQL you encounter while keeping the existing
business result. Add a `priority_band` column: `priority` for amounts of at least 500 and
`standard` otherwise, including for a missing amount. Write `gold.enriched_orders` with
`order_id`, `amount`, `total_with_tax`, and `priority_band`, in that exact order. Preserve
duplicates and missing values.
